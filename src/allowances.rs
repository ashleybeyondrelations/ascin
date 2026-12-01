//! Persist provider usage and owner-authorized extensions across assignment continuations.
use crate::{
    internal,
    participants::{forbidden, Actor},
    HttpError, Hub,
};
use axum::{
    extract::{Path, State},
    http::StatusCode,
    Extension,
};
use rusqlite::{params, Connection, OptionalExtension};
use serde_json::{json, Value};

const ASSIGNMENT_SECONDS: i64 = 600;
const JOB_SECONDS: i64 = 24 * 60 * 60;
const JOB_TOKENS: i64 = 8_000_000;
const OFFICE_TOKENS: i64 = 120_000_000;

pub fn limits(db: &Connection, id: &str) -> rusqlite::Result<Value> {
    db.query_row("WITH scope AS (
        SELECT a.invocation FROM assignments a JOIN calls c ON c.id=a.invocation
        LEFT JOIN occurrences o ON o.id=a.invocation
        WHERE coalesce(o.issue,c.job)= (SELECT coalesce(o.issue,c.job) FROM calls c LEFT JOIN occurrences o ON o.id=c.id WHERE c.id=?1)
    )
    SELECT coalesce((SELECT sum(tokens) FROM assignment_usage WHERE assignment IN scope),0),
           coalesce((SELECT sum(seconds) FROM assignment_usage WHERE assignment IN scope),0),
           coalesce((SELECT sum(tokens) FROM allowance_extensions WHERE assignment IN scope),0),
           coalesce((SELECT sum(seconds) FROM allowance_extensions WHERE assignment IN scope),0),
           coalesce((SELECT tokens FROM office_usage WHERE day=date('now')),0),
           coalesce((SELECT tokens FROM assignment_usage WHERE assignment=?1),0)",[id], |r| {
        let (tokens,seconds,extra_tokens,extra_seconds,office,total):(i64,i64,i64,i64,i64,i64)=
            (r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?);
        Ok(json!({"seconds":ASSIGNMENT_SECONDS.min((JOB_SECONDS+extra_seconds-seconds).max(0)),
            "job_tokens_left":(JOB_TOKENS+extra_tokens-tokens).max(0),
            "office_tokens_left":(OFFICE_TOKENS-office).max(0), "assignment_tokens":total}))
    })
}

pub fn account(
    db: &Connection,
    id: &str,
    tokens: Option<i64>,
    seconds: i64,
) -> rusqlite::Result<()> {
    let prior: i64 = db
        .query_row(
            "SELECT tokens FROM assignment_usage WHERE assignment=?",
            [id],
            |r| r.get(0),
        )
        .optional()?
        .unwrap_or(0);
    let total = tokens.unwrap_or(prior).max(prior);
    db.execute(
        "INSERT INTO assignment_usage VALUES(?1,?2,?3)
        ON CONFLICT(assignment) DO UPDATE SET tokens=?2,seconds=seconds+?3",
        params![id, total, seconds],
    )?;
    if total > prior {
        db.execute("INSERT INTO office_usage VALUES(date('now'),?1) ON CONFLICT(day) DO UPDATE SET tokens=tokens+?1",[total-prior])?;
    }
    Ok(())
}

fn conflict(message: &str) -> HttpError {
    (StatusCode::CONFLICT, message.into())
}

pub async fn resume(
    State(h): State<Hub>,
    Extension(actor): Extension<Actor>,
    Path((id, request)): Path<(String, String)>,
) -> Result<StatusCode, HttpError> {
    crate::validate_id(&request)?;
    if matches!(actor, Actor::Assignment(_)) {
        return Err(forbidden());
    }
    let mut db = h.db.lock().unwrap();
    let tx = db.transaction().map_err(internal)?;
    if crate::rollout::paused(&tx).map_err(internal)? {
        return Err(crate::draining());
    }
    let (job,state,reason):(String,String,Option<String>)=tx.query_row("SELECT coalesce(origin.job,c.job),c.state,c.detail
        FROM assignments a JOIN calls c ON c.id=a.invocation LEFT JOIN occurrences o ON o.id=a.invocation
        LEFT JOIN calls origin ON origin.id=o.issue WHERE a.invocation=?",[&id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?)))
        .optional().map_err(internal)?.ok_or_else(forbidden)?;
    if !actor.job(&tx, &job).map_err(internal)? {
        return Err(forbidden());
    }
    let owner = actor.label();
    if tx.query_row("SELECT EXISTS(SELECT 1 FROM allowance_extensions WHERE assignment=?1 AND request=?2 AND owner=?3)",
        params![id,request,owner],|r|r.get::<_,bool>(0)).map_err(internal)? {return Ok(StatusCode::NO_CONTENT);}
    if state != "allowance-paused" {
        return Err(conflict("assignment is not paused for an allowance"));
    }
    let cancelled:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM cancelled_jobs WHERE job=?2 OR job=(SELECT job FROM calls WHERE id=?1))
        OR EXISTS(SELECT 1 FROM call_lifetimes WHERE invocation=?1 AND cancel_requested)",params![id,job],|r|r.get(0)).map_err(internal)?;
    if cancelled {
        return Err(conflict("assignment was cancelled"));
    }
    let remaining = limits(&tx, &id).map_err(internal)?;
    if remaining["office_tokens_left"] == 0 {
        return Err(conflict(
            "office token allowance is exhausted for this UTC day",
        ));
    }
    let extra_tokens = if remaining["job_tokens_left"] == 0 {
        JOB_TOKENS
    } else {
        0
    };
    let extra_seconds = if remaining["seconds"] == 0 {
        ASSIGNMENT_SECONDS
    } else {
        0
    };
    tx.execute(
        "INSERT INTO allowance_extensions VALUES(?,?,?,?,?,?)",
        params![id, request, owner, reason, extra_tokens, extra_seconds],
    )
    .map_err(internal)?;
    tx.execute(
        "UPDATE calls SET state='queued',detail=NULL,result=NULL WHERE id=?",
        [id],
    )
    .map_err(internal)?;
    tx.commit().map_err(internal)?;
    let _ = h.provision_wake.try_send(());
    Ok(StatusCode::NO_CONTENT)
}
