//! Persist provider usage and owner-authorized extensions across assignment continuations.
use crate::{
    internal,
    participants::{forbidden, Actor},
    runtime_settings::RuntimeSettings,
    HttpError, Hub,
};
use axum::{
    extract::{Path, State},
    http::StatusCode,
    Extension,
};
use rusqlite::{params, Connection, OptionalExtension};
use serde_json::{json, Value};

pub(crate) struct Budget {
    tokens: i64,
    seconds: i64,
    token_limit: i64,
    time_limit: i64,
    office_tokens: i64,
    office_reopens: String,
    office_limit: i64,
    assignment_seconds: i64,
    assignment_tokens: i64,
}

impl Budget {
    pub(crate) fn read(
        db: &Connection,
        id: &str,
        settings: &RuntimeSettings,
    ) -> rusqlite::Result<Self> {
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
               coalesce((SELECT tokens FROM assignment_usage WHERE assignment=?1),0),
               strftime('%Y-%m-%dT%H:%M:%SZ','now','start of day','+1 day')", [id], |row| {
            Ok(Self {
                tokens: row.get(0)?,
                seconds: row.get(1)?,
                token_limit: settings.issue_tokens.saturating_add(row.get::<_, i64>(2)?),
                time_limit: settings.issue_seconds.saturating_add(row.get::<_, i64>(3)?),
                office_tokens: row.get(4)?,
                assignment_tokens: row.get(5)?,
                office_reopens: row.get(6)?,
                office_limit: settings.office_tokens_per_utc_day,
                assignment_seconds: settings.assignment_seconds,
            })
        })
    }

    pub(crate) fn remaining(&self) -> Value {
        json!({"seconds":self.assignment_seconds.min((self.time_limit-self.seconds).max(0)),
               "job_tokens_left":(self.token_limit-self.tokens).max(0),
               "office_tokens_left":(self.office_limit-self.office_tokens).max(0),
               "assignment_tokens":self.assignment_tokens})
    }

    pub(crate) fn snapshot(&self, reason: &str, provider_time: Option<(i64, i64)>, legacy: bool) -> Value {
        let (kind, counters) = match reason {
            "provider time allowance exhausted" => ("provider-time", provider_time),
            "job time allowance exhausted" => ("job-time", Some((self.seconds, self.time_limit))),
            "job token allowance exhausted" => ("job-token", Some((self.tokens, self.token_limit))),
            "office token allowance exhausted" | "office token allowance is exhausted for this UTC day" =>
                ("office-token", (!legacy).then_some((self.office_tokens, self.office_limit))),
            _ => ("unknown", None),
        };
        let mut pause = json!({"kind":kind,"detail":reason});
        if let Some((usage, limit)) = counters {
            pause["usage"] = json!(usage);
            pause["limit"] = json!(limit);
        }
        if kind == "office-token" && !legacy {
            pause["reopens_at"] = json!(self.office_reopens);
        }
        pause
    }
}

pub(crate) fn record_pause(db: &Connection, assignment: &str, snapshot: &Value) -> rusqlite::Result<()> {
    db.execute(
        "INSERT INTO allowance_pauses(id,assignment,snapshot)
         VALUES('allowance-pause-'||lower(hex(randomblob(16))),?1,?2)",
        params![assignment, snapshot.to_string()],
    )?;
    Ok(())
}

pub(crate) fn backfill_pauses(db: &Connection) -> rusqlite::Result<()> {
    let mut statement = db.prepare(
        "SELECT a.invocation,c.detail FROM assignments a JOIN calls c ON c.id=a.invocation
         WHERE c.state='allowance-paused' AND c.detail IS NOT NULL",
    )?;
    let rows = statement.query_map([], |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for (assignment, reason) in rows {
        // Legacy provider windows and the day of an office pause were never saved.
        // A job's usage and extensions still describe its last paused state.
        let snapshot = Budget::read(db, &assignment, &RuntimeSettings::default())?
            .snapshot(&reason, None, true);
        record_pause(db, &assignment, &snapshot)?;
    }
    Ok(())
}

pub(crate) fn latest_pause(db: &Connection, assignment: &str) -> rusqlite::Result<Option<String>> {
    db.query_row(
        "SELECT id FROM allowance_pauses WHERE assignment=? ORDER BY rowid DESC LIMIT 1",
        [assignment], |row| row.get(0),
    ).optional()
}

pub(crate) fn cancelled(db: &Connection, assignment: &str) -> rusqlite::Result<bool> {
    db.query_row(
        "SELECT EXISTS(SELECT 1 FROM calls c LEFT JOIN occurrences o ON o.id=c.id
           LEFT JOIN calls origin ON origin.id=o.issue WHERE c.id=?1 AND (
             EXISTS(SELECT 1 FROM cancelled_jobs WHERE job IN (c.job,origin.job))
             OR EXISTS(SELECT 1 FROM call_lifetimes WHERE invocation IN (c.id,origin.id) AND cancel_requested)))",
        [assignment], |row| row.get(0),
    )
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
    let (job,state,reason,occurrence):(String,String,Option<String>,bool)=tx.query_row(
        "SELECT coalesce(origin.job,c.job),c.state,c.detail,o.id IS NOT NULL
         FROM assignments a JOIN calls c ON c.id=a.invocation LEFT JOIN occurrences o ON o.id=a.invocation
         LEFT JOIN calls origin ON origin.id=o.issue WHERE a.invocation=?",
        [&id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?)))
        .optional().map_err(internal)?.ok_or_else(forbidden)?;
    if (occurrence && !matches!(actor, Actor::Participant(_))) || !actor.job(&tx, &job).map_err(internal)? {
        return Err(forbidden());
    }
    let owner = actor.label();
    if tx.query_row("SELECT EXISTS(SELECT 1 FROM allowance_extensions WHERE assignment=?1 AND request=?2 AND owner=?3)",
        params![id,request,owner],|r|r.get::<_,bool>(0)).map_err(internal)? {return Ok(StatusCode::NO_CONTENT);}
    if state != "allowance-paused" {
        return Err(conflict("assignment is not paused for an allowance"));
    }
    if request.starts_with("allowance-pause-")
        && latest_pause(&tx, &id).map_err(internal)?.as_deref() != Some(request.as_str())
    {
        return Err(conflict("allowance pause has changed"));
    }
    if cancelled(&tx, &id).map_err(internal)? {
        return Err(conflict("assignment was cancelled"));
    }
    let budget = Budget::read(&tx, &id, &h.settings).map_err(internal)?;
    let remaining = budget.remaining();
    if remaining["office_tokens_left"] == 0 {
        return Err(conflict(
            "office token allowance is exhausted for this UTC day",
        ));
    }
    let extra_tokens = if remaining["job_tokens_left"] == 0 {
        h.settings.issue_tokens.min(i64::MAX - budget.token_limit)
    } else {
        0
    };
    let extra_seconds = if remaining["seconds"] == 0 {
        h.settings.assignment_seconds.min(i64::MAX - budget.time_limit)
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
