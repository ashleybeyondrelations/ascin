use crate::{
    internal,
    participants::{forbidden, Actor},
    store, HttpError, Hub,
};
use axum::{
    extract::{Path, State},
    http::StatusCode,
    Extension, Json,
};
use rusqlite::{params, Connection, OptionalExtension};
use serde::Deserialize;
use serde_json::{json, Value};

pub(crate) fn owner_notice(tool: &str) -> bool {
    matches!(tool, "flow.owner-scope-notice.v1" | "flow.owner-scope-inbox.v1" | "flow.owner-acceptance-inbox.v1")
}

fn owner_notice_origin(db: &Connection, tool: &str, input: &Value) -> rusqlite::Result<Option<String>> {
    if !owner_notice(tool) { return Ok(None); }
    let Some(binding) = input["enrollment"].as_object() else { return Ok(None); };
    if !["app_user","host","issue","job","owner","signature","thread"].iter().all(|key|
        binding.get(*key).and_then(Value::as_str).is_some_and(|value| !value.is_empty())) {
        return Ok(None);
    }
    let (Some(issue), Some(job)) = (input["issue"].as_str(), binding["job"].as_str()) else { return Ok(None); };
    if binding["issue"] != issue { return Ok(None); }
    let original: Option<String> = db.query_row(
        "SELECT job FROM calls WHERE id=? AND tool='flow.start.v1'", [issue], |row| row.get(0)).optional()?;
    match original {
        Some(original) if original == job => Ok(Some(original)),
        Some(_) => Ok(None),
        None => {
            // A delayed service-scope callback can outlive the case row. Its
            // signed binding still points to a permanently retired origin.
            let retired: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM retired_job_identities WHERE id=?)",
                [job], |row| row.get(0))?;
            Ok(retired.then(|| job.to_owned()))
        }
    }
}

pub(crate) fn owner_notice_cancelled(db: &Connection, tool: &str, input: &Value) -> rusqlite::Result<bool> {
    let Some(job) = owner_notice_origin(db, tool, input)? else { return Ok(false); };
    db.query_row("SELECT EXISTS(SELECT 1 FROM cancelled_jobs WHERE job=?1
        UNION ALL SELECT 1 FROM retired_job_identities WHERE id=?1)", [job], |row| row.get(0))
}

fn withdraw_owner_notices(db: &Connection, job: &str) -> store::Result<()> {
    let mut query = db.prepare("SELECT id,tool,input FROM calls WHERE state IN ('queued','remote-queued')
        AND tool IN ('flow.owner-scope-notice.v1','flow.owner-scope-inbox.v1','flow.owner-acceptance-inbox.v1')")?;
    let notices = query.query_map([], |row| Ok((row.get::<_,String>(0)?,row.get::<_,String>(1)?,row.get::<_,String>(2)?)))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for (id, tool, raw) in notices {
        let input: Value = serde_json::from_str(&raw)?;
        if owner_notice_origin(db, &tool, &input)?.as_deref() == Some(job) {
            db.execute("UPDATE call_lifetimes SET cancel_requested=1 WHERE invocation=?", [&id])?;
            db.execute("UPDATE calls SET state='cancelled',detail='Originating job cancelled before owner notice dispatch'
                WHERE id=? AND state IN ('queued','remote-queued')", [&id])?;
        }
    }
    Ok(())
}

pub fn expire(db: &Connection) -> rusqlite::Result<()> {
    db.execute("UPDATE calls SET state='expired',detail='Start deadline elapsed' WHERE state IN ('queued','remote-queued') AND id IN
        (SELECT invocation FROM call_lifetimes WHERE deadline_ms IS NOT NULL AND deadline_ms<=unixepoch('subsec')*1000 AND started_ms IS NULL)",[])?;
    Ok(())
}
pub fn deadline(
    db: &Connection,
    id: &str,
    start: Option<i64>,
    prior: bool,
) -> Result<(), HttpError> {
    if prior {
        let saved: Option<i64> = db
            .query_row(
                "SELECT requested_ms FROM call_lifetimes WHERE invocation=?",
                [id],
                |r| r.get(0),
            )
            .optional()
            .map_err(internal)?
            .flatten();
        if start != saved {
            return Err((
                StatusCode::CONFLICT,
                "start deadline differs from accepted call".into(),
            ));
        }
    } else if let Some(start) = start {
        db.execute(
            "UPDATE call_lifetimes SET requested_ms=?1,deadline_ms=min(coalesce(deadline_ms,?1),?1) WHERE invocation=?2",
            params![start, id],
        )
        .map_err(internal)?;
        expire(db).map_err(internal)?;
    }
    Ok(())
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Cancel {
    #[serde(default)]
    linked: bool,
    pause: Option<String>,
}

pub(crate) fn cancel(db: &Connection, id: &str, linked: bool) -> rusqlite::Result<()> {
    db.execute("UPDATE call_lifetimes SET cancel_requested=1 WHERE invocation=?1 OR (?2 AND invocation IN(
        SELECT child FROM tool_set_dependencies WHERE parent=?1 UNION SELECT invocation FROM assignment_calls WHERE assignment=?1))",params![id,linked])?;
    db.execute("UPDATE calls SET state='cancelled',detail=CASE WHEN state='allowance-paused'
                  THEN 'Assignment cancelled while paused for an allowance' ELSE 'Cancelled before dispatch' END
                WHERE state IN('queued','remote-queued','allowance-paused') AND id IN(
                  SELECT invocation FROM call_lifetimes WHERE cancel_requested=1)",[])?;
    Ok(())
}
pub async fn cancel_call(
    State(hub): State<Hub>,
    Extension(actor): Extension<Actor>,
    Path(id): Path<String>,
    Json(req): Json<Cancel>,
) -> Result<Json<store::Receipt>, HttpError> {
    let mut db = hub.db.lock().expect("database lock");
    let tx = db.transaction().map_err(internal)?;
    if crate::rollout::paused(&tx).map_err(internal)? {
        return Err(crate::draining());
    }
    let receipt = store::receipt(&tx, &id)
        .map_err(internal)?
        .ok_or_else(forbidden)?;
    let origin_job: Option<String> = tx.query_row(
        "SELECT origin.job FROM occurrences o JOIN calls origin ON origin.id=o.issue WHERE o.id=?",
        [&id], |row| row.get(0),
    ).optional().map_err(internal)?;
    let pause = if req.pause.is_some() || matches!(receipt.state.as_str(), "allowance-paused" | "cancelled") {
        crate::allowances::latest_pause(&tx, &id).map_err(internal)?
    } else {
        None
    };
    let allowance_decision = req.pause.is_some() || receipt.state == "allowance-paused" || pause.is_some();
    let assignment_job = receipt.job.as_ref().map(|j| j.id.as_str()).unwrap_or("");
    let owner_job = if allowance_decision {
        if origin_job.is_some() && !matches!(actor, Actor::Participant(_)) {
            return Err(forbidden());
        }
        origin_job.as_deref().unwrap_or(assignment_job)
    } else {
        assignment_job
    };
    if !actor.job(&tx, owner_job).map_err(internal)? {
        return Err(forbidden());
    }
    if let Some(expected) = req.pause {
        if pause.as_deref() != Some(expected.as_str())
            || !matches!(receipt.state.as_str(), "allowance-paused" | "cancelled")
        {
            return Err((StatusCode::CONFLICT, "allowance pause has changed".into()));
        }
    }
    cancel(&tx, &id, req.linked).map_err(internal)?;
    if receipt.state == "allowance-paused" {
        crate::provision_wake::assignment_settled(&tx, &id);
    }
    let receipt = store::receipt(&tx, &id)
        .map_err(internal)?
        .ok_or_else(forbidden)?;
    tx.commit().map_err(internal)?;
    Ok(Json(receipt))
}
pub async fn job_cancellation(
    State(hub): State<Hub>,
    Extension(actor): Extension<Actor>,
    Path(id): Path<String>,
) -> Result<Json<Value>,HttpError> {
    let db = hub.db.lock().expect("database lock");
    if !actor.job(&db,&id).map_err(internal)? || crate::jobs::lookup(&db,&id).map_err(internal)?.is_none() {
        return Err(forbidden());
    }
    let cancelled: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM cancelled_jobs WHERE job=?)",
        [&id],|row| row.get(0)).map_err(internal)?;
    Ok(Json(json!({"job":id,"cancelled":cancelled})))
}

pub async fn cancel_job(
    State(hub): State<Hub>,
    Extension(actor): Extension<Actor>,
    Path(id): Path<String>,
) -> Result<Json<Value>, HttpError> {
    let mut db = hub.db.lock().expect("database lock");
    let tx = db.transaction().map_err(internal)?;
    if crate::rollout::paused(&tx).map_err(internal)? {
        return Err(crate::draining());
    }
    if !actor.job(&tx, &id).map_err(internal)?
        || crate::jobs::lookup(&tx, &id).map_err(internal)?.is_none()
    {
        return Err(forbidden());
    }
    if matches!(actor, Actor::Participant(_)) {
        // A role participant owns the work job, but only the originating case
        // owner can cancel its paused occurrence. Job cancellation must not
        // provide a second route around that decision.
        let mut origins = tx.prepare(
            "SELECT DISTINCT origin.job FROM occurrences o JOIN calls c ON c.id=o.id
             JOIN calls origin ON origin.id=o.issue
             WHERE c.job=? AND c.state='allowance-paused' AND origin.job<>c.job",
        ).map_err(internal)?;
        let jobs = origins.query_map([&id], |row| row.get::<_, String>(0)).map_err(internal)?;
        for job in jobs {
            if !actor.job(&tx, &job.map_err(internal)?).map_err(internal)? {
                return Err(forbidden());
            }
        }
    }
    cancel_job_in(&tx, &id, &actor.label()).map_err(internal)?;
    tx.commit().map_err(internal)?;
    Ok(Json(json!({"job":id,"cancelled":true})))
}

/// Caller authenticates ownership first. Commit the cancellation fence and
/// removal of stale draft consumers before follow-ups can relocate this work.
pub(crate) fn cancel_job_in(tx: &Connection, id: &str, owner: &str) -> store::Result<()> {
    tx.execute("INSERT OR IGNORE INTO cancelled_jobs VALUES(?,?)", params![id,owner])?;
    tx.execute("UPDATE invocation_waits SET state='cancelled' WHERE job=? AND state IN ('held','released')",[id])?;
    tx.execute("UPDATE call_lifetimes SET cancel_requested=1 WHERE invocation IN(SELECT id FROM calls WHERE job=?)",[id])?;
    tx.execute("UPDATE calls SET state='cancelled',detail='Job cancelled before dispatch' WHERE job=? AND state IN('queued','remote-queued')",[id])?;
    crate::batch_jobs::remove_cancelled_placements(tx,id)?;
    withdraw_owner_notices(tx,id)?;
    crate::provision_wake::settled(tx,id,None);
    Ok(())
}
pub async fn timing(
    State(hub): State<Hub>,
    Extension(actor): Extension<Actor>,
    Path(id): Path<String>,
) -> Result<Json<Value>, HttpError> {
    let db = hub.db.lock().expect("database lock");
    if !actor.receipt(&db, &id).map_err(internal)? {
        return Err(forbidden());
    }
    db.query_row("SELECT accepted_ms,deadline_ms,started_ms,ended_ms,cancel_requested,requested_ms FROM call_lifetimes WHERE invocation=?",[id],|r|Ok(Json(json!({"requested_start_by_ms":r.get::<_,Option<i64>>(5)?,"accepted_ms":r.get::<_,i64>(0)?,"start_by_ms":r.get::<_,Option<i64>>(1)?,"started_ms":r.get::<_,Option<i64>>(2)?,"ended_ms":r.get::<_,Option<i64>>(3)?,"cancel_requested":r.get::<_,bool>(4)?})))).optional().map_err(internal)?.ok_or_else(forbidden)
}
