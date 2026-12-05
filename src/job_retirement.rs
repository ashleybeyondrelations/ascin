//! Admission authority for the Flow-owned backup/removal utility.
use crate::{internal, participants::Actor, HttpError};
use axum::http::StatusCode;
use rusqlite::Connection;
use serde_json::{json, Value};

pub(crate) const TOOL: &str = "flow.job-retire.v1";

pub(crate) fn permitted(db: &Connection, actor: &Actor, control_job: Option<&str>, input: &Value)
    -> rusqlite::Result<bool>
{
    let Some(target) = input["job"].as_str() else { return Ok(false); };
    if control_job == Some(target) || !actor.job(db, target)? { return Ok(false); }
    db.query_row("SELECT EXISTS(SELECT 1 FROM jobs j JOIN cancelled_jobs c ON c.job=j.id WHERE j.id=?)",
        [target], |row| row.get(0))
}

pub(crate) fn claim(db: &Connection, invocation: &str) -> Result<Value, HttpError> {
    let (input, actor): (String, Option<String>) = db.query_row(
        "SELECT input,caller FROM calls WHERE id=? AND tool='flow.job-retire.v1'", [invocation],
        |row| Ok((row.get(0)?,row.get(1)?))).map_err(internal)?;
    let input: Value = serde_json::from_str(&input).map_err(internal)?;
    let (Some(target), Some(actor)) = (input["job"].as_str(), actor) else {
        return Err((StatusCode::CONFLICT,"retirement invocation has no admitted authority".into()));
    };
    // The immutable invocation parameters and admitted caller are the durable
    // authorization witness. A retry must remain claimable after the dataset
    // owner has removed the cancelled target, before Flow acknowledges success.
    Ok(json!({"job":target,"cancelled":true,"actor":actor}))
}
