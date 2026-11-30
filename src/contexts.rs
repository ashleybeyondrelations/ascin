use crate::{
    jobs::{self, OpenJob, Opening},
    participants::Actor,
    revisions,
    store::{self, Result, Work},
};
use rusqlite::{params, Connection, OptionalExtension};
use serde::Deserialize;
use serde_json::json;
use std::sync::Mutex;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Open {
    job: String,
    candidate: Option<String>,
}
pub fn run(db: &Mutex<Connection>, work: &Work) -> Result<()> {
    let mut db = db.lock().expect("database lock");
    let tx = db.transaction()?;
    let (origin,owner,receiver,kind,caller):(String,Option<String>,String,String,String)=tx.query_row(
        "SELECT j.id,j.owner,j.receiver,j.job_type,c.caller FROM calls c JOIN jobs j ON j.id=c.job WHERE c.id=?",[&work.id],
        |r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?)))?;
    let assignment = caller.strip_prefix("assignment:");
    let actor = if let Some(id) = assignment {
        Actor::Assignment(id.into())
    } else if let Some(id) = caller.strip_prefix("participant:") {
        Actor::Participant(id.into())
    } else if caller == "operator" {
        Actor::Operator
    } else {
        return Err("unrecognized caller".into());
    };
    if !actor.job(&tx, &origin)? {
        return Err("caller no longer owns this job context".into());
    }
    let result = if work.tool.id == "job.open.v1" {
        let req: Open = serde_json::from_value(work.input.clone())?;
        crate::validate_id(&req.job).map_err(|e| e.1)?;
        let owner = owner
            .as_deref()
            .ok_or("a participant-owned context is required")?;
        let job = match jobs::open_in(
            &tx,
            &req.job,
            &OpenJob {
                receiver,
                job_type: kind,
                candidate: req.candidate,
            },
            Some(owner),
        )? {
            Opening::Open(job) => job,
            Opening::SourceUnavailable(reason) => return Err(reason.into()),
            _ => return Err("job outside scope or conflicting request".into()),
        };
        if let Some(id) = assignment {
            tx.execute("INSERT INTO assignment_context VALUES(?,?) ON CONFLICT(assignment) DO UPDATE SET job=excluded.job",params![id,job.id])?;
        }
        serde_json::to_value(job)?
    } else {
        let id = work.input["invocation"]
            .as_str()
            .ok_or("expected invocation")?;
        let shared = if let (Some(_), Some(p)) = (assignment, &owner) {
            tx.query_row(
                "SELECT 1 FROM handoffs WHERE invocation=? AND recipient=?",
                params![id, p],
                |_| Ok(()),
            )
            .optional()?
            .is_some()
        } else {
            false
        };
        if !shared && !actor.receipt(&tx, id)? {
            return Err("receipt outside job authority".into());
        }
        json!(store::receipt(&tx, id)?.ok_or("receipt unavailable")?)
    };
    revisions::completed(&tx, &work.id, &result)?;
    tx.commit()?;
    Ok(())
}
