use crate::{
    jobs::{self, HintError, OpenJob, Opening, StartingHint},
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
    #[serde(default)]
    start_here: Vec<StartingHint>,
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
        let opening = jobs::open_with_hints(
            &tx,
            &req.job,
            &OpenJob {
                receiver,
                job_type: kind,
                candidate: req.candidate,
            },
            Some(owner),
            &actor,
            &req.start_here,
            |job| {
                if let Some(id) = assignment {
                    tx.execute(
                        "INSERT INTO assignment_context VALUES(?,?)
                         ON CONFLICT(assignment) DO UPDATE SET job=excluded.job",
                        params![id, job.id],
                    )?;
                }
                Ok(())
            },
        )
        .map_err(|error| -> store::Error {
            match error {
                HintError::Conflict => "job ID already used with different starting hints".into(),
                HintError::Forbidden => "starting hint outside caller authority".into(),
                HintError::Invalid(reason) => reason.into(),
                HintError::Database(error) => error.into(),
            }
        })?;
        let job = match opening {
            Opening::Open(job) => job,
            Opening::SourceUnavailable(reason) => return Err(reason.into()),
            _ => return Err("job outside scope or conflicting request".into()),
        };
        serde_json::to_value(jobs::readback(&tx, &actor, job)?)?
    } else {
        let id = work.input["invocation"]
            .as_str()
            .ok_or("expected invocation")?;
        let shared = if let (Some(a), Some(p)) = (assignment, &owner) {
            tx.query_row(
                "SELECT EXISTS (
                     SELECT 1 FROM occurrence_handoffs h JOIN calls a ON a.id=h.assignment
                     WHERE h.assignment=?1 AND h.invocation=?2 AND a.job=?4
                     UNION ALL
                     SELECT 1 FROM handoffs WHERE invocation=?2 AND recipient=?3
                       AND NOT EXISTS (SELECT 1 FROM occurrences WHERE id=?1)
                 )",
                params![a, id, p, origin],
                |row| row.get::<_, bool>(0),
            )?
        } else {
            false
        };
        let deployment = assignment.map(|a| crate::occurrences::has_deployment_receipt(&tx, a, id))
            .transpose()?.unwrap_or(false);
        let indexed=assignment.map(|a|crate::case_manifest::readable_receipt(&tx,a,id)).transpose()?.unwrap_or(false);
        if !deployment && !shared && !indexed && !actor.receipt(&tx, id)? {
            return Err("receipt outside job authority".into());
        }
        let mut receipt = json!(store::receipt(&tx, id)?.ok_or("receipt unavailable")?);
        if let Some(pin)=crate::case_manifest::handoff_pin(&tx,id)? {receipt["case_handoff"]=pin;}
        if assignment == Some(id) {
            let job = jobs::lookup(&tx, &origin)?.ok_or("assignment job unavailable")?;
            let hints = jobs::authorized_start_here(&tx, &actor, &job)?;
            if !hints.is_empty() {
                receipt["start_here"] = serde_json::to_value(hints)?;
            }
            let saved: Option<(Option<String>, Option<String>, Option<String>, Option<String>)> = tx.query_row(
                "SELECT json_extract(o.request,'$.handoff_overflow'),s.source_set,
                        json_extract(o.request,'$.review_approval'),
                        json_extract(o.request,'$.test_evidence.routing_contract')
                 FROM occurrences o LEFT JOIN calls origin ON origin.id=o.issue
                 LEFT JOIN job_source_sets s ON s.job=origin.job WHERE o.id=?",
                [id], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            ).optional()?;
            if let Some((overflow, source_set, approval, routing)) = saved {
                if let Some(content) = overflow {
                    receipt["handoff_overflow"] = json!({"case_source_set":source_set,
                        "content":serde_json::from_str::<serde_json::Value>(&content)?});
                }
                if let Some(content) = approval {
                    receipt["review_approval"] = serde_json::from_str(&content)?;
                }
                if let Some(content) = routing {
                    receipt["routing_contract"] = serde_json::from_str(&content)?;
                }
            }
        }
        if let Some(assignment) = assignment.filter(|_| shared) {
            let continuation: Option<String> = tx.query_row(
                "SELECT n.answer FROM continuations n
                 JOIN occurrences previous ON previous.id=n.parent
                 JOIN occurrences current ON current.id=?1 AND current.issue=previous.issue
                     AND current.dispatcher=previous.dispatcher
                 WHERE n.parent=?2",
                params![assignment,id], |row| row.get(0),
            ).optional()?;
            if let Some(answer) = continuation {
                receipt["case_continuation"] = json!({"parent":id,"answer":answer});
            }
        }
        receipt
    };
    revisions::completed(&tx, &work.id, &result)?;
    tx.commit()?;
    Ok(())
}

/// Resolve scratch from the admitted invocation. Callers supply only an entry name.
pub fn scratch(db: &Mutex<Connection>, state: &std::path::Path, work: &Work) -> Result<()> {
    let mut db = db.lock().expect("database lock");
    let tx = db.transaction()?;
    let set: String = tx.query_row(
        "SELECT s.source_set FROM calls c JOIN job_source_sets s ON s.job=c.job WHERE c.id=?",
        [&work.id],
        |row| row.get(0),
    )?;
    let input = work.input.as_object().ok_or("expected scratch input")?;
    let result = if work.tool.id == "scratch.clear.v1" {
        if !input.is_empty() {
            return Err("clear takes no arguments".into());
        }
        let count = tx.execute("DELETE FROM job_scratch WHERE source_set=?", [&set])?;
        json!({"source_set":set,"cleared":count})
    } else {
        let name = input
            .get("name")
            .and_then(|v| v.as_str())
            .ok_or("missing scratch name")?;
        if name.is_empty() || name.len() > 128 {
            return Err("invalid scratch name".into());
        }
        if work.tool.id == "scratch.write.v1" {
            let content = input
                .get("content")
                .and_then(|v| v.as_str())
                .ok_or("expected text content")?;
            if input.len() != 2 || content.len() > 512 * 1024 {
                return Err("invalid scratch write".into());
            }
            tx.execute(
                "INSERT INTO job_scratch VALUES(?,?,?) ON CONFLICT(source_set,name)
                DO UPDATE SET invocation=excluded.invocation",
                params![set, name, work.id],
            )?;
            {
                let case:Option<(String,String)>=tx.query_row("SELECT COALESCE((SELECT case_id FROM batch_case_occurrences WHERE occurrence=o.id),o.issue),o.id FROM assignment_calls a
                    JOIN occurrences o ON o.id=a.assignment WHERE a.invocation=?",[&work.id],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
                if let Some((case,occurrence))=case {
                    let reference=crate::artifacts::retain_text(state,&work.id,content)?;
                    tx.execute("UPDATE calls SET artifact_sha256=? WHERE id=?",params![reference["sha256"].as_str(),work.id])?;
                    crate::case_records::ensure_case(&tx,&case)?;
                    use sha2::{Digest,Sha256};
                    let section=format!("draft/scratch/{}",format!("{:x}",Sha256::digest(name.as_bytes())));
                    let previous=crate::case_records::read(&tx,&case,&section,None)?;
                    let revision=previous.as_ref().and_then(|v|v["revision"].as_u64()).unwrap_or(0);
                    crate::case_records::put_validated(&tx,&case,&section,revision,
                        &json!({"artifact":reference,"purpose":"scratch_work","name":name}),
                        "core:scratch",Some(&occurrence),work.commit.as_deref().unwrap_or(""),&work.id)?;
                    json!({"source_set":set,"name":name,"retained":reference,"case_section":section})
                } else {json!({"source_set":set,"name":name})}
            }
        } else {
            if input.len() != 1 {
                return Err("read takes only an entry name".into());
            }
            let content: String = tx
                .query_row(
                    "SELECT json_extract(c.input,'$.content') FROM job_scratch s
                JOIN calls c ON c.id=s.invocation WHERE s.source_set=? AND s.name=?",
                    params![set, name],
                    |row| row.get(0),
                )
                .optional()?
                .ok_or("scratch entry unavailable")?;
            json!({"source_set":set,"name":name,"content":content})
        }
    };
    revisions::completed(&tx, &work.id, &result)?;
    tx.commit()?;
    Ok(())
}
