use crate::{internal, store, validate_id, HttpError, Hub};
use axum::{
    extract::{Path, State},
    http::StatusCode,
    Extension, Json,
};
use rusqlite::{params, Connection, OptionalExtension};
use serde::Deserialize;
use serde_json::Value;
use sha2::{Digest, Sha256};

#[derive(Clone)]
pub enum Actor {
    Operator,
    Participant(String),
    Assignment(String),
}

impl Actor {
    pub fn label(&self) -> String {
        match self {
            Self::Operator => "operator".into(),
            Self::Participant(id) => format!("participant:{id}"),
            Self::Assignment(id) => format!("assignment:{id}"),
        }
    }

    pub fn authenticate(db: &Connection, bearer: &str) -> rusqlite::Result<Option<Self>> {
        let digest = format!("{:x}", Sha256::digest(bearer.as_bytes()));
        db.query_row(
            "SELECT id FROM participants WHERE token_sha256=?",
            [digest],
            |row| row.get(0),
        )
        .optional()
        .map(|id| id.map(Self::Participant))
    }

    pub fn job(&self, db: &Connection, job: &str) -> rusqlite::Result<bool> {
        match self {
            Self::Operator => Ok(true),
            Self::Participant(id) => db.query_row("SELECT EXISTS(
                SELECT 1 FROM jobs j JOIN participants p ON p.id=j.owner
                JOIN agent_roles r ON r.id=p.role AND r.job_type=j.job_type AND r.source_set=j.source_set
                JOIN receiver_bindings b ON b.receiver=p.receiver AND b.job_type=r.job_type AND b.source_set=r.source_set
                WHERE j.id=?1 AND p.id=?2 AND j.receiver=p.receiver)", params![job,id], |r|r.get(0)),
            Self::Assignment(id) => db.query_row("SELECT EXISTS(SELECT 1 FROM calls c LEFT JOIN assignment_context ctx ON ctx.assignment=c.id WHERE c.id=?1 AND (c.job=?2 OR ctx.job=?2) AND c.state='running')",
                params![id,job], |r|r.get(0)),
        }
    }

    pub fn receipt(&self, db: &Connection, id: &str) -> rusqlite::Result<bool> {
        if matches!(self, Self::Operator) {
            return Ok(true);
        }
        if db.query_row("SELECT EXISTS(SELECT 1 FROM retired_call_identities WHERE id=?1 AND caller=?2)",
            params![id,self.label()], |r| r.get::<_,bool>(0))? {
            return Ok(true);
        }
        let record: Option<(Option<String>, Option<String>)> = db.query_row(
            "SELECT job, CASE WHEN tool IN ('flow.status.v1','flow.status.compact.v1') AND json_extract(result,'$.kind')='batch'
                THEN json_extract(input,'$.issue') END FROM calls WHERE id=?",
            [id], |r| Ok((r.get(0)?, r.get(1)?)),
        ).optional()?;
        if let Some((job, batch)) = record {
            // A batch lookup may have been submitted in a different Flow job.
            if let Some(batch) = batch {
                if !self.job(db, &batch)? {
                    return Ok(false);
                }
            }
            if let Some(job) = job {
                if self.job(db, &job)? {
                    return Ok(true);
                }
            }
        }
        if let Self::Participant(p) = self {
            return db.query_row(
                "SELECT EXISTS(SELECT 1 FROM handoffs WHERE invocation=? AND recipient=?)",
                params![id, p],
                |r| r.get(0),
            );
        }
        Ok(false)
    }

    pub fn action(
        &self,
        db: &Connection,
        job: &str,
        tool: &str,
        input: &Value,
    ) -> rusqlite::Result<bool> {
        if !self.job(db, job)? {
            return Ok(false);
        }
        if matches!(
            tool,
            "case.record.read.v1" | "case.record.update.v1" | crate::case_records::ASSIGNMENT_CONTEXT
        ) {
            let Self::Assignment(id) = self else { return Ok(false); };
            return db.query_row("SELECT EXISTS(SELECT 1 FROM assignments a
                JOIN occurrences o ON o.id=a.invocation JOIN calls c ON c.id=a.invocation
                JOIN jobs j ON j.id=c.job JOIN participants p ON p.id=j.owner AND p.id=o.worker
                WHERE a.invocation=?1 AND c.job=?2 AND c.state='running'
                AND p.role=json_extract(a.settings,'$.id') AND EXISTS(SELECT 1 FROM json_each(a.settings,'$.tools') t
                    WHERE json_extract(t.value,'$.id')=?3))", params![id,job,tool], |r|r.get(0));
        }
        if tool == "case.route.v1" {
            let Self::Assignment(id) = self else {
                return Ok(false);
            };
            return db.query_row(
                "SELECT EXISTS(
                 SELECT 1 FROM assignments a JOIN occurrences o ON o.id=a.invocation
                 JOIN calls c ON c.id=a.invocation JOIN jobs j ON j.id=c.job
                 JOIN participants p ON p.id=j.owner AND p.id=o.worker AND p.receiver=j.receiver
                 JOIN agent_roles r ON r.id=p.role AND r.job_type=j.job_type AND r.source_set=j.source_set,
                 json_each(a.settings,'$.tools') t
                 WHERE a.invocation=?1 AND j.id=?2 AND o.dispatcher='flow-route'
                   AND r.id=json_extract(a.settings,'$.id') AND json_extract(t.value,'$.id')='case.route.v1')",
                params![id, job],
                |r| r.get(0),
            );
        }
        if tool == "source.query.v1"
            && db.query_row(
                "SELECT EXISTS(SELECT 1 FROM job_shared_sources WHERE job=?)",
                [job],
                |r| r.get(0),
            )?
        {
            return match self{
                Self::Assignment(id)=>db.query_row("SELECT EXISTS(SELECT 1 FROM assignments a,json_each(a.settings,'$.tools') t WHERE a.invocation=? AND json_extract(t.value,'$.id')='source.query.v1')",[id],|r|r.get(0)),
                _=>Ok(true),
            };
        }
        match self {
            Self::Operator=>Ok(true),
            Self::Participant(id)=>db.query_row("SELECT EXISTS(SELECT 1 FROM participants p
                WHERE p.id=?1 AND (EXISTS(SELECT 1 FROM agent_actions a WHERE a.role=p.role AND a.tool=?2)
                OR (?2='agent.provision.v1' AND p.role=?3)))",params![id,tool,input["role"].as_str()],|r|r.get(0)),
            Self::Assignment(id)=>db.query_row("SELECT EXISTS(SELECT 1 FROM assignments a, json_each(a.settings,'$.tools') t
                JOIN agent_actions allowed ON allowed.role=json_extract(a.settings,'$.id') AND allowed.tool=?2
                JOIN calls c ON c.id=a.invocation JOIN jobs j ON j.id=c.job
                WHERE a.invocation=?1 AND json_extract(t.value,'$.id')=?2
                AND (j.owner IS NULL OR EXISTS(SELECT 1 FROM participants p JOIN agent_roles r ON r.id=p.role
                  WHERE p.id=j.owner AND p.receiver=j.receiver AND p.role=allowed.role AND r.job_type=j.job_type AND r.source_set=j.source_set)))",
                params![id,tool],|r|r.get(0)),
        }
    }
}

pub fn forbidden() -> HttpError {
    (StatusCode::FORBIDDEN, "outside caller authority".into())
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Enrollment {
    role: String,
    receiver: String,
    token_sha256: String,
}

pub async fn enroll(
    State(hub): State<Hub>,
    Path(id): Path<String>,
    Json(req): Json<Enrollment>,
) -> Result<StatusCode, HttpError> {
    validate_id(&id)?;
    let digest = &req.token_sha256;
    if digest.len() != 64
        || !digest
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return Err((
            StatusCode::BAD_REQUEST,
            "expected lowercase SHA-256 token digest".into(),
        ));
    }
    let db = hub.db.lock().expect("database lock");
    if crate::rollout::paused(&db).map_err(internal)? {
        return Err(crate::draining());
    }
    let changed=db.execute("INSERT INTO participants(id,token_sha256,role,receiver)
        SELECT ?1,?2,r.id,b.receiver FROM agent_roles r JOIN receiver_bindings b
        ON b.job_type=r.job_type AND b.source_set=r.source_set WHERE r.id=?3 AND b.receiver=?4
        AND NOT EXISTS(SELECT 1 FROM scoped_roles sr WHERE sr.role=r.id AND json_extract(sr.definition,'$.receiver')<>b.receiver)
        AND NOT EXISTS(SELECT 1 FROM participants WHERE token_sha256=?2 AND id<>?1)
        ON CONFLICT(id) DO UPDATE SET token_sha256=excluded.token_sha256 WHERE participants.role=excluded.role AND participants.receiver=excluded.receiver",
        params![id,digest,req.role,req.receiver]).map_err(internal)?;
    if changed == 0 {
        return Err((
            StatusCode::CONFLICT,
            "invalid scope or conflicting enrollment".into(),
        ));
    }
    Ok(StatusCode::NO_CONTENT)
}

pub async fn handoff(
    State(hub): State<Hub>,
    Extension(actor): Extension<Actor>,
    Path((call, recipient)): Path<(String, String)>,
) -> Result<StatusCode, HttpError> {
    let db = hub.db.lock().expect("database lock");
    if crate::rollout::paused(&db).map_err(internal)? {
        return Err(crate::draining());
    }
    let Some(job) = db
        .query_row(
            "SELECT job FROM calls WHERE id=? AND state='succeeded'",
            [&call],
            |r| r.get::<_, String>(0),
        )
        .optional()
        .map_err(internal)?
    else {
        return Err(forbidden());
    };
    let review_to_compiler = match &actor {
        Actor::Participant(dispatcher) => db
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM calls c JOIN assignment_calls ac ON ac.invocation=c.id
              JOIN occurrences o ON o.id=ac.assignment
              JOIN calls report ON report.id=o.report JOIN json_each(report.result,'$.evidence') e
              JOIN participants p ON p.id=?3 AND p.role='compile.v1'
              WHERE c.id=?1 AND o.dispatcher=?2 AND c.tool='case.check.v1' AND e.value=c.id
                AND json_extract(c.result,'$.passed')=1 AND json_type(c.result,'$.commit')='text'
                AND json_extract(report.result,'$.outcome')='passed')",
                params![call, dispatcher, recipient],
                |row| row.get::<_, bool>(0),
            )
            .map_err(internal)?,
        _ => false,
    };
    if !review_to_compiler && !actor.job(&db, &job).map_err(internal)? {
        return Err(forbidden());
    }
    let eligible:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM participants p JOIN agent_roles r ON r.id=p.role JOIN jobs j ON j.source_set=r.source_set AND j.receiver=p.receiver WHERE j.id=? AND p.id=?)",params![job,recipient],|r|r.get(0)).map_err(internal)?;
    if !eligible {
        return Err(forbidden());
    }
    db.execute(
        "INSERT OR IGNORE INTO handoffs VALUES(?,?)",
        params![call, recipient],
    )
    .map_err(internal)?;
    Ok(StatusCode::NO_CONTENT)
}

pub fn settings(db: &Connection, id: &str) -> store::Result<Value> {
    let raw: String = db.query_row(
        "SELECT s.settings FROM participants p JOIN role_settings s ON s.id=p.role WHERE p.id=?",
        [id],
        |r| r.get(0),
    )?;
    Ok(serde_json::from_str(&raw)?)
}
