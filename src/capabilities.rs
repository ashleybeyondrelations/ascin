use crate::{
    internal, revisions,
    schema::Schema,
    store::{Result, Tool, Work},
    HttpError, Hub,
};
use axum::{
    extract::{Path, State},
    http::StatusCode,
    Json,
};
use rusqlite::{params, Connection, OptionalExtension};
use serde::Deserialize;
use serde_json::{json, Value};
use std::{path::Path as FsPath, sync::Mutex};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Definition {
    id: String,
    description: String,
    entry: String,
    input_schema: Schema,
    output_schema: Schema,
    artifact_field: Option<String>,
}

pub(crate) fn valid_name(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 80
        && s.split('.').all(|part| {
            !part.is_empty()
                && part
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        })
}

pub fn define(db: &Mutex<Connection>, work: &Work) -> Result<()> {
    let req: Definition = serde_json::from_value(work.input.clone())?;
    if !valid_name(&req.id)
        || req.description.trim().is_empty()
        || req.description.len() > 1024
        || !req.entry.ends_with(".py")
        || req.entry.len() > 256
        || !req.entry.split('/').all(|s| {
            !s.is_empty()
                && !s.starts_with('.')
                && s.bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
        })
    {
        return Err("invalid tool identity or Python entry".into());
    }
    req.input_schema.check()?;
    req.output_schema.check()?;
    let input = serde_json::to_value(&req.input_schema)?;
    if input["type"] != "object" {
        return Err("tool input schema must describe an object".into());
    }
    if let Some(field) = &req.artifact_field {
        if input["properties"][field]["type"] != "object" {
            return Err("artifact field must be a declared reference object".into());
        }
    }
    let tool = Tool {
        artifact_field: req.artifact_field,
        id: req.id,
        description: req.description,
        program: "python3".into(),
        args: vec!["-I".into(), req.entry],
        protocol: Some(revisions::EXECUTION.into()),
        output_binary: None,
        input_schema: Some(input),
        output_schema: Some(req.output_schema),
    };
    let raw = serde_json::to_string(&tool)?;
    let mut db = db.lock().expect("database lock");
    let tx = db.transaction()?;
    tx.execute(
        "INSERT OR IGNORE INTO tools VALUES(?,?)",
        params![tool.id, raw],
    )?;
    if !tx.query_row(
        "SELECT definition=? FROM tools WHERE id=?",
        params![raw, tool.id],
        |r| r.get::<_, bool>(0),
    )? {
        return Err("tool ID already has a different immutable definition".into());
    }
    revisions::completed(&tx, &work.id, &json!({"tool":tool.id,"effects":"pure"}))?;
    tx.commit()?;
    Ok(())
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Check {
    input: Value,
    expected: Value,
}

pub async fn require_check(
    State(hub): State<Hub>,
    Path(id): Path<String>,
    Json(req): Json<Check>,
) -> std::result::Result<StatusCode, HttpError> {
    let db = hub.db.lock().expect("database lock");
    register_check(&db, id, req)?;
    Ok(StatusCode::NO_CONTENT)
}

pub(crate) fn register_check(
    db: &Connection,
    id: String,
    req: Check,
) -> std::result::Result<(), HttpError> {
    if crate::rollout::paused(db).map_err(internal)? {
        return Err(crate::draining());
    }
    let bad = |e: crate::store::Error| (StatusCode::BAD_REQUEST, e.to_string());
    let tool = revisions::recipe(db, &id).map_err(bad)?;
    validate_input(&tool, &req.input).map_err(bad)?;
    tool.output_schema
        .ok_or((
            StatusCode::CONFLICT,
            "requires a registered output contract".into(),
        ))?
        .validate(&req.expected)
        .map_err(bad)?;
    let n=db.execute("INSERT INTO tool_checks VALUES(?1,?2,?3) ON CONFLICT(tool) DO UPDATE SET tool=excluded.tool WHERE input=?2 AND expected=?3",params![id,req.input.to_string(),req.expected.to_string()]).map_err(internal)?;
    if n == 0 {
        return Err((
            StatusCode::CONFLICT,
            "check already enrolled for this contract".into(),
        ));
    }
    Ok(())
}

pub fn validate_input(tool: &Tool, input: &Value) -> Result<()> {
    let schema: Schema = serde_json::from_value(
        tool.input_schema
            .clone()
            .ok_or("missing tool input schema")?,
    )?;
    schema.validate(input)
}

// Flow grants belong to the occurrence's original job. Other job types keep their
// participant handoffs and operator-created jobs keep bootstrap access.
pub fn accessible(db: &Connection, job: &str, reference: &str) -> rusqlite::Result<bool> {
    db.query_row(
        "SELECT EXISTS (
             SELECT 1 FROM jobs j JOIN calls c ON c.id=?2 JOIN jobs origin ON origin.id=c.job
             WHERE j.id=?1 AND (
                 j.owner IS NULL OR c.job=j.id OR EXISTS (
                     SELECT 1 FROM calls a JOIN occurrence_handoffs h ON h.assignment=a.id
                     WHERE a.job=j.id AND h.invocation=c.id
                 ) OR (
                     NOT EXISTS (SELECT 1 FROM calls a JOIN occurrences o ON o.id=a.id WHERE a.job=j.id)
                     AND (
                         EXISTS (SELECT 1 FROM handoffs h WHERE h.invocation=c.id AND h.recipient=j.owner)
                         OR (origin.owner=j.owner AND NOT EXISTS (
                             SELECT 1 FROM calls a JOIN occurrences o ON o.id=a.id WHERE a.job=origin.id
                         ))
                     )
                 )
             )
         )",
        params![job, reference],
        |r| r.get(0),
    )
}

pub fn check(db: &Mutex<Connection>, state: &FsPath, work: &Work) -> Result<()> {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Request {
        revision: String,
    }
    let req: Request = serde_json::from_value(work.input.clone())?;
    let (revision, tool, input, expected) = {
        let db = db.lock().expect("database lock");
        let revision = revisions::checked_revision(&db, &req.revision, work)?;
        let (job, other, independent): (String, String, bool) = db.query_row(
            "SELECT c.job,p.job,
             j.owner IS NULL OR j.owner IS NOT o.owner FROM calls c JOIN jobs j ON j.id=c.job
             JOIN calls p ON p.id=?2 JOIN jobs o ON o.id=p.job WHERE c.id=?1",
            params![work.id, req.revision],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )?;
        if job == other || !independent || !accessible(&db, &job, &req.revision)? {
            return Err("independent tester and accessible revision required".into());
        }
        let tool = revisions::recipe(&db, &revision.tool)?;
        let (input, expected): (String, String) = db
            .query_row(
                "SELECT input,expected FROM tool_checks WHERE tool=?",
                [&tool.id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?
            .ok_or("owner check missing")?;
        (
            revision,
            tool,
            serde_json::from_str(&input)?,
            serde_json::from_str::<Value>(&expected)?,
        )
    };
    let input = crate::artifacts::input(db, state, &work.id, &tool, input)?;
    let (_, result) = crate::worker::execute_worktree(
        state,
        revision.repository,
        Some(revision.commit),
        &work.id,
        tool,
        input,
    )?;
    if result.as_ref() != Some(&expected) {
        return Err("owner check failed".into());
    }
    let mut db = db.lock().expect("database lock");
    let tx = db.transaction()?;
    tx.execute(
        "INSERT INTO tool_revision_validations VALUES(?,?)",
        params![work.id, revision.id],
    )?;
    revisions::completed(
        &tx,
        &work.id,
        &json!({"revision":revision.id,"verified":expected}),
    )?;
    tx.commit()?;
    Ok(())
}

pub fn share(db: &Mutex<Connection>, work: &Work) -> Result<()> {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Share {
        invocation: String,
        recipient: String,
    }
    let req: Share = serde_json::from_value(work.input.clone())?;
    let mut db = db.lock().expect("database lock");
    let tx = db.transaction()?;
    let allowed:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM calls source JOIN calls operation ON operation.job=source.job
        JOIN jobs j ON j.id=source.job JOIN participants p ON p.receiver=j.receiver JOIN agent_roles r ON r.id=p.role AND r.source_set=j.source_set
        WHERE source.id=?1 AND operation.id=?2 AND p.id=?3 AND source.state='succeeded')",params![req.invocation,work.id,req.recipient],|r|r.get(0))?;
    if !allowed {
        return Err("handoff outside job or recipient scope".into());
    }
    tx.execute(
        "INSERT OR IGNORE INTO handoffs VALUES(?,?)",
        params![req.invocation, req.recipient],
    )?;
    revisions::completed(&tx, &work.id, &work.input)?;
    tx.commit()?;
    Ok(())
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Exposure {
    tool: String,
    receiver: String,
    purpose: String,
}
pub async fn expose(
    State(hub): State<Hub>,
    Path(role): Path<String>,
    Json(req): Json<Exposure>,
) -> std::result::Result<StatusCode, HttpError> {
    let mut db = hub.db.lock().expect("database lock");
    let tx = db.transaction().map_err(internal)?;
    register_role(&tx, role, req)?;
    tx.commit().map_err(internal)?;
    Ok(StatusCode::NO_CONTENT)
}

pub(crate) fn register_role(
    tx: &Connection,
    role: String,
    req: Exposure,
) -> std::result::Result<(), HttpError> {
    if !valid_name(&role) || req.purpose.trim().is_empty() {
        return Err((StatusCode::BAD_REQUEST, "invalid role ID or purpose".into()));
    }
    if crate::rollout::paused(tx).map_err(internal)? {
        return Err(crate::draining());
    }
    let source:Option<String>=tx.query_row("SELECT b.source_set FROM receiver_bindings b JOIN tool_bindings t ON t.receiver=b.receiver WHERE b.job_type='ascin.consumer.v1' AND b.receiver=? AND t.tool=?",params![req.receiver,req.tool],|r|r.get(0)).optional().map_err(internal)?;
    let source = source.ok_or((
        StatusCode::CONFLICT,
        "tool must be approved for the selected receiver".into(),
    ))?;
    let kind = format!("use.{role}");
    let existing:Option<(String,String,String)>=tx.query_row("SELECT r.purpose,c.tool,b.receiver FROM agent_roles r JOIN role_completion c ON c.role=r.id JOIN receiver_bindings b ON b.job_type=r.job_type WHERE r.id=?",[&role],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional().map_err(internal)?;
    if let Some(previous) = existing {
        if previous == (req.purpose, req.tool, req.receiver)
            && tx
                .query_row(
                    "SELECT job_type=? FROM agent_roles WHERE id=?",
                    params![kind, role],
                    |r| r.get::<_, bool>(0),
                )
                .map_err(internal)?
        {
            return Ok(());
        }
        return Err((StatusCode::CONFLICT, "role ID is already bound".into()));
    }
    tx.execute("INSERT INTO job_types VALUES(?)", [&kind])
        .map_err(internal)?;
    for tool in [&req.tool, "agent.provision.v1"] {
        tx.execute(
            "INSERT INTO job_actions VALUES(?,?,'coordination-source','read')",
            params![kind, tool],
        )
        .map_err(internal)?;
    }
    tx.execute(
        "INSERT INTO receiver_bindings VALUES(?,?,?)",
        params![req.receiver, kind, source],
    )
    .map_err(internal)?;
    tx.execute("INSERT INTO agent_roles VALUES(?,?,?,'Return the successful tool receipt.',?,?,'sol-6.1-medium.v1')",params![role,role,req.purpose,kind,source]).map_err(internal)?;
    tx.execute(
        "INSERT INTO agent_actions VALUES(?,?)",
        params![role, req.tool],
    )
    .map_err(internal)?;
    tx.execute(
        "INSERT INTO role_completion VALUES(?,?)",
        params![role, req.tool],
    )
    .map_err(internal)?;
    Ok(())
}
