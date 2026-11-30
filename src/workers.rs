use crate::{artifacts, internal, revisions, validate_id, HttpError, Hub};
use axum::{
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
    Json,
};
use rusqlite::{params, Connection, OptionalExtension};
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Worker {
    receiver: String,
    tool: String,
    token_sha256: String,
    slots: u16,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Presence {
    revisions: Vec<String>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Outcome {
    result: Option<Value>,
    error: Option<String>,
}
fn conflict() -> HttpError {
    (
        StatusCode::CONFLICT,
        "worker scope, lease or claim differs".into(),
    )
}
fn auth(db: &Connection, id: &str, headers: &HeaderMap) -> Result<(), HttpError> {
    let token = headers
        .get("authorization")
        .and_then(|s| s.to_str().ok())
        .and_then(|s| s.strip_prefix("Bearer "))
        .ok_or((
            StatusCode::UNAUTHORIZED,
            "worker credential required".into(),
        ))?;
    let digest = format!("{:x}", Sha256::digest(token.as_bytes()));
    if !db
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM workers WHERE id=? AND token_sha256=?)",
            params![id, digest],
            |r| r.get::<_, bool>(0),
        )
        .map_err(internal)?
    {
        return Err(crate::participants::forbidden());
    }
    Ok(())
}
fn writable(db: &Connection) -> Result<(), HttpError> {
    if crate::rollout::paused(db).map_err(internal)? {
        Err(crate::draining())
    } else {
        Ok(())
    }
}
pub async fn enroll(
    State(hub): State<Hub>,
    Path(id): Path<String>,
    Json(w): Json<Worker>,
) -> Result<StatusCode, HttpError> {
    let mut db = hub.db.lock().expect("database lock");
    let tx = db.transaction().map_err(internal)?;
    register_in(&tx, id, w)?;
    tx.commit().map_err(internal)?;
    Ok(StatusCode::NO_CONTENT)
}
pub(crate) fn register_in(
    tx: &rusqlite::Connection,
    id: String,
    w: Worker,
) -> Result<(), HttpError> {
    validate_id(&id)?;
    if w.slots == 0
        || w.slots > 128
        || w.token_sha256.len() != 64
        || !w
            .token_sha256
            .bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
    {
        return Err((
            StatusCode::BAD_REQUEST,
            "invalid slots or credential".into(),
        ));
    }
    writable(tx)?;
    let tool = revisions::recipe(tx, &w.tool).map_err(|_| conflict())?;
    if tool.output_schema.is_none()
        || !tx
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM tool_bindings WHERE receiver=? AND tool=?)",
                params![w.receiver, w.tool],
                |r| r.get::<_, bool>(0),
            )
            .map_err(internal)?
    {
        return Err(conflict());
    }
    tx.execute(
        "INSERT OR IGNORE INTO worker_pools VALUES(?,?)",
        params![w.receiver, w.tool],
    )
    .map_err(internal)?;
    let n=tx.execute("INSERT INTO workers(id,receiver,tool,token_sha256,slots) SELECT ?1,?2,?3,?4,?5 WHERE NOT EXISTS(SELECT 1 FROM workers WHERE token_sha256=?4 AND id<>?1)
        ON CONFLICT(id) DO UPDATE SET token_sha256=excluded.token_sha256,slots=excluded.slots,enabled=1 WHERE receiver=?2 AND tool=?3",params![id,w.receiver,w.tool,w.token_sha256,w.slots]).map_err(internal)?;
    if n == 0 {
        return Err(conflict());
    }
    Ok(())
}
pub async fn withdraw(
    State(hub): State<Hub>,
    Path(id): Path<String>,
) -> Result<StatusCode, HttpError> {
    let db = hub.db.lock().expect("database lock");
    writable(&db)?;
    db.execute(
        "UPDATE workers SET enabled=0,available_until=0 WHERE id=?",
        [id],
    )
    .map_err(internal)?;
    Ok(StatusCode::NO_CONTENT)
}
pub async fn presence(
    State(hub): State<Hub>,
    Path(id): Path<String>,
    headers: HeaderMap,
    Json(p): Json<Presence>,
) -> Result<StatusCode, HttpError> {
    if p.revisions.len() > 128 {
        return Err(conflict());
    }
    let mut db = hub.db.lock().expect("database lock");
    let tx = db.transaction().map_err(internal)?;
    auth(&tx, &id, &headers)?;
    writable(&tx)?;
    if tx
        .execute(
            "UPDATE workers SET available_until=unixepoch()+30 WHERE id=? AND enabled",
            [&id],
        )
        .map_err(internal)?
        == 0
    {
        return Err(conflict());
    }
    tx.execute("DELETE FROM worker_ready WHERE worker=?", [&id])
        .map_err(internal)?;
    for rev in p.revisions {
        let n=tx.execute("INSERT INTO worker_ready SELECT w.id,r.id FROM workers w JOIN tool_revisions r ON r.tool=w.tool
        WHERE w.id=? AND r.id=? AND EXISTS(SELECT 1 FROM tool_bindings b WHERE b.receiver=w.receiver AND b.revision=r.id
        UNION ALL SELECT 1 FROM pool_calls pc JOIN calls c ON c.id=pc.invocation WHERE pc.receiver=w.receiver AND c.tool_revision=r.id AND c.state IN('remote-queued','remote-running'))",params![id,rev]).map_err(internal)?;
        if n != 1 {
            return Err(conflict());
        }
    }
    tx.commit().map_err(internal)?;
    Ok(StatusCode::NO_CONTENT)
}
pub fn pin(db: &Connection, id: &str, job: &str, tool: &str) -> rusqlite::Result<()> {
    if db.execute("INSERT INTO pool_calls SELECT ?1,p.receiver FROM worker_pools p JOIN call_context j ON j.receiver=p.receiver WHERE j.job=?2 AND j.id=?1 AND p.tool=?3",params![id,job,tool])?==1{
        db.execute("UPDATE calls SET state='remote-queued' WHERE id=?",[id])?;
    }
    Ok(())
}
fn recover(db: &Connection) -> rusqlite::Result<()> {
    db.execute("UPDATE calls SET state=CASE WHEN EXISTS(SELECT 1 FROM call_lifetimes t WHERE t.invocation=calls.id AND t.cancel_requested) THEN 'cancelled' ELSE 'remote-queued' END
        WHERE state='remote-running' AND id IN(SELECT invocation FROM worker_claims WHERE ended=0 AND lease_until<=unixepoch())",[])?;
    db.execute(
        "UPDATE worker_claims SET ended=1 WHERE ended=0 AND lease_until<=unixepoch()",
        [],
    )?;
    Ok(())
}
pub async fn claim(
    State(hub): State<Hub>,
    Path((id, request)): Path<(String, String)>,
    headers: HeaderMap,
) -> Result<Json<Value>, HttpError> {
    validate_id(&request)?;
    let mut db = hub.db.lock().expect("database lock");
    let tx = db.transaction().map_err(internal)?;
    auth(&tx, &id, &headers)?;
    writable(&tx)?;
    recover(&tx).map_err(internal)?;
    crate::lifetime::expire(&tx).map_err(internal)?;
    let prior = tx
        .query_row(
            "SELECT invocation,ended FROM worker_claims WHERE worker=? AND request=?",
            params![id, request],
            |r| Ok((r.get::<_, String>(0)?, r.get::<_, bool>(1)?)),
        )
        .optional()
        .map_err(internal)?;
    let call = if let Some((call, ended)) = prior {
        if ended {
            return Err(conflict());
        }
        call
    } else {
        let eligible:Option<String>=tx.query_row("SELECT c.id FROM workers w JOIN worker_ready r ON r.worker=w.id JOIN calls c ON c.tool_revision=r.revision AND c.state='remote-queued'
            JOIN pool_calls pc ON pc.invocation=c.id AND pc.receiver=w.receiver WHERE w.id=? AND w.enabled AND w.available_until>unixepoch()
            AND (SELECT count(*) FROM worker_claims WHERE worker=w.id AND ended=0)<w.slots ORDER BY c.rowid LIMIT 1",[&id],|r|r.get(0)).optional().map_err(internal)?;
        let Some(call) = eligible else {
            tx.commit().map_err(internal)?;
            return Ok(Json(Value::Null));
        };
        tx.execute("INSERT INTO worker_claims(worker,request,invocation,lease_until) VALUES(?,?,?,unixepoch()+30)",params![id,request,call]).map_err(internal)?;
        tx.execute(
            "UPDATE calls SET state='remote-running' WHERE id=?",
            [&call],
        )
        .map_err(internal)?;
        call
    };
    tx.execute(
        "UPDATE worker_claims SET lease_until=unixepoch()+30 WHERE worker=? AND request=?",
        params![id, request],
    )
    .map_err(internal)?;
    let (tool, rev, raw): (String, String, String) = tx
        .query_row(
            "SELECT tool,tool_revision,input FROM calls WHERE id=?",
            [&call],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .map_err(internal)?;
    let recipe = revisions::recipe(&tx, &tool).map_err(internal)?;
    let input: Value = serde_json::from_str(&raw).map_err(internal)?;
    let mut files = serde_json::Map::new();
    if let Some(field) = &recipe.artifact_field {
        files.insert(
            field.clone(),
            json!(artifacts::read(&tx, &hub.state, &call, &input[field]).map_err(|_| conflict())?),
        );
    }
    let payload = json!({"invocation":call,"revision":rev,"request":{"input":input,"artifacts":files,"sources":crate::chains::sources(&tx,&call).map_err(internal)?},"lease_seconds":30});
    tx.execute(
        "UPDATE worker_claims SET bytes=bytes+? WHERE worker=? AND request=?",
        params![payload.to_string().len(), id, request],
    )
    .map_err(internal)?;
    tx.commit().map_err(internal)?;
    Ok(Json(payload))
}
pub async fn code(
    State(hub): State<Hub>,
    Path((id, rev)): Path<(String, String)>,
    headers: HeaderMap,
) -> Result<Json<Value>, HttpError> {
    let (revision, tool) = {
        let db = hub.db.lock().expect("database lock");
        auth(&db, &id, &headers)?;
        if !db
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM worker_ready WHERE worker=? AND revision=?)",
                params![id, rev],
                |r| r.get::<_, bool>(0),
            )
            .map_err(internal)?
        {
            return Err(conflict());
        }
        let revision = revisions::implementation(&db, &rev)
            .map_err(internal)?
            .ok_or_else(conflict)?;
        let tool = revisions::recipe(&db, &revision.tool).map_err(internal)?;
        (revision, tool)
    };
    let blob = format!("{}:{}", revision.commit, tool.args[1]);
    let code =
        crate::git::text(&revision.repository, &["cat-file", "blob", &blob]).map_err(internal)?;
    Ok(Json(
        json!({"revision":rev,"commit":revision.commit,"sha256":format!("{:x}",Sha256::digest(code.as_bytes())),"code":code}),
    ))
}
pub async fn report(
    State(hub): State<Hub>,
    Path((id, request)): Path<(String, String)>,
    headers: HeaderMap,
    Json(out): Json<Outcome>,
) -> Result<StatusCode, HttpError> {
    let mut db = hub.db.lock().expect("database lock");
    let tx = db.transaction().map_err(internal)?;
    auth(&tx, &id, &headers)?;
    let data = json!({"result":out.result,"error":out.error});
    let (call,previous,live,tool):(String,Option<String>,bool,String)=tx.query_row("SELECT c.id,q.result,q.ended=0 AND q.lease_until>unixepoch(),c.tool FROM worker_claims q JOIN calls c ON c.id=q.invocation WHERE worker=? AND request=?",params![id,request],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).optional().map_err(internal)?.ok_or_else(conflict)?;
    if previous.as_deref() == Some(&data.to_string()) {
        return Ok(StatusCode::NO_CONTENT);
    }
    writable(&tx)?;
    if !live {
        return Err(conflict());
    }
    let state = if let Some(e) = &out.error {
        if e.len() > 4096 {
            return Err(conflict());
        }
        "failed"
    } else {
        revisions::recipe(&tx, &tool)
            .map_err(internal)?
            .output_schema
            .ok_or_else(conflict)?
            .validate(out.result.as_ref().unwrap_or(&Value::Null))
            .map_err(|_| conflict())?;
        "succeeded"
    };
    tx.execute(
        "UPDATE calls SET state=?,result=?,detail=? WHERE id=? AND state='remote-running'",
        params![state, out.result.map(|v| v.to_string()), out.error, call],
    )
    .map_err(internal)?;
    tx.execute(
        "UPDATE worker_claims SET ended=1,result=? WHERE worker=? AND request=?",
        params![data.to_string(), id, request],
    )
    .map_err(internal)?;
    tx.commit().map_err(internal)?;
    Ok(StatusCode::NO_CONTENT)
}
