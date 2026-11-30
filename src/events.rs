use crate::{
    internal,
    participants::{forbidden, Actor},
    store::{self, Admission},
    validate_id, HttpError, Hub,
};
use axum::{
    extract::{Path, Query, State},
    http::StatusCode,
    Extension, Json,
};
use rusqlite::{params, Connection, OptionalExtension};
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::time::Duration;

fn allowed(db: &Connection, actor: &Actor, job: &str, write: bool) -> Result<(), HttpError> {
    if !actor.job(db, job).map_err(internal)?
        || crate::jobs::lookup(db, job).map_err(internal)?.is_none()
    {
        return Err(forbidden());
    }
    if write && crate::rollout::paused(db).map_err(internal)? {
        return Err(crate::draining());
    }
    Ok(())
}
pub(crate) fn saved_actor(name: &str) -> store::Result<Actor> {
    if name == "operator" {
        return Ok(Actor::Operator);
    }
    Ok(Actor::Participant(
        name.strip_prefix("participant:")
            .ok_or("unregistered owner")?
            .into(),
    ))
}
fn conflict() -> HttpError {
    (
        StatusCode::CONFLICT,
        "ID already has different parameters".into(),
    )
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Message {
    topic: String,
    body: Value,
    sequence: Option<i64>,
    observed_ms: Option<i64>,
    cause: Option<String>,
}

pub async fn send(
    State(hub): State<Hub>,
    Extension(actor): Extension<Actor>,
    Path((job, id)): Path<(String, String)>,
    Json(m): Json<Message>,
) -> Result<Json<Value>, HttpError> {
    validate_id(&id)?;
    if m.topic.starts_with("result.") || m.topic.is_empty() || m.topic.len() > 128 {
        return Err((StatusCode::BAD_REQUEST, "invalid packet topic".into()));
    }
    let mut db = hub.db.lock().expect("database lock");
    let tx = db.transaction().map_err(internal)?;
    allowed(&tx, &actor, &job, true)?;
    if let Some(cause) = &m.cause {
        let same: bool = tx
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM calls WHERE id=? AND job=?)",
                params![cause, job],
                |r| r.get(0),
            )
            .map_err(internal)?;
        if !same {
            return Err(forbidden());
        }
    }
    let sender = actor.label();
    let changed=tx.execute("INSERT INTO packets(job,id,topic,sender,sequence,observed_ms,body,cause,late)
        VALUES(?1,?2,?3,?4,?5,?6,?7,?8,EXISTS(SELECT 1 FROM packets WHERE job=?1 AND topic=?3 AND sender=?4 AND sequence>?5))
        ON CONFLICT(job,id) DO UPDATE SET id=excluded.id WHERE topic=?3 AND sender=?4 AND sequence IS ?5 AND observed_ms IS ?6 AND body=?7 AND cause IS ?8",
        params![job,id,m.topic,sender,m.sequence,m.observed_ms,m.body.to_string(),m.cause]).map_err(internal)?;
    if changed == 0 {
        return Err(conflict());
    }
    let packet = packet(&tx, &job, &id).map_err(internal)?;
    tx.commit().map_err(internal)?;
    Ok(Json(packet))
}
const COLUMNS:&str="json_object('job',job,'id',id,'position',position,'topic',topic,'sender',sender,'sequence',sequence,'observed_ms',observed_ms,'body',json(body),'late',json(iif(late,'true','false')),'cause',cause)";
pub(crate) fn packet(db: &Connection, job: &str, id: &str) -> store::Result<Value> {
    let raw: String = db.query_row(
        &format!("SELECT {COLUMNS} FROM packets WHERE job=? AND id=?"),
        params![job, id],
        |r| r.get(0),
    )?;
    Ok(serde_json::from_str(&raw)?)
}
#[derive(Deserialize)]
pub struct Filter {
    sender: Option<String>,
    after: Option<i64>,
}
pub async fn latest(
    State(hub): State<Hub>,
    Extension(actor): Extension<Actor>,
    Path((job, topic)): Path<(String, String)>,
    Query(f): Query<Filter>,
) -> Result<Json<Value>, HttpError> {
    let db = hub.db.lock().expect("database lock");
    allowed(&db, &actor, &job, false)?;
    let raw:Option<String>=db.query_row(&format!("SELECT {COLUMNS} FROM packets WHERE job=?1 AND topic=?2 AND sender=coalesce(?3,(SELECT sender FROM packets WHERE job=?1 AND topic=?2 ORDER BY position DESC LIMIT 1))
        ORDER BY CASE WHEN (SELECT sequence FROM packets p WHERE p.job=packets.job AND p.topic=packets.topic AND p.sender=packets.sender ORDER BY position DESC LIMIT 1) IS NULL THEN position ELSE sequence END DESC,position DESC LIMIT 1"),
        params![job,topic,f.sender],|r|r.get(0)).optional().map_err(internal)?;
    let Some(raw) = raw else {
        return Ok(Json(Value::Null));
    };
    let mut v: Value = serde_json::from_str(&raw).map_err(internal)?;
    v["order"] = json!(if v["sequence"].is_null() {
        "last_received"
    } else {
        "source_sequence"
    });
    Ok(Json(v))
}
pub async fn history(
    State(hub): State<Hub>,
    Extension(actor): Extension<Actor>,
    Path(job): Path<String>,
    Query(f): Query<Filter>,
) -> Result<Json<Vec<Value>>, HttpError> {
    let db = hub.db.lock().expect("database lock");
    allowed(&db, &actor, &job, false)?;
    let mut stmt=db.prepare(&format!("SELECT {COLUMNS} FROM packets WHERE job=?1 AND position>?2 AND (?3 IS NULL OR sender=?3) ORDER BY position LIMIT 100")).map_err(internal)?;
    let rows = stmt
        .query_map(params![job, f.after.unwrap_or(0), f.sender], |r| {
            r.get::<_, String>(0)
        })
        .map_err(internal)?;
    let mut out = Vec::new();
    for raw in rows {
        out.push(serde_json::from_str(&raw.map_err(internal)?).map_err(internal)?)
    }
    Ok(Json(out))
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Subscription {
    topic: String,
    sender: Option<String>,
    tool: String,
    template: Value,
    predicate: Option<Predicate>,
}
#[derive(Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct Predicate {
    pointer: String,
    equals: Value,
}
pub async fn subscribe(
    State(hub): State<Hub>,
    Extension(actor): Extension<Actor>,
    Path((job, id)): Path<(String, String)>,
    Json(s): Json<Subscription>,
) -> Result<StatusCode, HttpError> {
    validate_id(&id)?;
    let db = hub.db.lock().expect("database lock");
    allowed(&db, &actor, &job, true)?;
    if s.topic.is_empty()
        || s.topic.len() > 128
        || !actor
            .action(&db, &job, &s.tool, &s.template)
            .map_err(internal)?
        || !exposed(&db, &job, &s.tool).map_err(internal)?
    {
        return Err(forbidden());
    }
    let predicate = s
        .predicate
        .map(|x| serde_json::to_string(&x))
        .transpose()
        .map_err(internal)?;
    let n=db.execute("INSERT INTO subscriptions(id,job,owner,topic,sender,tool,template,predicate) VALUES(?1,?2,?3,?4,?5,?6,?7,?8)
        ON CONFLICT(id) DO UPDATE SET id=excluded.id WHERE job=?2 AND owner=?3 AND topic=?4 AND sender IS ?5 AND tool=?6 AND template=?7 AND predicate IS ?8",
        params![id,job,actor.label(),s.topic,s.sender,s.tool,s.template.to_string(),predicate]).map_err(internal)?;
    if n == 0 {
        return Err(conflict());
    }
    Ok(StatusCode::NO_CONTENT)
}
pub(crate) fn exposed(db: &Connection, job: &str, tool: &str) -> rusqlite::Result<bool> {
    db.query_row(
        "SELECT EXISTS(SELECT 1 FROM job_tool_sources WHERE job=? AND tool=?)",
        params![job, tool],
        |r| r.get(0),
    )
}
pub async fn unsubscribe(
    State(hub): State<Hub>,
    Extension(actor): Extension<Actor>,
    Path((job, id)): Path<(String, String)>,
) -> Result<StatusCode, HttpError> {
    let db = hub.db.lock().expect("database lock");
    allowed(&db, &actor, &job, true)?;
    if db
        .execute(
            "UPDATE subscriptions SET active=0 WHERE id=? AND job=? AND (owner=? OR ?)",
            params![id, job, actor.label(), matches!(actor, Actor::Operator)],
        )
        .map_err(internal)?
        == 0
    {
        return Err(forbidden());
    }
    Ok(StatusCode::NO_CONTENT)
}
pub(crate) fn map_input(template: Value, packet: &Value) -> store::Result<Value> {
    Ok(match template {
        Value::Object(mut m) if m.len() == 1 && m.contains_key("$packet") => {
            let pointer = m.remove("$packet").unwrap();
            packet
                .pointer(pointer.as_str().ok_or("invalid packet pointer")?)
                .ok_or("missing mapped field")?
                .clone()
        }
        Value::Object(m) => Value::Object(
            m.into_iter()
                .map(|(k, v)| Ok((k, map_input(v, packet)?)))
                .collect::<store::Result<_>>()?,
        ),
        Value::Array(a) => Value::Array(
            a.into_iter()
                .map(|v| map_input(v, packet))
                .collect::<store::Result<_>>()?,
        ),
        v => v,
    })
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Schedule {
    tool: String,
    input: Value,
    period_ms: u32,
    #[serde(default)]
    follow_binding: bool,
}
pub async fn schedule(
    State(hub): State<Hub>,
    Extension(actor): Extension<Actor>,
    Path((job, id)): Path<(String, String)>,
    Json(s): Json<Schedule>,
) -> Result<StatusCode, HttpError> {
    validate_id(&id)?;
    let db = hub.db.lock().expect("database lock");
    allowed(&db, &actor, &job, true)?;
    if s.period_ms < 100
        || !actor
            .action(&db, &job, &s.tool, &s.input)
            .map_err(internal)?
        || !exposed(&db, &job, &s.tool).map_err(internal)?
    {
        return Err(forbidden());
    }
    if s.follow_binding
        && (s.tool != "source.query.v1" || !crate::source_sets::valid_poll(&s.input))
    {
        return Err((
            StatusCode::BAD_REQUEST,
            "following a binding requires a named source query".into(),
        ));
    }
    let n=db.execute("INSERT INTO schedules(id,job,owner,tool,input,period_ms,next_ms,follow_binding)
        SELECT ?1,?2,?3,?4,?5,?6,CAST(unixepoch('subsec')*1000 AS INTEGER),?7
        WHERE NOT ?7 OR EXISTS(SELECT 1 FROM jobs j JOIN shared_sources b USING(receiver,job_type)
           JOIN job_shared_sources p ON p.job=j.id AND p.source_set=b.selected WHERE j.id=?2 AND b.source_set=json_extract(?5,'$.source_set'))
           OR EXISTS(SELECT 1 FROM schedules WHERE id=?1)
        ON CONFLICT(id) DO UPDATE SET id=excluded.id WHERE job=?2 AND owner=?3 AND tool=?4 AND input=?5 AND period_ms=?6 AND follow_binding=?7",
        params![id,job,actor.label(),s.tool,s.input.to_string(),s.period_ms,s.follow_binding]).map_err(internal)?;
    if n == 0 {
        return Err(conflict());
    }
    Ok(StatusCode::NO_CONTENT)
}

pub(crate) fn enqueue(
    db: &mut rusqlite::Transaction,
    id: &str,
    owner: &str,
    job: &str,
    tool: &str,
    input: Value,
) -> store::Result<bool> {
    let save = db.savepoint()?;
    let accepted = matches!(
        store::admit_as(&save, &saved_actor(owner)?, id, tool, Some(job), &input)?,
        Admission::Accepted(_)
    );
    if accepted {
        save.commit()?;
    }
    Ok(accepted)
}
fn tick(db: &mut Connection) -> store::Result<bool> {
    let mut tx = db.transaction()?;
    if crate::rollout::paused(&tx)? {
        return Ok(false);
    }
    crate::lifetime::expire(&tx)?;
    if crate::waits::tick(&mut tx)? || crate::chains::tick(&mut tx)? {
        tx.commit()?;
        return Ok(true);
    }
    let pending=tx.query_row("SELECT s.id,s.owner,s.tool,s.template,s.predicate,p.job,p.id,p.position FROM deliveries d JOIN subscriptions s ON s.id=d.subscription JOIN packets p ON p.position=d.packet WHERE d.outcome IS NULL ORDER BY d.packet LIMIT 1",[],|r|Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?,r.get::<_,String>(2)?,r.get::<_,String>(3)?,r.get::<_,Option<String>>(4)?,r.get::<_,String>(5)?,r.get::<_,String>(6)?,r.get::<_,i64>(7)?))).optional()?;
    if let Some((sub, owner, tool, template, predicate, job, id, pos)) = pending {
        let data = packet(&tx, &job, &id)?;
        let predicate = predicate
            .map(|p| serde_json::from_str::<Predicate>(&p))
            .transpose()?;
        let mut invocation = None;
        let mut outcome = "filtered";
        if predicate.is_none_or(|p| data.pointer(&p.pointer) == Some(&p.equals)) {
            outcome = "declined";
            let call = format!("cb-{:x}", Sha256::digest(serde_json::to_vec(&(&sub, pos))?));
            let call = &call[..59];
            if let Ok(input) = map_input(serde_json::from_str(&template)?, &data) {
                if enqueue(&mut tx, call, &owner, &job, &tool, input)? {
                    outcome = "accepted";
                    invocation = Some(call.to_owned())
                }
            }
        }
        tx.execute(
            "UPDATE deliveries SET invocation=?,outcome=? WHERE subscription=? AND packet=?",
            params![invocation, outcome, sub, pos],
        )?;
        tx.commit()?;
        return Ok(true);
    }
    let due=tx.query_row("SELECT id,job,owner,tool,input,next_ms,follow_binding FROM schedules WHERE active=1 AND next_ms<=unixepoch('subsec')*1000 ORDER BY next_ms LIMIT 1",[],|r|Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?,r.get::<_,String>(2)?,r.get::<_,String>(3)?,r.get::<_,String>(4)?,r.get::<_,i64>(5)?,r.get::<_,bool>(6)?))).optional()?;
    if let Some((id, job, owner, tool, input, at, follow)) = due {
        let call = format!("poll-{:x}", Sha256::digest(serde_json::to_vec(&(&id, at))?));
        let input = serde_json::from_str(&input)?;
        let call = &call[..61];
        let yes = if follow {
            crate::source_sets::poll(&mut tx, &id, call, &owner, &job, input)?
        } else {
            enqueue(&mut tx, call, &owner, &job, &tool, input)?
        };
        tx.execute("UPDATE schedules SET next_ms=CAST(unixepoch('subsec')*1000 AS INTEGER)+period_ms,active=? WHERE id=?",params![yes,id])?;
        tx.commit()?;
        return Ok(true);
    }
    tx.commit()?;
    Ok(false)
}
pub fn run(hub: Hub) -> store::Result<()> {
    let mut cleanup = std::time::Instant::now();
    loop {
        if cleanup.elapsed() >= Duration::from_secs(5) {
            let db = hub.db.lock().expect("database lock");
            if !crate::rollout::paused(&db)? {
                crate::transfers::collect(&db, &hub.state)?;
            }
            cleanup = std::time::Instant::now();
        }
        if tick(&mut hub.db.lock().expect("database lock"))? {
            let _ = hub.wake.try_send(());
            let _ = hub.revision_wake.try_send(());
            let _ = hub.provision_wake.try_send(());
        } else {
            std::thread::sleep(Duration::from_millis(100))
        }
    }
}
