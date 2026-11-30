//! One durable owner for the next step after a dependency completes.
use crate::{
    events, internal,
    participants::{forbidden, Actor},
    store, validate_id, HttpError, Hub,
};
use axum::{
    extract::{Path, State},
    http::StatusCode,
    Extension, Json,
};
use rusqlite::{params, Connection, OptionalExtension, Transaction};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Policy {
    pub session_sha256: String,
    pub lease_ms: u32,
    pub fallback: Option<Handler>,
}
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Handler {
    pub tool: String,
    pub input: Value,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Attach {
    invocation: String,
    policy: Policy,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Session {
    key: String,
    #[serde(rename = "withCall")]
    with_call: Option<String>,
}

impl Policy {
    fn valid(&self) -> bool {
        (100..=300000).contains(&self.lease_ms)
            && self.session_sha256.len() == 64
            && self
                .session_sha256
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    }
}
fn conflict(reason: &str) -> HttpError {
    (StatusCode::CONFLICT, reason.into())
}
fn time(db: &Connection) -> rusqlite::Result<i64> {
    db.query_row(
        "SELECT CAST(unixepoch('subsec')*1000 AS INTEGER)",
        [],
        |r| r.get(0),
    )
}
pub fn attach(
    db: &Connection,
    actor: &Actor,
    job: &str,
    id: &str,
    dependency: &str,
    p: &Policy,
) -> Result<(), HttpError> {
    validate_id(id)?;
    if !actor.job(db, job).map_err(internal)? || !actor.receipt(db, dependency).map_err(internal)? {
        return Err(forbidden());
    }
    if !p.valid() {
        return Err((
            StatusCode::BAD_REQUEST,
            "expected a session key digest and a 100–300000 ms lease".into(),
        ));
    }
    let raw = serde_json::to_string(p).map_err(internal)?;
    if let Some(same)=db.query_row("SELECT job=?2 AND owner=?3 AND dependency=?4 AND policy=?5 FROM invocation_waits WHERE id=?1",params![id,job,actor.label(),dependency,raw],|r|r.get::<_,bool>(0)).optional().map_err(internal)?{
        return if same{Ok(())}else{Err(conflict("wait ID already bound"))};
    }
    crate::bridges::writable(db)?;
    let valid=db.query_row("SELECT EXISTS(SELECT 1 FROM jobs WHERE id=?1 AND NOT EXISTS(SELECT 1 FROM cancelled_jobs WHERE job=?1)) AND EXISTS(SELECT 1 FROM calls WHERE id=?2)",params![job,dependency],|r|r.get::<_,bool>(0)).map_err(internal)?;
    if !valid {
        return Err(forbidden());
    }
    if let Some(h) = &p.fallback {
        if !events::exposed(db, job, &h.tool).map_err(internal)? {
            return Err(forbidden());
        }
    }
    db.execute("INSERT INTO invocation_waits(id,owner,job,dependency,policy,lease_until_ms) VALUES(?,?,?,?,?,?)",
        params![id,actor.label(),job,dependency,raw,time(db).map_err(internal)?+i64::from(p.lease_ms)]).map_err(internal)?;
    Ok(())
}
pub async fn join(
    State(h): State<Hub>,
    Extension(actor): Extension<Actor>,
    Path((job, id)): Path<(String, String)>,
    Json(a): Json<Attach>,
) -> Result<StatusCode, HttpError> {
    let mut db = h.db.lock().expect("database lock");
    let tx = db.transaction().map_err(internal)?;
    attach(&tx, &actor, &job, &id, &a.invocation, &a.policy)?;
    tx.commit().map_err(internal)?;
    Ok(StatusCode::NO_CONTENT)
}
fn view(db: &Connection, actor: &Actor, job: &str, id: &str) -> Result<Value, HttpError> {
    if !actor.job(db, job).map_err(internal)? {
        return Err(forbidden());
    }
    let row=db.query_row("SELECT dependency,state,lease_until_ms,continuation FROM invocation_waits WHERE id=? AND job=? AND owner=?",params![id,job,actor.label()],
        |r|Ok(json!({"id":id,"job":job,"invocation":r.get::<_,String>(0)?,"state":r.get::<_,String>(1)?,"lease_until_ms":r.get::<_,i64>(2)?,"continuation":r.get::<_,Option<String>>(3)?}))).optional().map_err(internal)?.ok_or_else(forbidden)?;
    Ok(row)
}
pub async fn get(
    State(h): State<Hub>,
    Extension(a): Extension<Actor>,
    Path((j, id)): Path<(String, String)>,
) -> Result<Json<Value>, HttpError> {
    view(&h.db.lock().expect("database lock"), &a, &j, &id).map(Json)
}
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ChildWait {
    pub tool: String,
    pub policy: Policy,
    #[serde(default)]
    pub yield_slot: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub restore_session: bool,
}

pub fn configure(
    db: &Connection,
    id: &str,
    option: Option<&ChildWait>,
    prior: bool,
) -> Result<(), HttpError> {
    let raw = option
        .map(serde_json::to_string)
        .transpose()
        .map_err(internal)?;
    if prior {
        let saved = db
            .query_row(
                "SELECT spec FROM assignment_wait_options WHERE assignment=?",
                [id],
                |r| r.get::<_, String>(0),
            )
            .optional()
            .map_err(internal)?;
        if saved != raw {
            return Err(conflict("assignment wait options differ"));
        }
    } else if let Some(opt) = option {
        if (opt.yield_slot && (opt.restore_session || opt.policy.fallback.is_none()))
            || !opt.policy.valid()
        {
            return Err((StatusCode::BAD_REQUEST, "invalid child wait policy".into()));
        }
        let n=db.execute("INSERT INTO assignment_wait_options SELECT a.invocation,?2 FROM assignments a,json_each(a.settings,'$.tools') t WHERE a.invocation=?1 AND json_extract(t.value,'$.id')=?3",params![id,raw,opt.tool]).map_err(internal)?;
        if n != 1 {
            return Err(conflict(
                "child tool must belong to the provisioned assignment",
            ));
        }
    }
    Ok(())
}
pub async fn act(
    State(h): State<Hub>,
    Extension(actor): Extension<Actor>,
    Path((job, id, action)): Path<(String, String, String)>,
    Json(session): Json<Session>,
) -> Result<Json<Value>, HttpError> {
    let mut db = h.db.lock().expect("database lock");
    let tx = db.transaction().map_err(internal)?;
    crate::bridges::writable(&tx)?;
    if session.with_call.is_some() && action != "cancel" {
        return Err((
            StatusCode::BAD_REQUEST,
            "withCall requires cancellation".into(),
        ));
    }
    let mut row = advance(&tx, &actor, &job, &id, &action, Some(&session.key))?;
    if let Some(call) = session.with_call {
        let authorized = row["invocation"] == call
            && tx
                .query_row("SELECT job FROM calls WHERE id=?", [&call], |r| {
                    r.get::<_, String>(0)
                })
                .optional()
                .map_err(internal)?
                .map(|j| actor.job(&tx, &j))
                .transpose()
                .map_err(internal)?
                .unwrap_or(false);
        row["call_cancellation"] = if authorized {
            crate::lifetime::cancel(&tx, &call, false).map_err(internal)?;
            let receipt = store::receipt(&tx, &call)
                .map_err(internal)?
                .ok_or_else(forbidden)?;
            json!({"invocation":call,"requested":true,"state":receipt.state})
        } else {
            json!({"invocation":call,"requested":false})
        };
    }
    tx.commit().map_err(internal)?;
    Ok(Json(row))
}

// The private adapter pipe authenticates managed sessions. HTTP callers also prove possession of the session key.
pub(crate) fn advance(
    tx: &Connection,
    actor: &Actor,
    job: &str,
    id: &str,
    action: &str,
    key: Option<&str>,
) -> Result<Value, HttpError> {
    let mut row = view(tx, actor, job, id)?;
    let raw: String = tx
        .query_row(
            "SELECT policy FROM invocation_waits WHERE id=?",
            [&id],
            |r| r.get(0),
        )
        .map_err(internal)?;
    let policy: Policy = serde_json::from_str(&raw).map_err(internal)?;
    if key.is_some_and(|key| {
        key.len() < 32
            || key.len() > 256
            || format!("{:x}", Sha256::digest(key.as_bytes())) != policy.session_sha256
    }) {
        return Err(forbidden());
    }
    let dep = row["invocation"].as_str().unwrap();
    if action != "cancel" && !actor.receipt(tx, dep).map_err(internal)? {
        return Err(forbidden());
    }
    let now = time(&tx).map_err(internal)?;
    let active = row["state"] == "held" && row["lease_until_ms"].as_i64().unwrap() > now;
    let state = match action {
        "resume" if active || row["state"] == "resumed" => {
            if tx
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM terminal_calls WHERE id=?)",
                    [dep],
                    |r| r.get(0),
                )
                .map_err(internal)?
            {
                let receipt = store::receipt(tx, dep)
                    .map_err(internal)?
                    .ok_or_else(forbidden)?;
                row["receipt"] = json!(receipt);
                "resumed"
            } else {
                "held"
            }
        }
        "yield" if active && policy.fallback.is_some() => "released",
        "close" if active => "released",
        "cancel"
            if matches!(
                row["state"].as_str(),
                Some("held" | "released" | "cancelled")
            ) =>
        {
            "cancelled"
        }
        "close" | "yield" if row["state"] == "released" => "released",
        _ => {
            return Err(conflict(
                "session no longer owns this wait or action is unavailable",
            ))
        }
    };
    let lease = if state == "held" {
        now + i64::from(policy.lease_ms)
    } else {
        row["lease_until_ms"].as_i64().unwrap()
    };
    tx.execute(
        "UPDATE invocation_waits SET state=?,lease_until_ms=? WHERE id=?",
        params![state, lease, id],
    )
    .map_err(internal)?;
    row["state"] = json!(state);
    row["lease_until_ms"] = json!(lease);
    Ok(row)
}
pub fn tick(tx: &mut Transaction) -> store::Result<bool> {
    let now = time(tx)?;
    let row=tx.query_row("SELECT w.id,w.owner,w.job,w.dependency,w.policy FROM invocation_waits w JOIN calls c ON c.id=w.dependency
        WHERE (w.state='released' OR (w.state='held' AND w.lease_until_ms<=?)) AND
        (json_extract(w.policy,'$.fallback') IS NULL OR EXISTS(SELECT 1 FROM terminal_calls done WHERE done.id=c.id)) ORDER BY w.rowid LIMIT 1",[now],
        |r|Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?,r.get::<_,String>(2)?,r.get::<_,String>(3)?,r.get::<_,String>(4)?))).optional()?;
    let Some((id, owner, job, dependency, raw)) = row else {
        return Ok(false);
    };
    let p: Policy = serde_json::from_str(&raw)?;
    let mut continuation = None;
    let state = if let Some(handler) = p.fallback {
        let actor = events::saved_actor(&owner)?;
        let call = format!(
            "wait-{}",
            &format!("{:x}", Sha256::digest(id.as_bytes()))[..48]
        );
        let reference = json!({"invocation":dependency,"job":job,"wait":id});
        let mapped = events::map_input(handler.input, &reference);
        if actor.receipt(tx, &dependency)?
            && match mapped {
                Ok(input) => events::enqueue(tx, &call, &owner, &job, &handler.tool, input)?,
                Err(_) => false,
            }
        {
            continuation = Some(call);
            "handed-off"
        } else {
            "declined"
        }
    } else {
        "manual"
    };
    tx.execute(
        "UPDATE invocation_waits SET state=?,continuation=? WHERE id=?",
        params![state, continuation, id],
    )?;
    Ok(true)
}
