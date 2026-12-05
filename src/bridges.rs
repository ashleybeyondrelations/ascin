use crate::{events, internal, participants::forbidden, validate_id, HttpError, Hub};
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
pub struct Link {
    peer: String,
    job: String,
    topic: String,
    pointer: String,
    token_sha256: String,
    #[serde(default)]
    transitions: bool,
    #[serde(default)]
    may_forward: bool,
    #[serde(default)]
    may_delegate: bool,
    ttl: u32,
}
pub(crate) fn writable(db: &Connection) -> Result<(), HttpError> {
    if crate::rollout::paused(db).map_err(internal)? {
        Err(crate::draining())
    } else {
        Ok(())
    }
}
fn conflict() -> HttpError {
    (
        StatusCode::CONFLICT,
        "bridge identity, offer or policy differs".into(),
    )
}
pub(crate) fn auth(db: &Connection, id: &str, h: &HeaderMap) -> Result<(), HttpError> {
    let token = h
        .get("authorization")
        .and_then(|s| s.to_str().ok())
        .and_then(|s| s.strip_prefix("Bearer "))
        .ok_or_else(forbidden)?;
    let ok: bool = db
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM bridges WHERE id=? AND token_sha256=?)",
            params![id, format!("{:x}", Sha256::digest(token.as_bytes()))],
            |r| r.get(0),
        )
        .map_err(internal)?;
    if !ok {
        return Err(forbidden());
    }
    Ok(())
}
pub(crate) fn identity(db: &Connection) -> rusqlite::Result<String> {
    db.query_row("SELECT id FROM hub_identity", [], |r| r.get(0))
}
pub async fn local(State(hub): State<Hub>) -> Result<Json<Value>, HttpError> {
    let db = hub.db.lock().expect("database lock");
    let schema: u32 = db
        .pragma_query_value(None, "user_version", |r| r.get(0))
        .map_err(internal)?;
    let host = std::env::var_os("ASCIN_HOST_ROOT").map(std::path::PathBuf::from);
    let journal = host
        .and_then(|p| std::fs::read(p.join("journal.json")).ok())
        .and_then(|b| serde_json::from_slice::<Value>(&b).ok())
        .unwrap_or(Value::Null);
    let mut observation = json!({
        "hub": identity(&db).map_err(internal)?,
        "schema_version": schema,
        "release": journal["selected"]["release_id"],
        "generation": journal["selected"]["generation"],
        "dataset": journal["selected"]["dataset_id"],
        "draining": crate::rollout::paused(&db).map_err(internal)?,
        "validation_only": crate::validation_only(),
    });
    if let Some(fingerprint) = crate::revisions::approval_fingerprint() {
        observation["tool_approval_sha256"] = json!(fingerprint);
    }
    if std::env::var_os("ASCIN_RELEASE_SMOKE").is_some() {
        observation["migration_catalog"] = json!(crate::store::migration_names(0, schema as usize));
    }
    Ok(Json(observation))
}
pub async fn register(
    State(hub): State<Hub>,
    Path(id): Path<String>,
    Json(s): Json<Link>,
) -> Result<StatusCode, HttpError> {
    validate_id(&id)?;
    let db = hub.db.lock().expect("database lock");
    writable(&db)?;
    if s.ttl == 0
        || s.peer == identity(&db).map_err(internal)?
        || s.peer.len() != 32
        || s.token_sha256.len() != 64
        || !s.token_sha256.bytes().all(|b| b.is_ascii_hexdigit())
        || s.topic.is_empty()
        || (!s.pointer.is_empty() && !s.pointer.starts_with('/'))
    {
        return Err(conflict());
    }
    let n=db.execute("INSERT INTO bridges(id,peer,job,topic,pointer,token_sha256,transitions,may_forward,may_delegate,ttl,cursor)
        SELECT ?1,?2,j.id,?4,?5,?6,?7,?8,?9,?10,coalesce((SELECT max(position) FROM packets WHERE job=j.id),0) FROM jobs j WHERE j.id=?3
        ON CONFLICT(id) DO UPDATE SET token_sha256=excluded.token_sha256 WHERE peer=?2 AND job=?3 AND topic=?4 AND pointer=?5 AND transitions=?7 AND may_forward=?8 AND may_delegate=?9 AND ttl=?10",
        params![id,s.peer,s.job,s.topic,s.pointer,s.token_sha256,s.transitions,s.may_forward,s.may_delegate,s.ttl]).map_err(internal)?;
    if n != 1 {
        return Err(conflict());
    }
    Ok(StatusCode::NO_CONTENT)
}
pub async fn outbox(
    State(hub): State<Hub>,
    Path(link): Path<String>,
    h: HeaderMap,
) -> Result<Json<Value>, HttpError> {
    let mut db = hub.db.lock().expect("database lock");
    let tx = db.transaction().map_err(internal)?;
    auth(&tx, &link, &h)?;
    writable(&tx)?;
    let (job,topic,pointer,transitions,forward,delegate,ttl,mut cursor,mut last,peer):(String,String,String,bool,bool,bool,i64,i64,Option<String>,String)=tx.query_row("SELECT job,topic,pointer,transitions,may_forward,may_delegate,ttl,cursor,last_value,peer FROM bridges WHERE id=?",[&link],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?,r.get(6)?,r.get(7)?,r.get(8)?,r.get(9)?))).map_err(internal)?;
    let local = identity(&tx).map_err(internal)?;
    let now: i64 = tx
        .query_row("SELECT unixepoch()", [], |r| r.get(0))
        .map_err(internal)?;
    let mut stmt=tx.prepare("SELECT position,id FROM packets WHERE job=? AND topic=? AND position>? ORDER BY position LIMIT 64").map_err(internal)?;
    let rows = stmt
        .query_map(params![job, topic, cursor], |r| {
            Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?))
        })
        .map_err(internal)?
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(internal)?;
    drop(stmt);
    for (pos, id) in rows {
        cursor = pos;
        let packet = events::packet(&tx, &job, &id).map_err(internal)?;
        let Some(body) = packet["body"].pointer(&pointer) else {
            continue;
        };
        let imported: Option<String> = tx
            .query_row(
                "SELECT envelope FROM imports WHERE job=? AND packet=?",
                params![job, id],
                |r| r.get(0),
            )
            .optional()
            .map_err(internal)?;
        let prior: Value = imported
            .as_deref()
            .map(serde_json::from_str)
            .transpose()
            .map_err(internal)?
            .unwrap_or(Value::Null);
        let origin = if imported.is_some() {
            if !forward
                || prior["delegate"] != true
                || prior["expires"].as_i64().unwrap_or(0) <= now
                || prior["origin"]["hub"] == peer
            {
                continue;
            }
            prior["origin"].clone()
        } else {
            json!({"hub":local,"job":job,"id":id})
        };
        let value = body.to_string();
        if transitions && last.as_deref() == Some(&value) {
            continue;
        }
        last = Some(value);
        let offer = format!(
            "{:x}",
            Sha256::digest(serde_json::to_vec(&(&link, &origin)).map_err(internal)?)
        );
        let expires = (now + ttl).min(prior["expires"].as_i64().unwrap_or(i64::MAX));
        let envelope = json!({"id":offer,"from":local,"to":peer,"origin":origin,"topic":topic,"body":body,
            "sequence":packet["sequence"],"observed_ms":packet["observed_ms"],"expires":expires,"delegate":delegate && (prior.is_null()||prior["delegate"]==true)});
        tx.execute(
            "INSERT OR IGNORE INTO bridge_offers VALUES(?,?,?,0)",
            params![offer, link, envelope.to_string()],
        )
        .map_err(internal)?;
    }
    tx.execute(
        "UPDATE bridges SET cursor=?,last_value=? WHERE id=?",
        params![cursor, last, link],
    )
    .map_err(internal)?;
    let raw:Option<String>=tx.query_row("SELECT envelope FROM bridge_offers WHERE bridge=? AND acked=0 AND json_extract(envelope,'$.expires')>unixepoch() ORDER BY rowid LIMIT 1",[link],|r|r.get(0)).optional().map_err(internal)?;
    tx.commit().map_err(internal)?;
    Ok(Json(
        raw.map(|s| serde_json::from_str(&s))
            .transpose()
            .map_err(internal)?
            .unwrap_or(Value::Null),
    ))
}
pub async fn receive(
    State(hub): State<Hub>,
    Path(link): Path<String>,
    h: HeaderMap,
    Json(v): Json<Value>,
) -> Result<Json<Value>, HttpError> {
    let mut db = hub.db.lock().expect("database lock");
    let tx = db.transaction().map_err(internal)?;
    auth(&tx, &link, &h)?;
    writable(&tx)?;
    let (peer, job, topic, forward, ttl): (String, String, String, bool, i64) = tx
        .query_row(
            "SELECT peer,job,topic,may_forward,ttl FROM bridges WHERE id=?",
            [&link],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
        )
        .map_err(internal)?;
    let local = identity(&tx).map_err(internal)?;
    let origin = &v["origin"];
    let (Some(source), Some(original_job), Some(original_id), Some(offer)) = (
        origin["hub"].as_str(),
        origin["job"].as_str(),
        origin["id"].as_str(),
        v["id"].as_str(),
    ) else {
        return Err(conflict());
    };
    if v["from"] != peer
        || v["to"] != local
        || v["topic"] != topic
        || source == local
        || (source != peer && !forward)
        || offer.len() != 64
        || !offer.bytes().all(|b| b.is_ascii_hexdigit())
    {
        return Err(forbidden());
    }
    let packet = format!(
        "peer-{:x}",
        Sha256::digest(serde_json::to_vec(&(source, original_job, original_id)).map_err(internal)?)
    );
    let previous: Option<String> = tx
        .query_row(
            "SELECT envelope FROM imports WHERE job=? AND packet=?",
            params![job, packet],
            |r| r.get(0),
        )
        .optional()
        .map_err(internal)?;
    if let Some(prev) = previous {
        let prev: Value = serde_json::from_str(&prev).map_err(internal)?;
        if prev["origin"] != *origin || prev["body"] != v["body"] || prev["topic"] != v["topic"] {
            return Err(conflict());
        }
    } else {
        let now: i64 = tx
            .query_row("SELECT unixepoch()", [], |r| r.get(0))
            .map_err(internal)?;
        if v["expires"]
            .as_i64()
            .is_none_or(|end| end <= now || end > now + ttl)
        {
            return Err(conflict());
        }
        let seq = v["sequence"].as_i64();
        let sender = format!("hub:{source}");
        tx.execute("INSERT INTO packets(job,id,topic,sender,sequence,observed_ms,body,late) VALUES(?1,?2,?3,?4,?5,?6,?7,
            EXISTS(SELECT 1 FROM packets WHERE job=?1 AND topic=?3 AND sender=?4 AND sequence>?5))",
            params![job,packet,topic,sender,seq,v["observed_ms"].as_i64(),v["body"].to_string()]).map_err(internal)?;
        tx.execute(
            "INSERT INTO imports VALUES(?,?,?,?,?,?,?)",
            params![
                job,
                packet,
                source,
                original_job,
                original_id,
                v.to_string(),
                link
            ],
        )
        .map_err(internal)?;
    }
    tx.commit().map_err(internal)?;
    Ok(Json(
        json!({"id":offer,"hub":local,"origin":origin,"packet":packet}),
    ))
}
pub async fn ack(
    State(hub): State<Hub>,
    Path(link): Path<String>,
    h: HeaderMap,
    Json(v): Json<Value>,
) -> Result<StatusCode, HttpError> {
    let db = hub.db.lock().expect("database lock");
    auth(&db, &link, &h)?;
    writable(&db)?;
    let n=db.execute("UPDATE bridge_offers SET acked=1 WHERE id=? AND bridge=? AND json_extract(envelope,'$.to')=? AND json_extract(envelope,'$.origin')=json(?)",
        params![v["id"].as_str(),link,v["hub"].as_str(),v["origin"].to_string()]).map_err(internal)?;
    if n != 1 {
        return Err(conflict());
    }
    Ok(StatusCode::NO_CONTENT)
}
