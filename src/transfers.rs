use crate::{
    artifacts, bridges, internal,
    participants::{forbidden, Actor},
    validate_id, HttpError, Hub,
};
use axum::{
    body::Bytes,
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
    Extension, Json,
};
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{fs::File, io::Read, path::Path as FsPath};

const MAX: u64 = 16 * 1024 * 1024;
#[derive(Serialize, Deserialize, Clone, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Terms {
    #[serde(default)]
    forward: bool,
    #[serde(default)]
    delegate: bool,
    #[serde(default)]
    retain: bool,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Offer {
    reference: String,
    expires: i64,
    terms: Terms,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Envelope {
    id: String,
    from: String,
    to: String,
    origin: Value,
    sha256: String,
    size: u64,
    expires: i64,
    terms: Terms,
}

fn conflict() -> HttpError {
    (
        StatusCode::CONFLICT,
        "transfer, content or custody terms differ".into(),
    )
}
fn now(db: &Connection) -> Result<i64, HttpError> {
    db.query_row("SELECT unixepoch()", [], |r| r.get(0))
        .map_err(internal)
}
fn policy(db: &Connection, id: &str) -> Result<(String, String, bool, bool, i64), HttpError> {
    db.query_row(
        "SELECT job,peer,may_forward,may_delegate,ttl FROM bridges WHERE id=?",
        [id],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
    )
    .optional()
    .map_err(internal)?
    .ok_or_else(forbidden)
}
fn digest(path: &FsPath, digest: &str) -> Result<(File, u64), HttpError> {
    if digest.len() != 64 || !digest.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(conflict());
    }
    let path = path.join("artifacts").join(digest);
    let size = std::fs::metadata(&path).map_err(internal)?.len();
    if size > MAX {
        return Err((
            StatusCode::PAYLOAD_TOO_LARGE,
            "transfer exceeds 16 MiB".into(),
        ));
    }
    Ok((
        artifacts::verified(&path, digest).map_err(|_| conflict())?,
        size,
    ))
}
fn imported(
    db: &Connection,
    job: &str,
    reference: &str,
) -> rusqlite::Result<Option<(String, bool)>> {
    db.query_row("SELECT t.envelope,t.retained FROM incoming_transfers t JOIN bridges b ON b.id=t.link
        WHERE b.job=? AND t.reference=? AND t.complete=1 AND (t.retained=1 OR json_extract(t.envelope,'$.expires')>unixepoch())",params![job,reference],|r|Ok((r.get(0)?,r.get(1)?))).optional()
}
pub fn readable(db: &Connection, job: &str, reference: &str, sha: &str) -> rusqlite::Result<bool> {
    Ok(imported(db, job, reference)?
        .and_then(|(raw, _)| serde_json::from_str::<Envelope>(&raw).ok())
        .is_some_and(|e| e.sha256 == sha))
}

pub async fn offer(
    State(hub): State<Hub>,
    Extension(actor): Extension<Actor>,
    Path((link, id)): Path<(String, String)>,
    Json(req): Json<Offer>,
) -> Result<Json<Value>, HttpError> {
    validate_id(&id)?;
    let db = hub.db.lock().expect("database lock");
    bridges::writable(&db)?;
    let (job, peer, forward, delegate, ttl) = policy(&db, &link)?;
    if !actor.job(&db, &job).map_err(internal)? {
        return Err(forbidden());
    }
    let local = bridges::identity(&db).map_err(internal)?;
    if (req.terms.forward && !forward) || (req.terms.delegate && !delegate) {
        return Err(forbidden());
    }
    let mut end = req.expires;
    let (sha, origin) = if let Some((raw, retained)) =
        imported(&db, &job, &req.reference).map_err(internal)?
    {
        let parent: Envelope = serde_json::from_str(&raw).map_err(internal)?;
        if !parent.terms.forward
            || ((!parent.terms.delegate)
                && (req.terms.forward || req.terms.delegate || req.terms.retain))
        {
            return Err(forbidden());
        }
        if !retained {
            end = end.min(parent.expires)
        }
        (parent.sha256, parent.origin)
    } else {
        let sha:String=db.query_row("SELECT artifact_sha256 FROM calls WHERE id=? AND job=? AND state='succeeded' AND artifact_sha256 IS NOT NULL",params![req.reference,job],|r|r.get(0)).optional().map_err(internal)?.ok_or_else(forbidden)?;
        (
            sha,
            json!({"hub":local,"job":job,"reference":req.reference}),
        )
    };
    let time = now(&db)?;
    if end <= time || end > time + ttl {
        return Err(conflict());
    }
    let (_, size) = digest(&hub.state, &sha)?;
    let env = Envelope {
        id: id.clone(),
        from: local,
        to: peer,
        origin,
        sha256: sha,
        size,
        expires: end,
        terms: req.terms,
    };
    let raw = serde_json::to_string(&env).map_err(internal)?;
    if db.execute("INSERT INTO outgoing_transfers(link,id,envelope) VALUES(?1,?2,?3) ON CONFLICT(link,id) DO UPDATE SET id=excluded.id WHERE envelope=?3",params![link,id,raw]).map_err(internal)?!=1{return Err(conflict())}
    Ok(Json(serde_json::to_value(env).map_err(internal)?))
}
pub async fn outgoing(
    State(hub): State<Hub>,
    Path(link): Path<String>,
    h: HeaderMap,
) -> Result<Json<Value>, HttpError> {
    let db = hub.db.lock().expect("database lock");
    bridges::auth(&db, &link, &h)?;
    let raw:Option<String>=db.query_row("SELECT envelope FROM outgoing_transfers WHERE link=? AND ack IS NULL AND json_extract(envelope,'$.expires')>unixepoch() ORDER BY rowid LIMIT 1",[link],|r|r.get(0)).optional().map_err(internal)?;
    Ok(Json(
        raw.map(|s| serde_json::from_str(&s))
            .transpose()
            .map_err(internal)?
            .unwrap_or(Value::Null),
    ))
}
pub async fn accept(
    State(hub): State<Hub>,
    Path(link): Path<String>,
    h: HeaderMap,
    Json(e): Json<Envelope>,
) -> Result<Json<Value>, HttpError> {
    validate_id(&e.id)?;
    let db = hub.db.lock().expect("database lock");
    bridges::auth(&db, &link, &h)?;
    bridges::writable(&db)?;
    let (_, peer, forward, delegate, ttl) = policy(&db, &link)?;
    if e.from != peer
        || e.to != bridges::identity(&db).map_err(internal)?
        || (e.origin["hub"] != peer && !forward)
        || (e.terms.forward && !forward)
        || (e.terms.delegate && !delegate)
    {
        return Err(forbidden());
    }
    if e.sha256.len() != 64 || !e.sha256.bytes().all(|b| b.is_ascii_hexdigit()) || e.size > MAX {
        return Err(conflict());
    }
    let reference = format!(
        "transfer-{:x}",
        Sha256::digest(serde_json::to_vec(&(&link, &e.id)).map_err(internal)?)
    );
    let raw = serde_json::to_string(&e).map_err(internal)?;
    let prior: Option<(String, bool)> = db
        .query_row(
            "SELECT envelope,complete FROM incoming_transfers WHERE reference=?",
            [&reference],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()
        .map_err(internal)?;
    if prior.as_ref().is_some_and(|(s, _)| s != &raw) {
        return Err(conflict());
    }
    let time = now(&db)?;
    let complete = if prior.is_some_and(|(_, done)| done) {
        true
    } else {
        if e.expires <= time || e.expires > time + ttl {
            return Err(conflict());
        }
        let exists = hub.state.join("artifacts").join(&e.sha256).exists();
        if exists && digest(&hub.state, &e.sha256)?.1 != e.size {
            return Err(conflict());
        }
        db.execute("INSERT INTO incoming_transfers(link,id,reference,envelope,complete) VALUES(?,?,?,?,?) ON CONFLICT(link,id) DO UPDATE SET complete=excluded.complete",params![link,e.id,reference,raw,exists]).map_err(internal)?;
        exists
    };
    Ok(Json(
        json!({"id":e.id,"hub":e.to,"reference":reference,"sha256":e.sha256,"size":e.size,"complete":complete}),
    ))
}
pub async fn content(
    State(hub): State<Hub>,
    Path((link, id)): Path<(String, String)>,
    h: HeaderMap,
) -> Result<Vec<u8>, HttpError> {
    let raw: String = {
        let db = hub.db.lock().expect("database lock");
        bridges::auth(&db, &link, &h)?;
        db.query_row("SELECT envelope FROM outgoing_transfers WHERE link=? AND id=? AND json_extract(envelope,'$.expires')>unixepoch()",params![link,id],|r|r.get(0)).optional().map_err(internal)?.ok_or_else(forbidden)?
    };
    let env: Envelope = serde_json::from_str(&raw).map_err(internal)?;
    let (mut file, size) = digest(&hub.state, &env.sha256)?;
    if size != env.size {
        return Err(conflict());
    }
    let mut bytes = Vec::with_capacity(size as usize);
    file.read_to_end(&mut bytes).map_err(internal)?;
    Ok(bytes)
}
pub async fn upload(
    State(hub): State<Hub>,
    Path((link, id)): Path<(String, String)>,
    h: HeaderMap,
    data: Bytes,
) -> Result<StatusCode, HttpError> {
    let db = hub.db.lock().expect("database lock");
    bridges::auth(&db, &link, &h)?;
    bridges::writable(&db)?;
    let raw:String=db.query_row("SELECT envelope FROM incoming_transfers WHERE link=? AND id=? AND json_extract(envelope,'$.expires')>unixepoch()",params![link,id],|r|r.get(0)).optional().map_err(internal)?.ok_or_else(forbidden)?;
    let env: Envelope = serde_json::from_str(&raw).map_err(internal)?;
    if data.len() as u64 != env.size || format!("{:x}", Sha256::digest(&data)) != env.sha256 {
        return Err(conflict());
    }
    crate::staging::install(
        &hub.state.join("artifacts"),
        &env.sha256,
        &id,
        &mut &data[..],
        &env.sha256,
        false,
    )
    .map_err(internal)?;
    db.execute(
        "UPDATE incoming_transfers SET complete=1 WHERE link=? AND id=?",
        params![link, id],
    )
    .map_err(internal)?;
    Ok(StatusCode::NO_CONTENT)
}
pub async fn retain(
    State(hub): State<Hub>,
    Extension(actor): Extension<Actor>,
    Path((job, reference)): Path<(String, String)>,
) -> Result<StatusCode, HttpError> {
    let db = hub.db.lock().expect("database lock");
    bridges::writable(&db)?;
    if !actor.job(&db, &job).map_err(internal)? {
        return Err(forbidden());
    }
    let n=db.execute("UPDATE incoming_transfers SET retained=1 WHERE reference=? AND complete AND json_extract(envelope,'$.terms.retain') AND (retained OR json_extract(envelope,'$.expires')>unixepoch()) AND link IN(SELECT id FROM bridges WHERE job=?)",params![reference,job]).map_err(internal)?;
    if n != 1 {
        return Err(forbidden());
    }
    Ok(StatusCode::NO_CONTENT)
}
pub async fn ack(
    State(hub): State<Hub>,
    Path(link): Path<String>,
    h: HeaderMap,
    Json(v): Json<Value>,
) -> Result<StatusCode, HttpError> {
    let db = hub.db.lock().expect("database lock");
    bridges::auth(&db, &link, &h)?;
    bridges::writable(&db)?;
    if v["complete"]!=true || db.execute("UPDATE outgoing_transfers SET ack=?1 WHERE link=?2 AND id=?3 AND json_extract(envelope,'$.to')=?4 AND json_extract(envelope,'$.sha256')=?5 AND (ack IS NULL OR ack=?1)",params![v.to_string(),link,v["id"].as_str(),v["hub"].as_str(),v["sha256"].as_str()]).map_err(internal)?!=1{return Err(conflict())}
    Ok(StatusCode::NO_CONTENT)
}
