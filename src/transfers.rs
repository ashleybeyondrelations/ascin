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
        WHERE b.job=? AND t.reference=? AND t.complete=1 AND NOT t.released AND (t.retained=1 OR json_extract(t.envelope,'$.expires')>unixepoch())",params![job,reference],|r|Ok((r.get(0)?,r.get(1)?))).optional()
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
    publish(&hub, &actor, link, id, req, false)
}
pub async fn export(
    State(hub): State<Hub>,
    Extension(actor): Extension<Actor>,
    Path((link, id)): Path<(String, String)>,
    Json(req): Json<Offer>,
) -> Result<Json<Value>, HttpError> {
    publish(&hub, &actor, link, id, req, true)
}

fn publish(
    hub: &Hub,
    actor: &Actor,
    link: String,
    id: String,
    req: Offer,
    export: bool,
) -> Result<Json<Value>, HttpError> {
    validate_id(&id)?;
    if !export && id.starts_with("pull-") {
        return Err(conflict());
    }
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
    let size = match db
        .query_row(
            "SELECT size FROM transfer_blobs WHERE sha256=?",
            [&sha],
            |r| r.get(0),
        )
        .optional()
        .map_err(internal)?
    {
        Some(size) => size,
        None => digest(&hub.state, &sha)?.1,
    };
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
    let sql = if export {
        "INSERT INTO transfer_exports VALUES(?1,?2,?3) ON CONFLICT(link,id) DO UPDATE SET id=excluded.id WHERE envelope=?3"
    } else {
        "INSERT INTO outgoing_transfers(link,id,envelope) VALUES(?1,?2,?3) ON CONFLICT(link,id) DO UPDATE SET id=excluded.id WHERE envelope=?3"
    };
    if db.execute(sql, params![link, id, raw]).map_err(internal)? != 1 {
        return Err(conflict());
    }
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
        // A digest identifies bytes. Only a completed upload proves this peer supplied them.
        db.execute("INSERT INTO incoming_transfers(link,id,reference,envelope,cached,complete) VALUES(?,?,?,?,1,0) ON CONFLICT(link,id) DO NOTHING",
            params![link,e.id,reference,raw]).map_err(internal)?;
        false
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
    let db = hub.db.lock().expect("database lock");
    bridges::auth(&db, &link, &h)?;
    let raw:String=db.query_row("SELECT envelope FROM outgoing_transfers WHERE link=? AND id=? AND json_extract(envelope,'$.expires')>unixepoch()",params![link,id],|r|r.get(0)).optional().map_err(internal)?.ok_or_else(forbidden)?;
    let env: Envelope = serde_json::from_str(&raw).map_err(internal)?;
    let (mut file, size) = if cache_file(&hub.state, &env.sha256).is_file() {
        let file = artifacts::verified(&cache_file(&hub.state, &env.sha256), &env.sha256)
            .map_err(internal)?;
        let size = file.metadata().map_err(internal)?.len();
        (file, size)
    } else {
        digest(&hub.state, &env.sha256)?
    };
    drop(db);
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
    let raw:String=db.query_row("SELECT envelope FROM incoming_transfers WHERE link=? AND id=? AND NOT released AND json_extract(envelope,'$.expires')>unixepoch()",params![link,id],|r|r.get(0)).optional().map_err(internal)?.ok_or_else(forbidden)?;
    let env: Envelope = serde_json::from_str(&raw).map_err(internal)?;
    if data.len() as u64 != env.size || format!("{:x}", Sha256::digest(&data)) != env.sha256 {
        return Err(conflict());
    }
    db.execute(
        "INSERT INTO transfer_blobs VALUES(?,?) ON CONFLICT DO NOTHING",
        params![env.sha256, env.size],
    )
    .map_err(internal)?;
    crate::staging::install(
        &hub.state.join("artifacts"),
        &format!("import-{}", env.sha256),
        &format!("import-{id}"),
        &mut &data[..],
        &env.sha256,
        false,
    )
    .map_err(internal)?;
    db.execute(
        "UPDATE incoming_transfers SET complete=1,cached=1 WHERE link=? AND id=?",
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
    let n=db.execute("UPDATE incoming_transfers SET retained=1 WHERE reference=? AND complete AND NOT released AND json_extract(envelope,'$.terms.retain') AND (retained OR json_extract(envelope,'$.expires')>unixepoch()) AND link IN(SELECT id FROM bridges WHERE job=?)",params![reference,job]).map_err(internal)?;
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

pub fn cache_file(state: &FsPath, sha: &str) -> std::path::PathBuf {
    state.join("artifacts").join(format!("import-{sha}"))
}

pub fn collect(db: &Connection, state: &FsPath) -> crate::store::Result<()> {
    let mut stmt=db.prepare("SELECT b.sha256 FROM transfer_blobs b WHERE NOT EXISTS (SELECT 1 FROM live_transfer_blobs live WHERE live.sha256=b.sha256) LIMIT 64")?;
    let stale = stmt
        .query_map([], |r| r.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for sha in stale {
        let path = cache_file(state, &sha);
        match std::fs::remove_file(path) {
            Ok(()) => (),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => (),
            Err(e) => return Err(e.into()),
        }
        File::open(state.join("artifacts"))?.sync_all()?;
        db.execute("DELETE FROM transfer_blobs WHERE sha256=?", [sha])?;
    }
    Ok(())
}
pub async fn release(
    State(hub): State<Hub>,
    Extension(actor): Extension<Actor>,
    Path((job, reference)): Path<(String, String)>,
) -> Result<StatusCode, HttpError> {
    let mut db = hub.db.lock().expect("database lock");
    let tx = db.transaction().map_err(internal)?;
    bridges::writable(&tx)?;
    if !actor.job(&tx,&job).map_err(internal)? || tx.execute("UPDATE incoming_transfers SET released=1,retained=0 WHERE reference=? AND complete AND link IN(SELECT id FROM bridges WHERE job=?)",params![reference,job]).map_err(internal)?!=1{return Err(forbidden())}
    tx.commit().map_err(internal)?;
    collect(&db, &hub.state).map_err(internal)?;
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Request {
    export: String,
    expires: i64,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Pull {
    id: String,
    export: String,
    expires: i64,
}
pub async fn request(
    State(hub): State<Hub>,
    Extension(actor): Extension<Actor>,
    Path((link, id)): Path<(String, String)>,
    Json(req): Json<Request>,
) -> Result<Json<Value>, HttpError> {
    validate_id(&id)?;
    validate_id(&req.export)?;
    let db = hub.db.lock().expect("database lock");
    bridges::writable(&db)?;
    let (job, _, _, _, ttl) = policy(&db, &link)?;
    if !actor.job(&db, &job).map_err(internal)? {
        return Err(forbidden());
    }
    let id = format!(
        "pull-{:x}",
        Sha256::digest(serde_json::to_vec(&(&link, &id)).map_err(internal)?)
    );
    let id = &id[..61];
    let existing: Option<(String, i64)> = db
        .query_row(
            "SELECT export,expires FROM transfer_pulls WHERE link=? AND id=?",
            params![link, id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()
        .map_err(internal)?;
    if let Some(old) = existing {
        if old != (req.export, req.expires) {
            return Err(conflict());
        }
    } else {
        let time = now(&db)?;
        if req.expires <= time || req.expires > time + ttl {
            return Err(conflict());
        }
        db.execute(
            "INSERT INTO transfer_pulls VALUES(?,?,?,?)",
            params![link, id, req.export, req.expires],
        )
        .map_err(internal)?;
    }
    Ok(Json(json!({"id":id})))
}
#[derive(Deserialize, Default)]
pub struct Page {
    #[serde(default)]
    after: String,
}
pub async fn pending(
    State(hub): State<Hub>,
    Path(link): Path<String>,
    axum::extract::Query(page): axum::extract::Query<Page>,
    h: HeaderMap,
) -> Result<Json<Vec<Value>>, HttpError> {
    let db = hub.db.lock().expect("database lock");
    bridges::auth(&db, &link, &h)?;
    let mut stmt=db.prepare("SELECT p.id,p.export,p.expires FROM transfer_pulls p WHERE p.link=? AND p.id>? AND p.expires>unixepoch() AND NOT EXISTS(SELECT 1 FROM incoming_transfers i WHERE i.link=p.link AND i.id=p.id AND i.complete) ORDER BY p.id LIMIT 64").map_err(internal)?;
    let rows=stmt.query_map(params![link,page.after],|r|Ok(json!({"id":r.get::<_,String>(0)?,"export":r.get::<_,String>(1)?,"expires":r.get::<_,i64>(2)?}))).map_err(internal)?.collect::<rusqlite::Result<_>>().map_err(internal)?;
    Ok(Json(rows))
}
pub async fn pull(
    State(hub): State<Hub>,
    Path(link): Path<String>,
    h: HeaderMap,
    Json(p): Json<Pull>,
) -> Result<Json<Value>, HttpError> {
    validate_id(&p.id)?;
    if !p.id.starts_with("pull-") {
        return Err(conflict());
    }
    let db = hub.db.lock().expect("database lock");
    bridges::auth(&db, &link, &h)?;
    bridges::writable(&db)?;
    let raw: String = db
        .query_row(
            "SELECT envelope FROM transfer_exports WHERE link=? AND id=?",
            params![link, p.export],
            |r| r.get(0),
        )
        .optional()
        .map_err(internal)?
        .ok_or_else(forbidden)?;
    let mut env: Envelope = serde_json::from_str(&raw).map_err(internal)?;
    env.id = p.id.clone();
    env.expires = env.expires.min(p.expires);
    if env.expires <= now(&db)? {
        return Err(conflict());
    }
    let raw = serde_json::to_string(&env).map_err(internal)?;
    if db.execute("INSERT INTO outgoing_transfers(link,id,envelope) VALUES(?1,?2,?3) ON CONFLICT(link,id) DO UPDATE SET id=excluded.id WHERE envelope=?3",params![link,p.id,raw]).map_err(internal)?!=1{return Err(conflict())}
    Ok(Json(json!({"id":p.id})))
}
