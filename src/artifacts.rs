use crate::{
    capabilities, revisions,
    store::{Result, Tool, Work},
};
use rusqlite::{params, Connection};
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File, OpenOptions},
    io::{Read, Write},
    path::Path,
    sync::Mutex,
};

const LIMIT: usize = 512 * 1024;
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Reference {
    invocation: String,
    sha256: String,
    size: usize,
}

pub fn verified(path: &Path, digest: &str) -> Result<File> {
    let mut file = File::open(path)?;
    let mut hash = Sha256::new();
    std::io::copy(&mut file, &mut hash)?;
    if format!("{:x}", hash.finalize()) != digest {
        return Err("artifact digest mismatch".into());
    }
    use std::io::Seek;
    file.rewind()?;
    Ok(file)
}

pub fn get(db: &Mutex<Connection>, state: &Path, work: &Work) -> Result<()> {
    let db = db.lock().expect("database lock");
    let content = read(&db, state, &work.id, &work.input)?;
    revisions::completed(
        &db,
        &work.id,
        &json!({"reference":work.input,"content":content}),
    )
}

pub fn put(db: &Mutex<Connection>, state: &Path, work: &Work) -> Result<()> {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Packet {
        content: String,
        sha256: String,
    }
    let packet: Packet = serde_json::from_value(work.input.clone())?;
    let bytes = packet.content.as_bytes();
    let sha = format!("{:x}", Sha256::digest(bytes));
    if bytes.len() > LIMIT || sha != packet.sha256 {
        return Err("artifact size or digest mismatch".into());
    }
    let dir = state.join("artifacts");
    let path = dir.join(&sha);
    if !path.exists() {
        let tmp = dir.join(format!("packet-{}.tmp", work.id));
        let mut file = OpenOptions::new().create_new(true).write(true).open(&tmp)?;
        file.write_all(bytes)?;
        file.sync_all()?;
        match fs::hard_link(&tmp, &path) {
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => (),
            other => other?,
        }
        fs::remove_file(tmp)?;
        File::open(&dir)?.sync_all()?;
    }
    verified(&path, &sha)?;
    let mut db = db.lock().expect("database lock");
    let tx = db.transaction()?;
    tx.execute(
        "UPDATE calls SET artifact_sha256=? WHERE id=?",
        params![sha, work.id],
    )?;
    revisions::completed(
        &tx,
        &work.id,
        &json!({"invocation":work.id,"sha256":sha,"size":bytes.len()}),
    )?;
    tx.commit()?;
    Ok(())
}

pub fn read(db: &Connection, state: &Path, call: &str, reference: &Value) -> Result<String> {
    let r: Reference = serde_json::from_value(reference.clone())?;
    let job: String = db.query_row("SELECT job FROM calls WHERE id=?", [call], |r| r.get(0))?;
    let imported = crate::transfers::readable(db, &job, &r.invocation, &r.sha256)?;
    if !imported && !capabilities::accessible(db, &job, &r.invocation)? {
        return Err("artifact outside job authority".into());
    }
    let allowed: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM calls WHERE id=? AND artifact_sha256=? AND state='succeeded')",
        params![r.invocation, r.sha256],
        |r| r.get(0),
    )?;
    if !(allowed || imported)
        || r.sha256.len() != 64
        || !r.sha256.bytes().all(|b| b.is_ascii_hexdigit())
        || r.size > LIMIT
    {
        return Err("invalid artifact reference".into());
    }
    let cache = crate::transfers::cache_file(state, &r.sha256);
    let path = if imported && cache.is_file() {
        cache
    } else {
        state.join("artifacts").join(&r.sha256)
    };
    let mut file = File::open(path)?;
    if file.metadata()?.len() != r.size as u64 {
        return Err("artifact size mismatch".into());
    }
    let mut data = Vec::with_capacity(r.size);
    (&mut file)
        .take((LIMIT + 1) as u64)
        .read_to_end(&mut data)?;
    if data.len() != r.size || format!("{:x}", Sha256::digest(&data)) != r.sha256 {
        return Err("artifact digest mismatch".into());
    }
    Ok(String::from_utf8(data)?)
}

pub fn input(
    db: &Mutex<Connection>,
    state: &Path,
    call: &str,
    tool: &Tool,
    input: Value,
) -> Result<Value> {
    if tool.output_schema.is_none() {
        return Ok(input);
    }
    let mut files = serde_json::Map::new();
    if let Some(field) = &tool.artifact_field {
        let text = read(
            &db.lock().expect("database lock"),
            state,
            call,
            &input[field],
        )?;
        files.insert(field.clone(), Value::String(text));
    }
    let sources = crate::chains::sources(&db.lock().expect("database lock"), call)?;
    Ok(json!({"input":input,"artifacts":files,"sources":sources}))
}
