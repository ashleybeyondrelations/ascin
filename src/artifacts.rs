use crate::{
    capabilities, revisions,
    store::{Result, Tool, Work},
};
use rusqlite::{params, Connection, OptionalExtension};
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

/// Retain text produced by a registered action under that action's real invocation.
/// The caller records artifact_sha256 before settling its receipt in the same transaction.
pub fn retain_text(state:&Path,invocation:&str,content:&str)->Result<Value> {
    let bytes=content.as_bytes();
    if bytes.len()>LIMIT{return Err("artifact exceeds text limit".into());}
    let sha=format!("{:x}",Sha256::digest(bytes));
    let dir=state.join("artifacts");fs::create_dir_all(&dir)?;
    let path=dir.join(&sha);
    if !path.exists(){
        let tmp=dir.join(format!("retained-{invocation}.tmp"));
        let mut file=OpenOptions::new().create_new(true).write(true).open(&tmp)?;
        file.write_all(bytes)?;file.sync_all()?;
        match fs::hard_link(&tmp,&path){Err(e) if e.kind()==std::io::ErrorKind::AlreadyExists=>(),other=>other?,}
        fs::remove_file(tmp)?;File::open(&dir)?.sync_all()?;
    }
    verified(&path,&sha)?;
    Ok(json!({"invocation":invocation,"sha256":sha,"size":bytes.len()}))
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

// Authorize receiver proof via the Acceptor occurrence's own settled Verify receipt.
fn installed_probe_readable(db: &Connection, job: &str, reference: &Reference) -> Result<bool> {
    let assignment: Option<(String, String, String, String, Option<String>, Option<String>)> = db
        .query_row(
            "SELECT o.issue,o.definition,o.id,json_extract(a.input,'$.instructions'),
                    json_extract(o.request,'$.handoff_overflow'),json_extract(o.request,'$.individual_context')
             FROM occurrences o JOIN calls a ON a.id=o.id
             WHERE a.job=?1 AND json_extract(o.request,'$.role')='acceptor.flow.v1'",
            [job],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?, row.get(5)?)),
        )
        .optional()?;
    let Some((issue, definition, id, raw_instructions, overflow, individual)) = assignment else {
        return Ok(false);
    };
    let Ok(instructions) = serde_json::from_str::<Value>(&raw_instructions) else {
        return Ok(false);
    };
    let overflow = overflow.as_deref()
        .filter(|_| instructions["handoff_overflow"].as_str() == Some(id.as_str()))
        .map(serde_json::from_str::<Value>)
        .transpose()?;
    let individual = individual.as_deref().map(serde_json::from_str::<Value>).transpose()?;
    let context = if let Some(control) = individual.as_ref() {
        if !crate::case_records::valid_minimal_handoff(&id, "acceptor.flow.v1", &raw_instructions, control) {
            return Ok(false);
        }
        control
    } else {
        overflow.as_ref().unwrap_or(&instructions)
    };
    let verification = &context["installed_verification"];
    let (Some(observation), Some(deployment)) = (
        verification["verification"].as_str(),
        verification["deployment"].as_str(),
    ) else {
        return Ok(false);
    };
    let Ok(size) = i64::try_from(reference.size) else {
        return Ok(false);
    };
    let permitted = db.query_row(
        "SELECT EXISTS(
             SELECT 1 FROM calls v
             JOIN calls d ON d.id=json_extract(v.input,'$.deployment_receipt')
             JOIN jobs j ON j.id=v.job
             JOIN calls proof ON proof.id=?5 AND proof.tool='artifact.put.v1'
                 AND proof.state='succeeded' AND proof.artifact_sha256=?6
             WHERE v.id=?1 AND d.id=?2 AND v.job='flow-deployment' AND d.job=v.job
               AND v.tool='maintenance.observe.v1' AND d.tool='maintenance.deploy.v1'
               AND v.state='succeeded' AND d.state='succeeded'
               AND v.caller='participant:flow-native-delivery' AND d.caller=v.caller
               AND json_type(v.result,'$.passed')='true'
               AND json_extract(v.result,'$.installed_checks.issue')=?3
               AND json_extract(v.result,'$.installed_checks.definition')=?4
               AND json_extract(v.result,'$.installed_checks.target.receiver')=j.receiver
               AND json_extract(v.result,'$.installed_checks')=json_extract(d.result,'$.installed_checks')
               AND json_extract(v.result,'$.publication_receipt')=json_extract(d.input,'$.publication_receipt')
               AND json_extract(v.result,'$.publication_receipt')=json_extract(d.result,'$.publication_receipt')
               AND json_extract(v.result,'$.commit')=json_extract(d.result,'$.commit')
               AND json_extract(v.result,'$.artifact_sha256')=json_extract(d.result,'$.artifact_sha256')
               AND json_extract(v.result,'$.generation')=json_extract(d.result,'$.generation')
               AND json_extract(v.result,'$.release')=json_extract(d.result,'$.release')
               AND json_extract(v.result,'$.target_hub')=json_extract(d.result,'$.target_hub')
               AND json_extract(v.result,'$.probe_result.invocation')=proof.id
               AND json_extract(v.result,'$.probe_result.sha256')=proof.artifact_sha256
               AND json_extract(v.result,'$.probe_result.size')=?7
         )",
        params![observation, deployment, issue, definition, reference.invocation,
            reference.sha256, size],
        |row| row.get(0),
    )?;
    Ok(permitted)
}

pub fn read(db: &Connection, state: &Path, call: &str, reference: &Value) -> Result<String> {
    let r: Reference = serde_json::from_value(reference.clone())?;
    let job: String = db.query_row("SELECT job FROM calls WHERE id=?", [call], |r| r.get(0))?;
    let imported = crate::transfers::readable(db, &job, &r.invocation, &r.sha256)?;
    if !imported
        && !capabilities::accessible(db, &job, &r.invocation)?
        && !installed_probe_readable(db, &job, &r)?
        && !crate::case_manifest::readable_artifact(db,&job,reference)?
        && !crate::case_records::artifact_readable(db, call, reference)?
    {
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
