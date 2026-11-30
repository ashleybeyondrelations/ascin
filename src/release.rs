use crate::store::{Result, Work};
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File},
    io::{self, Read},
    path::{Path, PathBuf},
    process::{Command, Stdio},
    sync::Mutex,
};

const PUBLISH: &str = "release.publish.v1";
const TARGET: &str = "linux-x86_64";

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Request {
    check: String,
    build: String,
    target: String,
    schema_version: u32,
    #[serde(default)]
    compatible_from_schemas: Vec<u32>,
    host_protocol: Option<String>,
    #[serde(default)]
    migrations: Vec<String>,
    previous_release: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Validation {
    release_id: String,
}

fn manifest(db: &Connection, id: &str) -> Result<Option<Value>> {
    let raw: Option<String> = db
        .query_row(
            "SELECT result FROM calls WHERE id=? AND tool=? AND state='succeeded'",
            params![id, PUBLISH],
            |row| row.get(0),
        )
        .optional()?;
    raw.map(|s| serde_json::from_str(&s))
        .transpose()
        .map_err(Into::into)
}

pub fn lookup(db: &Connection, id: &str) -> Result<Option<Value>> {
    let Some(mut record) = manifest(db, id)? else {
        return Ok(None);
    };
    record["validations"] = related_calls(db, id, "release.validate.v1")?;
    record["rehearsals"] = related_calls(db, id, "migration.rehearse.v1")?;
    Ok(Some(record))
}

fn related_calls(db: &Connection, id: &str, tool: &str) -> Result<Value> {
    let mut stmt = db.prepare(
        "SELECT id,state,detail,result FROM calls WHERE tool=?2
         AND json_extract(input,'$.release_id')=?1 ORDER BY rowid",
    )?;
    let rows = stmt.query_map(params![id, tool], |r| {
        Ok((
            r.get::<_, String>(0)?,
            r.get::<_, String>(1)?,
            r.get::<_, Option<String>>(2)?,
            r.get::<_, Option<String>>(3)?,
        ))
    })?;
    let mut validations = Vec::new();
    for row in rows {
        let (invocation, state, detail, result) = row?;
        let evidence = result
            .as_deref()
            .map(serde_json::from_str::<Value>)
            .transpose()?;
        validations.push(
            json!({"invocation":invocation,"state":state,"detail":detail,"evidence":evidence}),
        );
    }
    Ok(json!(validations))
}

fn evidence(
    db: &Connection,
    id: &str,
    tool: &str,
    source: &Path,
    commit: &str,
) -> Result<Option<String>> {
    let artifact = db
        .query_row(
            "SELECT c.artifact_sha256 FROM calls c
         JOIN job_tool_sources s ON s.job=c.job AND s.tool=c.tool
         JOIN job_source_commits p ON p.job=c.job AND p.role='coordination-source'
         WHERE c.id=? AND c.tool=? AND c.state='succeeded' AND s.path=? AND p.commit_id=?",
            params![id, tool, source.to_str(), commit],
            |r| r.get(0),
        )
        .optional()?
        .ok_or_else(|| {
            format!(
                "{tool} receipt must be successful and match the release job's repository and pin"
            )
        })?;
    Ok(artifact)
}

fn artifact(state: &Path, digest: &str) -> Result<PathBuf> {
    if digest.len() != 64
        || !digest
            .bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
    {
        return Err("invalid build artifact SHA-256".into());
    }
    Ok(state.join("artifacts").join(digest))
}

fn verify(path: &Path, digest: &str) -> Result<()> {
    let mut file = File::open(path)?;
    let mut header = [0; 20];
    file.read_exact(&mut header)?;
    let mut hash = Sha256::new();
    hash.update(header);
    io::copy(&mut file, &mut hash)?;
    if format!("{:x}", hash.finalize()) != digest {
        return Err("artifact SHA-256 differs from the build receipt".into());
    }
    // 64-bit little-endian ELF, executable or position-independent executable, x86-64.
    if header[..7] != *b"\x7fELF\x02\x01\x01"
        || !matches!(header[16..18], [2, 0] | [3, 0])
        || header[18..20] != [62, 0]
    {
        return Err("artifact executable format does not match linux-x86_64".into());
    }
    Ok(())
}

fn publish(db: &Mutex<Connection>, state: &Path, work: &Work) -> Result<Value> {
    let request: Request = serde_json::from_value(work.input.clone())?;
    if request.target != TARGET {
        return Err(format!("release target must be {TARGET}").into());
    }
    if request.schema_version == 0
        || request.compatible_from_schemas.contains(&0)
        || request
            .host_protocol
            .as_ref()
            .is_some_and(|s| s.trim().is_empty())
        || request.migrations.iter().any(|s| s.trim().is_empty())
    {
        return Err("invalid schema version or compatibility reference".into());
    }
    let commit = work
        .commit
        .as_deref()
        .ok_or("publication requires a Git pin")?;
    let digest = {
        let db = db.lock().expect("database lock");
        evidence(
            &db,
            &request.check,
            "coordination.check.v1",
            &work.source,
            commit,
        )?;
        let digest = evidence(
            &db,
            &request.build,
            "coordination.build.v1",
            &work.source,
            commit,
        )?
        .ok_or("build receipt has no executable digest")?;
        if let Some(previous) = &request.previous_release {
            let record = manifest(&db, previous)?.ok_or("previous release is unknown")?;
            if record["manifest"]["target"] != TARGET {
                return Err("previous release target differs".into());
            }
        }
        digest
    };
    verify(&artifact(state, &digest)?, &digest)?;
    let mut body = serde_json::to_value(request)?;
    body["version"] = json!(1);
    body["source"] = json!({"repository": work.source,"commit":commit});
    body["artifact_sha256"] = json!(digest);
    let hash = Sha256::digest(serde_json::to_vec(&body)?);
    Ok(json!({"release_id":work.id,"manifest_sha256":format!("{hash:x}"),"manifest":body}))
}

fn validate(db: &Mutex<Connection>, state: &Path, work: &Work) -> Result<Value> {
    let request: Validation = serde_json::from_value(work.input.clone())?;
    let record = {
        let db = db.lock().expect("database lock");
        let record = manifest(&db, &request.release_id)?.ok_or("unknown release")?;
        let publication_job: String = db.query_row(
            "SELECT job FROM calls WHERE id=?",
            [&request.release_id],
            |r| r.get(0),
        )?;
        let validation_job: String =
            db.query_row("SELECT job FROM calls WHERE id=?", [&work.id], |r| r.get(0))?;
        if publication_job == validation_job {
            return Err("validation requires a separate release job".into());
        }
        record
    };
    let body = &record["manifest"];
    if body["source"]["repository"].as_str() != work.source.to_str() {
        return Err("release source is outside the validation job's binding".into());
    }
    let digest = body["artifact_sha256"]
        .as_str()
        .ok_or("missing artifact SHA-256")?;
    let schema = body["schema_version"]
        .as_u64()
        .ok_or("missing schema version")?;
    let staging = state.join("release-checks");
    fs::create_dir_all(&staging)?;
    let dir = staging.join(&work.id);
    fs::create_dir(&dir)?;
    let result = (|| -> Result<Value> {
        let binary = dir.join("candidate");
        fs::copy(artifact(state, digest)?, &binary)?;
        verify(&binary, digest)?;
        let log = File::create(state.join("logs").join(format!("call-{}.log", work.id)))?;
        let output = Command::new("python3")
            .args(["-I", "-c", include_str!("release_check.py")])
            .arg(&binary)
            .arg(schema.to_string())
            .current_dir(&dir)
            .env_clear()
            .env("PATH", std::env::var_os("PATH").ok_or("missing tool PATH")?)
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .stdin(Stdio::null())
            .stderr(log)
            .output()?;
        if !output.status.success() {
            return Err(format!(
                "candidate smoke check failed; see logs/call-{}.log",
                work.id
            )
            .into());
        }
        let smoke: Value = serde_json::from_slice(&output.stdout)?;
        Ok(
            json!({"release_id":request.release_id,"manifest_sha256":record["manifest_sha256"],
            "artifact_sha256":digest,"target":TARGET,"smoke":smoke}),
        )
    })();
    fs::remove_dir_all(&dir)?;
    result
}

pub fn run(db: &Mutex<Connection>, state: &Path, work: &Work) -> Result<Value> {
    match work.tool.id.as_str() {
        PUBLISH => publish(db, state, work),
        "release.validate.v1" => validate(db, state, work),
        _ => Err("unknown release operation".into()),
    }
}
