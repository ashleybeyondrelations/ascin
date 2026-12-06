use crate::store::{Result, Tool, Work};
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    fs::{self, OpenOptions},
    io::Write,
    path::{Path, PathBuf},
    process::{Command, Stdio},
    sync::Mutex,
};

pub const EXECUTION: &str = "git-python.v1";
pub const MANAGEMENT: &str = "tool-revision.v1";

#[derive(Debug, Serialize)]
pub struct Pin {
    pub revision: String,
    pub commit: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Echo {
    text: String,
    #[serde(default)]
    hold_ms: u32,
}

pub fn valid_input(input: &Value) -> bool {
    serde_json::from_value::<Echo>(input.clone())
        .is_ok_and(|echo| echo.text.chars().count() <= 4096 && echo.hold_ms <= 15000)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Publish {
    tool: String,
    candidate: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Validate {
    revision: String,
    expected_revision: u32,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Activate {
    revision: String,
    expected_generation: i64,
    signature: String,
}

#[derive(Serialize)]
pub(crate) struct Revision {
    pub id: String,
    pub tool: String,
    pub repository: PathBuf,
    pub commit: String,
    pub candidate: String,
}

pub(crate) fn implementation(db: &Connection, id: &str) -> Result<Option<Revision>> {
    Ok(db
        .query_row(
            "SELECT r.id,r.tool,r.repository,r.commit_id,r.candidate
        FROM tool_revisions r JOIN calls c ON c.id=r.id
        WHERE r.id=? AND c.state='succeeded'",
            [id],
            |r| {
                Ok(Revision {
                    id: r.get(0)?,
                    tool: r.get(1)?,
                    repository: PathBuf::from(r.get::<_, String>(2)?),
                    commit: r.get(3)?,
                    candidate: r.get(4)?,
                })
            },
        )
        .optional()?)
}

pub fn lookup(db: &Connection, id: &str) -> Result<Option<Value>> {
    let Some(revision) = implementation(db, id)? else {
        return Ok(None);
    };
    let mut stmt = db.prepare(
        "SELECT c.id FROM tool_revision_validations v JOIN calls c ON c.id=v.invocation
                           WHERE v.revision=? AND c.state='succeeded' ORDER BY c.rowid",
    )?;
    let validations = stmt
        .query_map([id], |r| r.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(Some(
        json!({"implementation":revision,"validations":validations}),
    ))
}

pub fn bindings(db: &Connection, receiver: &str) -> Result<Vec<Value>> {
    let mut stmt=db.prepare("SELECT b.tool,b.revision,b.generation,b.activation,r.commit_id
        FROM tool_bindings b JOIN tool_revisions r ON r.id=b.revision WHERE receiver=? ORDER BY b.tool")?;
    let rows=stmt.query_map([receiver],|r|Ok(json!({
        "tool":r.get::<_,String>(0)?,"revision":r.get::<_,String>(1)?,"generation":r.get::<_,i64>(2)?,
        "activation":r.get::<_,String>(3)?,"commit":r.get::<_,String>(4)?
    })))?;
    Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
}

pub(crate) fn recipe(db: &Connection, tool: &str) -> Result<Tool> {
    let raw: String = db
        .query_row("SELECT definition FROM tools WHERE id=?", [tool], |r| {
            r.get(0)
        })
        .optional()?
        .ok_or("unknown tool contract")?;
    let definition: Tool = serde_json::from_str(&raw)?;
    if definition.protocol.as_deref() != Some(EXECUTION) {
        return Err("tool contract does not support revision rollout".into());
    }
    Ok(definition)
}

pub(crate) fn completed(db: &Connection, id: &str, result: &Value) -> Result<()> {
    db.execute(
        "UPDATE calls SET state='succeeded', result=? WHERE id=? AND state='running'",
        params![result.to_string(), id],
    )?;
    Ok(())
}

fn publish(db: &Mutex<Connection>, work: &Work) -> Result<()> {
    let input: Publish = serde_json::from_value(work.input.clone())?;
    let mut connection = db.lock().expect("database lock");
    let tx = connection.transaction()?;
    let definition = recipe(&tx, &input.tool)?;
    let job: String = tx.query_row("SELECT job FROM calls WHERE id=?", [&work.id], |r| r.get(0))?;
    if definition.output_schema.is_none()
        && tx.query_row(
            "SELECT owner IS NOT NULL FROM jobs WHERE id=?",
            [&job],
            |r| r.get::<_, bool>(0),
        )?
    {
        return Err("participant publication requires an isolated runtime contract".into());
    }
    if !crate::capabilities::accessible(&tx, &job, &input.candidate)? {
        return Err("candidate outside job authority".into());
    }
    let commit = tx
        .query_row(
            "SELECT json_extract(c.result,'$.commit') FROM calls c
         JOIN job_tool_sources s ON s.job=c.job AND s.tool=c.tool
         WHERE c.id=?1 AND c.tool IN ('source.apply.v1','case.publish.v1') AND c.state='succeeded' AND s.path=?2",
            params![input.candidate, work.source.to_str()],
            |r| r.get(0),
        )
        .optional()?;
    let commit: String = if let Some(commit) = commit {
        commit
    } else if definition.id.starts_with("utility.") {
        let case: String = tx.query_row(
            "SELECT o.issue FROM assignment_calls a JOIN occurrences o ON o.id=a.assignment
             JOIN call_sources s ON s.id=a.invocation WHERE a.invocation=? AND s.path=?",
            params![input.candidate, work.source.to_str()], |row| row.get(0))?;
        let proposal = crate::production_batch::reviewed_utility(&tx, &case)?
            .ok_or("utility requires an independently reviewed proposal")?;
        let contract = &proposal["definition"];
        let normalize = |schema: &Value| -> Result<Value> {
            Ok(serde_json::to_value(serde_json::from_value::<crate::schema::Schema>(schema.clone())?)?)
        };
        if proposal["check_receipt"] != input.candidate
            || contract["id"] != definition.id
            || contract["entry"] != definition.args[1]
            || contract["description"] != definition.description
            || normalize(&contract["input_schema"])? != serde_json::to_value(&definition.input_schema)?
            || normalize(&contract["output_schema"])? != serde_json::to_value(&definition.output_schema)?
        {
            return Err("registered utility differs from its reviewed proposal".into());
        }
        proposal["commit"].as_str().ok_or("utility review has no commit")?.to_owned()
    } else {
        return Err("publication requires a successful source proposal in this repository".into());
    };
    if definition.output_schema.is_some() {
        let entry = format!("{}:{}", commit, definition.args[1]);
        if crate::git::run(&work.source, &["cat-file", "-t", &entry])? != "blob"
            || !crate::git::run(
                &work.source,
                &["ls-tree", &commit, "--", &definition.args[1]],
            )?
            .starts_with("100644 blob ")
                && !crate::git::run(
                    &work.source,
                    &["ls-tree", &commit, "--", &definition.args[1]],
                )?
                .starts_with("100755 blob ")
        {
            return Err("missing regular Python entry at candidate commit".into());
        }
    }
    // Source Apply has already retained this commit in the enrolled repository.
    tx.execute(
        "INSERT INTO tool_revisions VALUES (?,?,?,?,?)",
        params![
            work.id,
            input.tool,
            work.source.to_str(),
            commit,
            input.candidate
        ],
    )?;
    completed(
        &tx,
        &work.id,
        &json!({"revision":work.id,"tool":input.tool,"commit":commit,"candidate":input.candidate}),
    )?;
    tx.commit()?;
    Ok(())
}

pub(crate) fn checked_revision(db: &Connection, id: &str, work: &Work) -> Result<Revision> {
    crate::retirement::available(db, id)?;
    let revision = implementation(db, id)?.ok_or("unknown published implementation")?;
    if revision.repository != work.source {
        return Err("implementation is outside this job's repository".into());
    }
    Ok(revision)
}

fn validate(db: &Mutex<Connection>, state: &Path, work: &Work) -> Result<()> {
    let input: Validate = serde_json::from_value(work.input.clone())?;
    let (revision, tool) = {
        let db = db.lock().expect("database lock");
        let revision = checked_revision(&db, &input.revision, work)?;
        let same: bool = db.query_row(
            "SELECT p.job=v.job FROM calls p,calls v WHERE p.id=? AND v.id=?",
            params![input.revision, work.id],
            |r| r.get(0),
        )?;
        if same {
            return Err("validation requires a separate tool release job".into());
        }
        if matches!(
            revision.tool.as_str(),
            crate::tool_sets::PRODUCER | crate::tool_sets::CONSUMER
        ) {
            return Err(
                "pipeline implementations must be validated and activated as a tool set".into(),
            );
        }
        let tool = recipe(&db, &revision.tool)?;
        if tool.output_schema.is_some() {
            return Err("registered tool requires its enrolled owner check".into());
        }
        (revision, tool)
    };
    let (_, outcome) = crate::worker::execute_worktree(
        state,
        revision.repository,
        Some(revision.commit),
        &work.id,
        tool,
        json!({"text":"revision-validation"}),
    )?;
    let expected = json!({"text":"revision-validation","revision":input.expected_revision});
    if outcome.as_ref() != Some(&expected) {
        return Err("implementation did not return the expected probe result".into());
    }
    let mut connection = db.lock().expect("database lock");
    let tx = connection.transaction()?;
    tx.execute(
        "INSERT INTO tool_revision_validations VALUES (?,?)",
        params![work.id, input.revision],
    )?;
    completed(
        &tx,
        &work.id,
        &json!({"revision":input.revision,"probe":expected}),
    )?;
    tx.commit()?;
    Ok(())
}

fn approval_key() -> Option<PathBuf> {
    if let Some(key) = std::env::var_os("ASCIN_TOOL_APPROVAL_KEY") {
        return Some(key.into());
    }
    let key = PathBuf::from(std::env::var_os("ASCIN_HOST_ROOT")?)
        .join("flow/utility-enrollment/approval.pub");
    key.is_file().then_some(key)
}

pub(crate) fn approval_fingerprint() -> Option<String> {
    let key = fs::read(approval_key()?).ok()?;
    Some(format!("{:x}", Sha256::digest(key)))
}

pub(crate) fn authorize(state: &Path, id: &str, approval: &Value, hex: &str) -> Result<String> {
    if hex.len() != 128 || !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err("expected a detached Ed25519 signature as 128 hex characters".into());
    }
    let signature = (0..128)
        .step_by(2)
        .map(|i| u8::from_str_radix(&hex[i..i + 2], 16))
        .collect::<std::result::Result<Vec<_>, _>>()?;
    let key = approval_key().ok_or("tool rollout approval key is not enrolled")?;
    let directory = state.join("tool-approvals");
    fs::create_dir_all(&directory)?;
    // Temporary verification files belong to this invocation only. Use create_new for each file.
    let request = directory.join(format!("request-{id}.json"));
    let detached = directory.join(format!("signature-{id}"));
    let write = |path: &Path, data: &[u8]| -> std::io::Result<()> {
        OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(path)?
            .write_all(data)
    };
    write(&request, &serde_json::to_vec(approval)?)?;
    let outcome = (|| -> Result<String> {
        write(&detached, &signature)?;
        let result = Command::new("openssl")
            .args(["pkeyutl", "-verify", "-pubin", "-inkey"])
            .arg(&key)
            .args(["-rawin", "-in"])
            .arg(&request)
            .arg("-sigfile")
            .arg(&detached)
            .stdin(Stdio::null())
            .output()?;
        if !result.status.success() {
            return Err("tool rollout approval signature is invalid".into());
        }
        Ok(format!("{:x}", Sha256::digest(fs::read(key)?)))
    })();
    let _ = fs::remove_file(request);
    let _ = fs::remove_file(detached);
    outcome
}

fn activate(db: &Mutex<Connection>, state: &Path, work: &Work) -> Result<()> {
    let input: Activate = serde_json::from_value(work.input.clone())?;
    if input.expected_generation < 0 || input.expected_generation == i64::MAX {
        return Err("invalid expected binding generation".into());
    }
    let (revision, receiver) = {
        let db = db.lock().expect("database lock");
        let revision = checked_revision(&db, &input.revision, work)?;
        if matches!(
            revision.tool.as_str(),
            crate::tool_sets::PRODUCER | crate::tool_sets::CONSUMER
        ) {
            return Err(
                "pipeline implementations must be validated and activated as a tool set".into(),
            );
        }
        let receiver: String = db.query_row(
            "SELECT j.receiver FROM calls c JOIN jobs j ON j.id=c.job WHERE c.id=?",
            [&work.id],
            |r| r.get(0),
        )?;
        (revision, receiver)
    };
    let approval = json!({"action":"tool.activate.v1","invocation":work.id,"receiver":receiver,
        "tool":revision.tool,"revision":revision.id,"commit":revision.commit,"expected_generation":input.expected_generation});
    let signer = authorize(state, &work.id, &approval, &input.signature)?;
    let mut connection = db.lock().expect("database lock");
    let tx = connection.transaction()?;
    if tx.query_row("SELECT EXISTS(SELECT 1 FROM (SELECT receiver,composition FROM composition_bindings UNION ALL SELECT receiver,composition FROM composition_intents) b JOIN composition_members m USING(composition) WHERE b.receiver=? AND m.tool=?)",params![receiver,revision.tool],|r|r.get::<_,bool>(0))? {return Err("tool is selected through its tool set".into());}
    let current: Option<(String, i64)> = tx
        .query_row(
            "SELECT revision,generation FROM tool_bindings WHERE receiver=? AND tool=?",
            params![receiver, revision.tool],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    let current_generation = match &current {
        Some((_, generation)) => *generation,
        None => tx
            .query_row(
                "SELECT generation FROM removed_bindings WHERE receiver=? AND tool=?",
                params![receiver, revision.tool],
                |r| r.get(0),
            )
            .optional()?
            .unwrap_or(0),
    };
    if current_generation != input.expected_generation {
        return Err("stale tool binding generation".into());
    }
    let validated: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM tool_revision_validations v JOIN calls c ON c.id=v.invocation
        WHERE v.revision=? AND c.state='succeeded')",
        [&revision.id],
        |r| r.get(0),
    )?;
    if !validated {
        return Err("published implementation has no successful validation".into());
    }
    let generation = input.expected_generation + 1;
    tx.execute(
        "INSERT INTO tool_bindings VALUES (?,?,?,?,?) ON CONFLICT(receiver,tool)
            DO UPDATE SET revision=excluded.revision,generation=excluded.generation,activation=excluded.activation",
        params![receiver,revision.tool,revision.id,generation,work.id])?;
    completed(
        &tx,
        &work.id,
        &json!({"receiver":receiver,"tool":revision.tool,"revision":revision.id,"commit":revision.commit,
        "previous_revision":current.map(|(id,_)|id),"generation":generation,"signer_sha256":signer}),
    )?;
    tx.commit()?;
    Ok(())
}

pub fn run(db: &Mutex<Connection>, state: &Path, work: &Work) -> Result<()> {
    match work.tool.id.as_str() {
        crate::project_utilities::REHEARSE | crate::project_utilities::STATUS => crate::project_utilities::run(db, state, work),
        "release.stage.v1" => crate::staging::stage(db, state, work),
        "release.deliver.v1" => crate::staging::deliver(db, state, work),
        "scratch.write.v1" | "scratch.read.v1" | "scratch.clear.v1" => {
            crate::contexts::scratch(db, state, work)
        }
        "case.record.read.v1" | "case.record.update.v1" | crate::case_records::ASSIGNMENT_CONTEXT => {
            crate::case_records::run(db, state, work)
        }
        "case.report.v1" => crate::occurrences::report(db, work),
        "case.route.v1" => crate::occurrences::route(db, work),
        "case.check.v1" | "case.publish.v1" => crate::case_check::run(db, state, work),
        "artifact.read.v1" => crate::artifacts::get(db, state, work),
        "artifact.put.v1" => crate::artifacts::put(db, state, work),
        "tool.define.v1" => crate::capabilities::define(db, work),
        "tool.check.v1" => crate::capabilities::check(db, state, work),
        "source.query.v1" => crate::source_sets::read_local(db, work),
        "registry.register.v1" => crate::registry_tool::run(db, work),
        "job.open.v1" | "receipt.inspect.v1" => crate::contexts::run(db, work),
        "receipt.share.v1" => crate::capabilities::share(db, work),
        "tool.publish.v1" => publish(db, work),
        "tool.validate.v1" => validate(db, state, work),
        "tool.activate.v1" => activate(db, state, work),
        "release.retire-tool.v1" => crate::retirement::retire(db, state, work),
        _ => Err("unknown tool revision operation".into()),
    }
}
