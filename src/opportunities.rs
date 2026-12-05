//! Optional, non-routing diagnostics. Only the authenticated provider broker
//! can submit; the project outbox is independent of replaceable Core datasets.
use crate::{provision_recovery, store::Result};
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    fs::{self, File, OpenOptions},
    io::Write,
    path::{Path, PathBuf},
    sync::Mutex,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

pub const TOOL: &str = "case.shared-test-tool-opportunity.v1";
pub const COMPAT_SECTION: &str = "diagnostic/shared-test-tool-opportunity";
const OUTBOX: &str = "shared-test-tool-opportunities.sqlite";
const LOG: &str = "shared-test-tool-opportunities.jsonl";

fn stage(role: &str) -> Option<&'static str> {
    match role {
        "reviewer.flow.v1" => Some("Reviewer"),
        "deployer.flow.v1" => Some("Deployer"),
        "production-deployer.flow.v1" => Some("Production-Deployer"),
        "batch-reviewer.flow.v1" => Some("Batch Reviewer"),
        "batch-test-deployer.flow.v1" => Some("Batch Test Deployer"),
        _ => None,
    }
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Note {
    check_receipt: String,
    difficulty: String,
    helper: String,
    proposed_benefit: String,
    coder_return: String,
}

fn parse(input: &Value) -> Result<Note> {
    let note: Note = serde_json::from_value(input.clone())
        .map_err(|_| "invalid opportunity fields")?;
    if note.check_receipt.is_empty() || note.check_receipt.len() > 128
        || !note.check_receipt.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
        || !matches!(note.coder_return.as_str(), "occurred" | "avoided" | "unknown")
        || [&note.difficulty, &note.helper, &note.proposed_benefit].iter().any(|s|
            s.trim().is_empty() || s.len() > 256 || s.chars().any(char::is_control))
    {
        return Err("invalid or oversized opportunity fields".into());
    }
    Ok(note)
}

/// This is an ephemeral adapter capability, not a change to any pinned role,
/// report schema, grant, job action, or stored assignment.
pub fn advertise(settings: &mut Value, enabled: bool) {
    if !enabled || settings["id"].as_str().and_then(stage).is_none() {
        return;
    }
    if let Some(tools) = settings["tools"].as_array_mut() {
        tools.push(json!({
            "id":TOOL,
            "protocol":"provider-diagnostic.v1",
            "description":"Optional diagnostic only: if a reusable test helper would have made an existing check easier, record one short generic note. Never investigate just to report, include transcripts, outputs, case-specific implementations or credentials, or change the decision. Use a check/deployment receipt you already inspected or produced. coder_return: occurred, avoided (observer impression only), or unknown. Omit freely; do not wait for delivery or cite this diagnostic as case evidence.",
            "input_schema":{"type":"object","additionalProperties":false,
                "required":["check_receipt","difficulty","helper","proposed_benefit","coder_return"],
                "properties":{"check_receipt":{"type":"string"},"difficulty":{"type":"string"},
                    "helper":{"type":"string"},"proposed_benefit":{"type":"string"},
                    "coder_return":{"type":"string"}}}
        }));
    }
    // Existing reused provider threads may predate the dynamic action. Their
    // attached case-record tool is already established; reserve a previously
    // invalid namespace as a broker-only compatibility entry point.
    if settings["tools"].as_array().is_some_and(|tools| tools.iter()
        .any(|t| t["id"] == "case.record.update.v1"))
    {
        let prior = settings["handoff"].as_str().unwrap_or("");
        settings["handoff"] = json!(format!("{prior} Optional opportunity reporting: if the new case.shared-test-tool-opportunity.v1 action is not available, use case.record.update.v1 with section diagnostic/shared-test-tool-opportunity, expected_revision 0, and content containing check_receipt (an already produced/inspected check or deployment receipt ID), difficulty, helper, proposed_benefit and coder_return (occurred, avoided as observer impression, or unknown). Use short generic single-line text, no outputs, transcripts or credentials. This is not case evidence or a decision; omit freely and never delay or weaken checks."));
    }
}

pub fn compatibility_input(input: &Value) -> Result<&Value> {
    if input.as_object().is_some_and(|o| o.len() == 3)
        && input["section"] == COMPAT_SECTION && input["expected_revision"].as_u64() == Some(0)
        && input["content"].is_object()
    {
        Ok(&input["content"])
    } else {
        Err("invalid compatibility opportunity request".into())
    }
}

fn check_tool(tool: &str) -> bool {
    matches!(tool, "case.check.v1" | "coordination.check.v1" | "coordination.preflight-build.v1"
        | "coordination.build.v1" | "release.validate.v1" | "release.check-edit.v1"
        | "maintenance.deploy.v1" | "maintenance.observe.v1"
        | "maintenance.promote.v1" | "maintenance.observe-production.v1"
        | "maintenance.batch-readiness.v1" | "maintenance.batch-prepare.v1"
        | "maintenance.batch-verify.v1" | "maintenance.batch-test-program.v1"
        | "maintenance.batch-promote.v1" | "maintenance.batch-recover.v1")
}

pub fn capture(db: &Mutex<Connection>, enabled: bool, assignment: &str, attempt: u64,
               input: &Value) -> Result<Value> {
    if !enabled {
        return Err("opportunity reporting disabled".into());
    }
    let note = parse(input)?;
    let (project, record) = {
        let db = db.lock().expect("database lock");
        if !provision_recovery::active(&db, assignment, attempt)?
            || crate::occurrences::report_only_halt(&db, assignment)?
        {
            return Err("opportunity outside active assignment".into());
        }
        let (case, principal, role, job): (String, String, String, String) = db.query_row(
            "SELECT coalesce((SELECT case_id FROM batch_case_occurrences WHERE occurrence=o.id),o.issue),
                    p.id,p.role,c.job
             FROM occurrences o JOIN calls c ON c.id=o.id JOIN assignments a ON a.invocation=o.id
             JOIN jobs j ON j.id=c.job JOIN participants p ON p.id=o.worker AND p.id=j.owner
             WHERE o.id=? AND o.report IS NULL AND c.state='running'
               AND j.receiver=p.receiver AND p.role=json_extract(a.settings,'$.id')
               AND p.role=json_extract(o.request,'$.role')",
            [assignment], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?)),
        ).optional()?.ok_or("opportunity outside assigned role")?;
        let stage = stage(&role).ok_or("opportunity outside assigned role")?;
        // Require a check produced by this assignment or inspected through its
        // normal receipt-authority boundary. Never accept a naked foreign ID.
        let (tool, state, passed): (String, String, Option<bool>) = db.query_row(
            "SELECT c.tool,c.state,CASE WHEN json_type(c.result,'$.passed') IN ('true','false')
                 THEN json_extract(c.result,'$.passed') END FROM calls c WHERE c.id=?2
             AND c.state IN ('succeeded','failed','interrupted','cancelled','expired')
             AND EXISTS(SELECT 1 FROM assignment_calls a JOIN calls e ON e.id=a.invocation
                WHERE a.assignment=?1 AND (e.id=c.id OR (e.tool='receipt.inspect.v1'
                    AND e.state='succeeded' AND json_extract(e.result,'$.id')=c.id)))",
            params![assignment,note.check_receipt], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?)),
        ).optional()?.ok_or("check receipt not produced or inspected in this assignment")?;
        if !check_tool(&tool) {
            return Err("opportunity requires a check or deployment receipt".into());
        }
        let pins = crate::jobs::lookup(&db, &job)?.ok_or("missing job pin")?.source_commits;
        let project: String = db.query_row("SELECT path FROM workspace", [], |r| r.get(0))?;
        let utc: String = db.query_row("SELECT strftime('%Y-%m-%dT%H:%M:%fZ','now')", [], |r| r.get(0))?;
        // Same normalized observation in the same assignment is one record,
        // even after provider replay with a different call or attempt ID.
        let id = format!("{:x}", Sha256::digest(serde_json::to_vec(&json!([assignment,&note]))?));
        let record = json!({"schema":"ascin.shared-test-tool-opportunity.v1","id":id,
            "utc":utc,"case":case,"job":job,"assignment":assignment,"principal":principal,
            "role":role,"stage":stage,"source_pin":pins,
            "check":{"receipt":note.check_receipt,"tool":tool,"state":state,"passed":passed},
            "difficulty":note.difficulty,"helper":note.helper,"proposed_benefit":note.proposed_benefit,
            "coder_return_observation":note.coder_return});
        (PathBuf::from(project), record)
    };
    // No Core DB lock across filesystem I/O. Failure is local to this optional
    // call; no completion receipt, decision or queued work is created.
    enqueue(&project, &record).map_err(|_| "opportunity storage unavailable")?;
    Ok(json!({"state":"succeeded","result":{"accepted":true,"opportunity":record["id"],
        "delivery":"asynchronous"}}))
}

fn private_file(path: &Path, exclusive: bool) -> std::io::Result<File> {
    let mut options = OpenOptions::new();
    options.write(true).create(!exclusive).create_new(exclusive);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    options.open(path)
}

fn open(project: &Path) -> Result<Connection> {
    let directory = project.join(".ascin");
    fs::create_dir_all(&directory)?;
    let path = directory.join(OUTBOX);
    private_file(&path, false)?;
    let db = Connection::open(path)?;
    db.busy_timeout(Duration::from_millis(500))?;
    db.execute_batch("PRAGMA synchronous=FULL;
        CREATE TABLE IF NOT EXISTS observations(
            id TEXT PRIMARY KEY, record TEXT NOT NULL, delivered INTEGER NOT NULL DEFAULT 0);")?;
    File::open(&directory)?.sync_all()?;
    File::open(project)?.sync_all()?;
    Ok(db)
}

fn enqueue(project: &Path, record: &Value) -> Result<()> {
    let db = open(project)?;
    db.execute("INSERT OR IGNORE INTO observations(id,record) VALUES(?,?)",
        params![record["id"].as_str(),record.to_string()])?;
    Ok(())
}

/// A project-wide SQLite write transaction serializes publishers (also across
/// hubs). Stage a complete replacement containing the unchanged prior bytes and
/// new JSON lines; rename and sync before marking rows delivered. On a crash
/// after rename, the next pass finds the already published IDs and marks them
/// without duplicating the lines. On failure, every pending row stays durable.
fn flush(project: &Path) -> Result<()> {
    let mut db = open(project)?;
    let tx = db.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
    let pending = {
        let mut stmt = tx.prepare("SELECT id,record FROM observations WHERE delivered=0 ORDER BY rowid LIMIT 32")?;
        let rows = stmt.query_map([], |r| Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?)))?;
        rows.collect::<rusqlite::Result<Vec<_>>>()?
    };
    if pending.is_empty() {
        return Ok(());
    }
    let directory = project.join(".ascin").join("logs");
    fs::create_dir_all(&directory)?;
    let log = directory.join(LOG);
    let mut bytes = match fs::read_to_string(&log) {
        Ok(content) => content,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => String::new(),
        Err(error) => return Err(error.into()),
    };
    if !bytes.is_empty() && !bytes.ends_with('\n') {
        return Err("incomplete opportunity log".into());
    }
    let mut published = BTreeMap::new();
    for line in bytes.lines() {
        let value: Value = serde_json::from_str(line)?;
        let id = value["id"].as_str().ok_or("missing opportunity ID")?.to_owned();
        if published.insert(id, value).is_some() {
            return Err("duplicate opportunity ID in log".into());
        }
    }
    let original = bytes.len();
    for (id, record) in &pending {
        if let Some(value) = published.get(id) {
            if *value != serde_json::from_str::<Value>(record)? {
                return Err("opportunity log identity conflict".into());
            }
        } else {
            bytes.push_str(record);
            bytes.push('\n');
        }
    }
    if bytes.len() != original {
        let stamp = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
        let staged = directory.join(format!(".{LOG}-{}-{stamp}", std::process::id()));
        let result = (|| -> Result<()> {
            let mut file = private_file(&staged, true)?;
            file.write_all(bytes.as_bytes())?;
            file.sync_all()?;
            fs::rename(&staged, &log)?;
            Ok(())
        })();
        if result.is_err() {
            let _ = fs::remove_file(&staged);
        }
        result?;
    }
    File::open(&directory)?.sync_all()?;
    File::open(project.join(".ascin"))?.sync_all()?;
    for (id, _) in &pending {
        tx.execute("UPDATE observations SET delivered=1 WHERE id=?", [id])?;
    }
    tx.commit()?;
    Ok(())
}

pub fn run(project: PathBuf) {
    loop {
        // Also drain previously accepted notes after reporting is disabled.
        // Do not initialize a new store merely because a service starts.
        if project.join(".ascin").join(OUTBOX).exists() && flush(&project).is_err() {
            eprintln!("shared-test-tool opportunity delivery pending; retry in 5 seconds");
        }
        std::thread::sleep(Duration::from_secs(5));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn optional_capability_and_bounded_input() -> Result<()> {
        let mut settings = json!({"id":"reviewer.flow.v1","tools":[]});
        advertise(&mut settings, false);
        assert_eq!(settings["tools"], json!([]));
        advertise(&mut settings, true);
        assert_eq!(settings["tools"][0]["id"], TOOL);
        assert_eq!(settings["tools"][0]["protocol"], "provider-diagnostic.v1");
        let mut deployer = json!({"id":"deployer.flow.v1","handoff":"normal",
            "tools":[{"id":"case.record.update.v1"}]});
        advertise(&mut deployer, true);
        assert!(deployer["handoff"].as_str().unwrap().contains(COMPAT_SECTION));
        let packet = json!({"section":COMPAT_SECTION,"expected_revision":0,"content":{}});
        assert_eq!(compatibility_input(&packet)?, &json!({}));
        let mut settings = json!({"id":"coder.flow.v1","tools":[]});
        advertise(&mut settings, true);
        assert_eq!(settings["tools"], json!([]));
        let mut note = json!({"check_receipt":"agent-123","difficulty":"hard to compare",
            "helper":"compare check results","proposed_benefit":"simpler verification","coder_return":"unknown"});
        assert!(parse(&note).is_ok());
        note["principal"] = json!("spoofed");
        assert!(parse(&note).is_err());
        note.as_object_mut().unwrap().remove("principal");
        note["difficulty"] = json!("x".repeat(257));
        assert!(parse(&note).is_err());
        Ok(())
    }

    #[test]
    fn durable_outbox_retries_and_deduplicates() -> Result<()> {
        let root = std::env::temp_dir().join(format!("ascin-opportunity-test-{}-{}",
            std::process::id(), SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos()));
        fs::create_dir_all(root.join(".ascin"))?;
        let a = json!({"id":"a","helper":"generic"});
        let b = json!({"id":"b","helper":"generic"});
        enqueue(&root,&a)?;
        std::thread::scope(|scope| -> Result<()> {
            let retry = scope.spawn(|| enqueue(&root,&a));
            let distinct = scope.spawn(|| enqueue(&root,&b));
            retry.join().unwrap()?;
            distinct.join().unwrap()?;
            Ok(())
        })?;
        fs::write(root.join(".ascin/logs"), b"unavailable")?;
        assert!(flush(&root).is_err());
        fs::remove_file(root.join(".ascin/logs"))?;
        flush(&root)?;
        // Simulate loss of delivered acknowledgement after successful rename.
        open(&root)?.execute("UPDATE observations SET delivered=0", [])?;
        flush(&root)?;
        let content = fs::read_to_string(root.join(".ascin/logs").join(LOG))?;
        let rows = content.lines().map(serde_json::from_str).collect::<serde_json::Result<Vec<Value>>>()?;
        assert_eq!(rows, vec![a,b]);
        fs::remove_dir_all(root)?;
        Ok(())
    }
}
