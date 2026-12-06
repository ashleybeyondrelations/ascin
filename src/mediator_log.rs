//! Operator diagnostic, not a routing authority. The outbox is committed with
//! the observation; file export and view generation run independently.
use crate::{internal, participants::{forbidden, Actor}, store::Result, HttpError, Hub};
use axum::{extract::{Path, State}, http::StatusCode, Extension, Json};
use rusqlite::{params, Connection, OptionalExtension};
use serde::Deserialize;
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    fs::{self, File, OpenOptions},
    io::{self, Write},
    path::Path as FsPath,
    thread,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

fn mediator(role: &str) -> bool {
    matches!(role, "mediator.flow.v1" | crate::production_batch::MIGRATION_MEDIATOR)
}

static STARTED_MS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

pub fn initialize() {
    STARTED_MS.store(ms(),std::sync::atomic::Ordering::Relaxed);
}

fn ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_millis() as u64
}

// Only operational excerpts from the existing report/diagnostic fields; do not
// copy instructions, transcripts, tool results, owner credentials or test output.
fn excerpt(value: &Value) -> Value {
    let Some(s) = value.as_str() else { return Value::Null; };
    let compact = s.split_whitespace().collect::<Vec<_>>().join(" ");
    if compact.is_empty() { return Value::Null; }
    let lower = compact.to_ascii_lowercase();
    if ["authorization:", "bearer ", "password=", "password:", "api_key",
        "access_token", "private key", "secret=", "credential="].iter().any(|marker| lower.contains(*marker)) {
        return json!("[operational excerpt omitted; see authorized receipt]");
    }
    json!(compact.chars().take(512).collect::<String>())
}

fn rationale(detail: &Value) -> Value {
    let Some(raw) = detail.as_str() else { return Value::Null; };
    if let Ok(parsed) = serde_json::from_str::<Value>(raw) {
        if parsed.is_object() {
            for key in ["reason", "finding", "diagnostic", "question", "work"] {
                if parsed[key].is_string() { return excerpt(&parsed[key]); }
            }
            return excerpt(&parsed["blocker"]["prerequisite"]);
        }
        return Value::Null;
    }
    excerpt(detail)
}

fn route(proposal: &Value) -> Value {
    if !proposal.is_object() { return Value::Null; }
    let steps = proposal["steps"].as_array().map(|items| items.iter().take(16)
        .map(|item| excerpt(&item["stage"])).collect::<Vec<_>>());
    let result = json!({
        "action":excerpt(&proposal["action"]),
        "next_stage":excerpt(&proposal["next_stage"]),
        "return_stage":excerpt(&proposal["return_stage"]),
        "resume_stage":excerpt(&proposal["resume_stage"]),
        "steps":steps,
    });
    if result.as_object().is_some_and(|fields| fields.values().all(Value::is_null)) {
        Value::Null
    } else { result }
}

fn entry(db: &Connection, assignment: &str) -> Result<Option<Value>> {
    let raw: Option<String> = db.query_row(
        "SELECT json_object('issue',o.issue,'job',c.job,'assignment',o.id,'parent',o.parent,
         'role',json_extract(o.request,'$.role'),'principal',o.worker,'dispatcher',o.dispatcher,
         'definition',o.definition,'assignment_state',c.state,'diagnostic',c.detail,
         'instructions',json_extract(o.request,'$.instructions'),
         'batch_context',CASE WHEN json_extract(o.request,'$.role')='batch-migration-mediator.flow.v1'
             THEN json_extract(o.request,'$.individual_context') END,
         'report_receipt',o.report,'report',CASE WHEN r.state='succeeded' THEN json(r.result) END,
         'prior_detail',coalesce(json_extract(pr.result,'$.detail'),p.detail,i.detail),
         'prior_role',json_extract(po.request,'$.role'),
         'origin_job',i.job,
         'usage',(SELECT json_object('seconds',seconds,'tokens',tokens)
                  FROM assignment_usage WHERE assignment=o.id))
         FROM occurrences o JOIN calls c ON c.id=o.id JOIN calls i ON i.id=o.issue
         LEFT JOIN calls r ON r.id=o.report LEFT JOIN occurrences po ON po.id=o.parent
         LEFT JOIN calls pr ON pr.id=po.report LEFT JOIN calls p ON p.id=o.parent
         WHERE o.id=?", [assignment], |row| row.get(0)).optional()?;
    let Some(raw) = raw else { return Ok(None); };
    let mut value: Value = serde_json::from_str(&raw)?;
    if !value["role"].as_str().is_some_and(mediator) { return Ok(None); }
    let instructions = value.as_object_mut().unwrap().remove("instructions").unwrap_or_default();
    let batch_context = value.as_object_mut().unwrap().remove("batch_context");
    let context = batch_context.and_then(|value| {
        if value.is_object() { Some(value) }
        else { value.as_str().and_then(|s| serde_json::from_str::<Value>(s).ok()) }
    }).or_else(|| instructions.as_str().and_then(|s| serde_json::from_str::<Value>(s).ok()));
    value["batch"] = context.as_ref().map(|c| c["batch"].clone()).unwrap_or_default();
    value["stage_before"] = context.as_ref().and_then(|c| c["stage"].as_str())
        .map(|s| json!(s)).unwrap_or_else(|| value["role"].clone());
    value["source_pin"] = crate::jobs::lookup(db, value["job"].as_str().unwrap_or(""))?
        .map(|job| json!(job.source_commits)).unwrap_or_default();
    Ok(Some(value))
}

fn insert(db: &Connection, base: &Value, phase: &str, fields: Value) -> Result<()> {
    let assignment = base["assignment"].as_str().ok_or("missing mediation assignment")?;
    let id = format!("{assignment}:{phase}");
    let mut value = json!({
        "schema":"ascin.mediator-decision-log.v1","id":id,"event":phase,"utc_ms":ms(),
        "assignment":assignment,"issue":base["issue"],"job":base["job"],
        "origin_job":base["origin_job"],"batch":base["batch"],"role":base["role"],
        "principal":base["principal"],"dispatcher":base["dispatcher"],"definition":base["definition"],
        "source_pin":base["source_pin"],"parent_receipt":base["parent"],
        "stage_before":base["stage_before"],"blocked_stage":base["prior_role"],
        "blocked_reason":rationale(&base["prior_detail"]),
        "usage":if base["usage"].is_null() { json!("unavailable") } else { base["usage"].clone() },
        "report_receipt":base["report_receipt"],
        "decision":base["report"]["outcome"],"reason":rationale(&base["report"]["detail"]),
        "evidence":base["report"]["evidence"],"requested_route":route(&base["report"]["detail"].as_str()
            .and_then(|s| serde_json::from_str::<Value>(s).ok()).unwrap_or_default()),
    });
    if !base["report"].is_null() {
    if let Some(report) = base["report_receipt"].as_str() {
        // The registered routing action is authoritative when present. Keep its
        // receipt and restricted routing fields, not its full result.
        let proposal: Option<(String,String)> = db.query_row(
            "SELECT c.id,json_extract(c.result,'$.proposal')
             FROM calls r JOIN json_each(r.result,'$.evidence') e JOIN calls c ON c.id=e.value
             WHERE r.id=? AND c.tool='case.route.v1' AND c.state='succeeded'
             ORDER BY c.rowid DESC LIMIT 1", [report], |r| Ok((r.get(0)?,r.get(1)?))).optional()?;
        if let Some((receipt, raw)) = proposal {
            let proposal: Value = serde_json::from_str(&raw)?;
            value["requested_route"] = route(&proposal);
            value["route_receipt"] = json!(receipt);
            if proposal["reason"].is_string() { value["reason"] = excerpt(&proposal["reason"]); }
        }
    }
    }
    if let Some(fields) = fields.as_object() {
        value.as_object_mut().unwrap().extend(fields.clone());
    }
    db.execute("INSERT OR IGNORE INTO mediator_log_events(id,assignment,phase,body)
        VALUES(?,?,?,?)", params![id,assignment,phase,value.to_string()])?;
    Ok(())
}

fn best_effort(action: impl FnOnce() -> Result<()>) {
    if let Err(error) = action() {
        eprintln!("Mediator decision log observation pending: {error}");
    }
}

pub fn observe_admission(db: &Connection, assignment: &str, status: &str) {
    best_effort(|| {
        if let Some(base) = entry(db, assignment)? {
            insert(db, &base, "entry", json!({"status":status}))?;
            if !base["report"].is_null() {
                insert(db, &base, "reported", json!({"status":"reported"}))?;
            }
        }
        Ok(())
    });
}

// Core's batch state machine has the authoritative applied stage. A report
// which fails its evidence checks does not become an applied correction.
pub fn batch_progress(db: &Connection, assignment: &str, batch: &Value) {
    best_effort(|| {
        let Some(mut base) = entry(db, assignment)? else { return Ok(()); };
        base["batch"] = batch["id"].clone();
        let detail = batch["detail"].as_str().unwrap_or("");
        let planning = batch["proof"]["planning_history"].as_array().and_then(|history|
            history.iter().find(|entry| entry["mediation"]["occurrence"] == assignment));
        if let Some(entry) = planning {
            return insert(db,&base,"applied",json!({"status":"applied","batch_revision":batch["request"]["revision"],
                "stage_before":entry["hold"]["binding"]["stage"],"stage_after":batch["stage"],
                "blocked_receipt":entry["hold"]["prior"],"blocked_report":entry["hold"]["report"],
                "blocked_stage":entry["hold"]["binding"]["stage"],
                "owner_receipt":if entry["mediation"]["owner_decision"].is_string() {json!(assignment)} else {Value::Null},
                "diagnostic":excerpt(&batch["detail"])}));
        }
        if batch["proof"]["planning_hold"].is_object() {
            let hold=&batch["proof"]["planning_hold"];
            if detail == "Planning mediation requires an owner decision" {
                return insert(db,&base,"owner-pending",json!({"status":"owner-pending",
                    "batch_revision":batch["request"]["revision"],"stage_before":hold["binding"]["stage"],
                    "stage_after":batch["stage"],"blocked_receipt":hold["prior"],
                    "blocked_report":hold["report"],"blocked_stage":hold["binding"]["stage"],
                    "diagnostic":excerpt(&batch["detail"])}));
            }
            if batch["stage"] != "rejected" { return Ok(()); }
        }
        let status = if batch["proof"]["migration_mediation"]["occurrence"] == assignment {
            "applied"
        } else if batch["stage"] == "rejected" {
            "rejected"
        } else if detail == "Migration requires an owner decision" {
            "owner-pending"
        } else { return Ok(()); };
        insert(db, &base, status, json!({
            "status":status,"batch_revision":batch["request"]["revision"],
            "stage_before":"planning-migration-support","stage_after":batch["stage"],
            "diagnostic":excerpt(&batch["detail"]),"blocked_receipt":batch["proof"]["migration_hold"]["prior"],
            "blocked_stage":batch["proof"]["migration_hold"]["step"],
            "blocked_report":batch["proof"]["migration_hold"]["report"],
            "owner_receipt":if batch["proof"]["migration_mediation"]["owner_decision"].is_string() {
                json!(assignment) } else { Value::Null },
        }))
    });
}

pub fn member_retry(db: &Connection, assignment: &str, batch: &Value, issue: &str, request: &str) {
    best_effort(|| {
        let Some(mut base) = entry(db, assignment)? else { return Ok(()); };
        base["batch"] = batch["id"].clone();
        insert(db, &base, "applied", json!({
            "status":"applied","batch_revision":batch["request"]["revision"],
            "stage_before":"AcceptProduction","stage_after":"AcceptProduction",
            "retry_request":request,"next_assignment":batch["proof"]["acceptance_retries"][issue]["occurrence"],
            "diagnostic":"Production acceptance retry admitted",
        }))
    });
}

pub async fn settings(State(hub): State<Hub>, Extension(actor): Extension<Actor>)
    -> std::result::Result<Json<Value>, HttpError>
{
    if !matches!(actor, Actor::Operator) && !matches!(actor, Actor::Participant(ref p) if p == "flow-route") {
        return Err(forbidden());
    }
    Ok(Json(json!({"enabled":hub.settings.mediator_decision_logging,"applies_on":"service-restart"})))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FlowEvent {
    phase: String,
    status: String,
    stage_before: Option<String>,
    stage_after: Option<String>,
    state_after: Option<String>,
    diagnostic: Option<String>,
    blocked_stage: Option<String>,
    blocked_reason: Option<String>,
    utc_ms: u64,
}

// Only Flow's dispatcher may describe its own already admitted occurrence.
// No evidence access, agent-action grant, route change, or path is exposed.
pub async fn flow_event(State(hub): State<Hub>, Extension(actor): Extension<Actor>,
    Path(id): Path<String>, Json(event): Json<FlowEvent>) -> std::result::Result<StatusCode,HttpError>
{
    let db = hub.db.lock().unwrap();
    let base = match entry(&db,&id).map_err(internal)? {
        Some(base) => base,
        None => {
            // A cancellation/retirement may have removed the occurrence while a
            // previously accepted Flow observation was waiting to be delivered.
            // Use the retained, already authorized event instead of losing it.
            let saved: Option<String> = db.query_row(
                "SELECT body FROM mediator_log_events WHERE assignment=? AND phase IN ('entry','reported')
                 ORDER BY phase='reported' DESC LIMIT 1", [&id], |r| r.get(0)).optional().map_err(internal)?;
            let Some(saved) = saved else { return Err(forbidden()); };
            let mut base: Value = serde_json::from_str(&saved).map_err(internal)?;
            base["prior_role"] = base["blocked_stage"].clone();
            base["prior_detail"] = base["blocked_reason"].clone();
            base["parent"] = base["parent_receipt"].clone();
            base["report"] = json!({"outcome":base["decision"],"detail":base["reason"],"evidence":base["evidence"]});
            base
        }
    };
    if !matches!(actor, Actor::Participant(ref p) if p == "flow-route" && base["dispatcher"] == *p) {
        return Err(forbidden());
    }
    if !matches!(event.phase.as_str(), "entry-context" | "flow-settled" | "flow-owner-pending" | "flow-owner-settled" | "flow-terminal")
        || !matches!(event.status.as_str(), "observed" | "applied" | "rejected" | "owner-pending" | "unresolved" | "cancelled")
    {
        return Err((StatusCode::BAD_REQUEST,"invalid mediation observation".into()));
    }
    // A pending event created during an enabled period may arrive after the
    // switch is turned off; never reopen an unlogged occurrence while disabled.
    if !hub.settings.mediator_decision_logging &&
        (event.utc_ms >= STARTED_MS.load(std::sync::atomic::Ordering::Relaxed) ||
         !db.query_row("SELECT EXISTS(SELECT 1 FROM mediator_log_events WHERE assignment=?)",
            [&id], |r| r.get::<_,bool>(0)).map_err(internal)?) {
        return Ok(StatusCode::NO_CONTENT);
    }
    let mut fields = json!({"status":event.status,"utc_ms":event.utc_ms,
        "stage_after":excerpt(&json!(event.stage_after)),"state_after":excerpt(&json!(event.state_after)),
        "diagnostic":excerpt(&json!(event.diagnostic))});
    if let Some(stage) = event.stage_before { fields["stage_before"] = excerpt(&json!(stage)); }
    if let Some(stage) = event.blocked_stage { fields["blocked_stage"] = excerpt(&json!(stage)); }
    if let Some(reason) = event.blocked_reason { fields["blocked_reason"] = rationale(&json!(reason)); }
    insert(&db,&base,&event.phase,fields).map_err(internal)?;
    Ok(StatusCode::NO_CONTENT)
}

// Inspect already-retained Core records, not workers/transcripts. An occurrence
// tracked by the outbox can settle even if Flow crashes or never reads it again.
fn observe_settlements(db: &Connection) -> Result<()> {
    let mut statement = db.prepare(
        "SELECT e.assignment FROM mediator_log_events e JOIN occurrences o ON o.id=e.assignment
         JOIN calls c ON c.id=o.id JOIN calls i ON i.id=o.issue
         LEFT JOIN calls r ON r.id=o.report AND r.state='succeeded'
         WHERE e.phase='entry' AND (
         (r.id IS NOT NULL AND NOT EXISTS(SELECT 1 FROM mediator_log_events q WHERE q.id=e.assignment||':reported')) OR
         (json_extract(r.result,'$.outcome') IN ('blocked','clarification')
          AND NOT EXISTS(SELECT 1 FROM mediator_log_events q WHERE q.id=e.assignment||':owner-pending')) OR
         (c.state IN ('failed','cancelled','succeeded','expired','interrupted') AND o.report IS NULL
          AND NOT EXISTS(SELECT 1 FROM mediator_log_events q WHERE q.id=e.assignment||':terminal-unreported')) OR
         (EXISTS(SELECT 1 FROM continuations WHERE parent=o.id)
          AND NOT EXISTS(SELECT 1 FROM mediator_log_events q WHERE q.id=e.assignment||':owner-continuation')) OR
         (EXISTS(SELECT 1 FROM cancelled_jobs WHERE job=i.job)
          AND NOT EXISTS(SELECT 1 FROM mediator_log_events q WHERE q.id=e.assignment||':case-cancelled')) OR
         (EXISTS(SELECT 1 FROM occurrences child WHERE child.parent=o.id)
          AND NOT EXISTS(SELECT 1 FROM mediator_log_events q WHERE q.id=e.assignment||':dispatch')) OR
         EXISTS(SELECT 1 FROM assignment_calls a JOIN calls route ON route.id=a.invocation
           WHERE a.assignment=o.id AND route.tool='case.route.v1' AND route.state='failed'
           AND NOT EXISTS(SELECT 1 FROM mediator_log_events q WHERE q.id=e.assignment||':route-rejected:'||route.id)))
         ORDER BY e.rowid LIMIT 128")?;
    let ids = statement.query_map([],|r|r.get::<_,String>(0))?.collect::<rusqlite::Result<Vec<_>>>()?;
    drop(statement);
    for id in ids {
        let Some(base) = entry(db,&id)? else { continue; };
        if !base["report"].is_null() {
            insert(db,&base,"reported",json!({"status":"reported"}))?;
            if matches!(base["report"]["outcome"].as_str(),Some("blocked"|"clarification")) {
                insert(db,&base,"owner-pending",json!({"status":"owner-pending"}))?;
            }
        } else if matches!(base["assignment_state"].as_str(),Some("failed"|"cancelled"|"succeeded"|"expired"|"interrupted")) {
            insert(db,&base,"terminal-unreported",json!({
                "status":if base["assignment_state"] == "cancelled" { "cancelled" } else { "unresolved" },"decision":null,"state_after":base["assignment_state"],
                "diagnostic":rationale(&base["diagnostic"]),
            }))?;
        }
        if let Some(owner) = db.query_row("SELECT owner FROM continuations WHERE parent=?", [&id],
            |r| r.get::<_,String>(0)).optional()? {
            insert(db,&base,"owner-continuation",json!({"status":"continued","owner_receipt":id,"owner_principal":owner}))?;
        }
        if db.query_row("SELECT EXISTS(SELECT 1 FROM cancelled_jobs WHERE job=?)",
            [base["origin_job"].as_str()], |r| r.get::<_,bool>(0))? {
            insert(db,&base,"case-cancelled",json!({"status":"cancelled"}))?;
        }
        let mut rejected = db.prepare(
            "SELECT c.id,c.input,c.detail FROM assignment_calls a JOIN calls c ON c.id=a.invocation
             WHERE a.assignment=?1 AND c.tool='case.route.v1' AND c.state='failed'
             AND NOT EXISTS(SELECT 1 FROM mediator_log_events q WHERE q.id=?1||':route-rejected:'||c.id)")?;
        let rejected_rows = rejected.query_map([&id],|r|Ok((r.get::<_,String>(0)?,
            r.get::<_,Option<String>>(1)?,r.get::<_,Option<String>>(2)?)))?.collect::<rusqlite::Result<Vec<_>>>()?;
        drop(rejected);
        for (receipt,input,detail) in rejected_rows {
            let proposal = input.and_then(|raw|serde_json::from_str::<Value>(&raw).ok()).unwrap_or_default();
            insert(db,&base,&format!("route-rejected:{receipt}"),json!({
                "status":"rejected","route_receipt":receipt,
                "requested_route":route(&proposal),"reason":excerpt(&proposal["reason"]),
                "diagnostic":rationale(&json!(detail)),"decision":null,
            }))?;
        }
        if let Some((child,role)) = db.query_row(
            "SELECT id,json_extract(request,'$.role') FROM occurrences WHERE parent=?", [&id],
            |r| Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?))).optional()? {
            insert(db,&base,"dispatch",json!({"status":"dispatched","next_assignment":child,"stage_after":role}))?;
        }
    }
    Ok(())
}

// Replacing a complete fsynced file avoids partially written JSON lines.
// The stable identity makes a retry after rename/before acknowledgement safe.
// Only the Core writer holds this host-level lock, across dataset replacement.
fn replace(folder: &FsPath, name: &str, write: impl FnOnce(&mut File) -> Result<()>) -> Result<()> {
    let temp = folder.join(format!(".{name}.tmp"));
    let mut opts = OpenOptions::new();
    opts.write(true).create(true).truncate(true);
    #[cfg(unix)] {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    let mut output = opts.open(&temp)?;
    write(&mut output)?;
    output.sync_all()?;
    drop(output);
    fs::rename(temp,folder.join(name))?;
    File::open(folder)?.sync_all()?;
    Ok(())
}

fn merge(folder: &FsPath, pending: &[Value]) -> Result<()> {
    fs::create_dir_all(folder)?;
    let lock = OpenOptions::new().create(true).truncate(false).write(true)
        .open(folder.join(".mediator-decisions.lock"))?;
    fs2::FileExt::lock_exclusive(&lock)?;
    let name = "mediator-decisions.jsonl";
    let mut records = BTreeMap::<String,Value>::new();
    match fs::read_to_string(folder.join(name)) {
        Ok(raw) => for line in raw.lines() {
            let record: Value = serde_json::from_str(line)?;
            let id = record["id"].as_str().ok_or("missing mediator event identity")?.to_owned();
            records.insert(id,record);
        },
        Err(error) if error.kind()==io::ErrorKind::NotFound => (),
        Err(error) => return Err(error.into()),
    }
    for record in pending {
        let id = record["id"].as_str().ok_or("missing mediator event identity")?;
        records.entry(id.to_owned()).or_insert_with(||record.clone());
    }
    let mut ordered = records.values().collect::<Vec<_>>();
    ordered.sort_by_key(|v| (v["utc_ms"].as_u64().unwrap_or_default(),v["id"].as_str().unwrap_or("").to_owned()));
    replace(folder,name,|out| {
        for record in &ordered {
            serde_json::to_writer(&mut *out,record)?;
            writeln!(out)?;
        }
        Ok(())
    })?;
    ordered.sort_by_key(|v| (v["issue"].as_str().unwrap_or("").to_owned(),
        v["utc_ms"].as_u64().unwrap_or_default(),v["id"].as_str().unwrap_or("").to_owned()));
    replace(folder,"mediator-decisions.md",|out| {
        writeln!(out,"# Mediator decisions\n\nUTC milliseconds; observed after logging was enabled. Earlier history may be incomplete.")?;
        let mut previous = None;
        for record in ordered {
            let issue = record["issue"].as_str().unwrap_or("unknown");
            if previous != Some(issue) {
                writeln!(out,"\n## Case {}", issue)?;
                previous = Some(issue);
            }
            writeln!(out,"\n- **{} — {}** ({})",record["utc_ms"],record["event"],record["status"])?;
            for (label,key) in [("Batch","batch"),("Assignment","assignment"),("Role","role"),
                ("Problem","blocked_reason"),("Blocked stage","blocked_stage"),
                ("Decision","decision"),("Reason","reason"),("Requested route","requested_route"),
                ("Before","stage_before"),("After","stage_after"),("State","state_after"),
                ("Diagnostic","diagnostic"),("Report receipt","report_receipt"),
                ("Route receipt","route_receipt"),("Owner receipt","owner_receipt"),
                ("Evidence","evidence"),("Next assignment","next_assignment")] {
                if !record[key].is_null() {
                    // JSON escaping also keeps untrusted line breaks from becoming headings.
                    writeln!(out,"  - {label}: {}",record[key].to_string().replace('<',"&lt;").replace('>',"&gt;"))?;
                }
            }
        }
        Ok(())
    })
}

fn flush(hub: &Hub, folder: &FsPath) -> Result<()> {
    let pending = {
        let db = hub.db.lock().unwrap();
        if hub.settings.mediator_decision_logging { observe_settlements(&db)?; }
        let mut query = db.prepare("SELECT body FROM mediator_log_events WHERE exported=0 ORDER BY rowid LIMIT 128")?;
        let raw = query.query_map([],|r|r.get::<_,String>(0))?.collect::<rusqlite::Result<Vec<_>>>()?;
        raw.into_iter().map(|s|serde_json::from_str::<Value>(&s)).collect::<serde_json::Result<Vec<_>>>()?
    };
    if pending.is_empty() { return Ok(()); }
    merge(folder,&pending)?;
    let db = hub.db.lock().unwrap();
    for record in pending {
        db.execute("UPDATE mediator_log_events SET exported=1 WHERE id=?", [record["id"].as_str()])?;
    }
    Ok(())
}

pub fn run(hub: Hub, folder: std::path::PathBuf) {
    loop {
        if let Err(error) = flush(&hub,&folder) {
            eprintln!("Mediator decision log export pending: {error}");
        }
        thread::sleep(Duration::from_secs(2));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn legacy_and_registered_route_summary_omit_unrelated_report_fields() {
        let proposal = json!({"next_stage":"Coder","return_stage":"Reviewer","reason":"fix the count",
            "unrelated":"raw diagnostic"});
        assert_eq!(route(&proposal)["next_stage"], "Coder");
        assert!(route(&proposal).get("unrelated").is_none());
        assert_eq!(rationale(&json!(proposal.to_string())), "fix the count");
    }

    #[test]
    fn merge_replays_once_and_derives_markdown() -> Result<()> {
        let folder = std::env::temp_dir().join(format!("ascin-mediator-log-{}-{}",std::process::id(),ms()));
        let first = json!({"id":"a:reported","issue":"case-a","utc_ms":1,"event":"reported","status":"reported"});
        let next = json!({"id":"a:applied","issue":"case-a","utc_ms":2,"event":"applied","status":"applied"});
        let result = (|| -> Result<()> {
            merge(&folder,&[first.clone()])?;
            merge(&folder,&[first,next])?;
            assert_eq!(fs::read_to_string(folder.join("mediator-decisions.jsonl"))?.lines().count(),2);
            let md=fs::read_to_string(folder.join("mediator-decisions.md"))?;
            assert!(md.contains("Case case-a") && md.contains("applied"));
            Ok(())
        })();
        fs::remove_dir_all(folder)?;
        result
    }
}
