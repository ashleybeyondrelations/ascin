//! Versioned logical-case data. Narrative records never confer routing authority.
use crate::{
    artifacts, participants::Actor, revisions,
    store::{Result, Work},
};
use rusqlite::{params, Connection, OptionalExtension};
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{path::Path, sync::Mutex};

#[path = "case_approved_views.rs"]
mod approved_views;

pub(crate) const ASSIGNMENT_CONTEXT: &str = "case.assignment-context.read.v1";
const TEST_EVIDENCE: &str = "reviewed/test-evidence";
const READ_GUIDANCE: &str = "Read your case's versioned data. For reviewed/assignment-* views pass the exact section and revision from your admitted catalog (revision 1); omit purpose, offset and limit. Follow page references when supplied. Only reviewed/manifest and reviewed/test-evidence support purpose filtering and paging. Correct an invalid field with a fresh invocation ID; a format error does not request wider permissions.";

/// Idempotent admission binding, retaining the original intake and source pins once.
pub fn ensure_case(db: &Connection, issue: &str) -> Result<()> {
    db.execute("INSERT OR IGNORE INTO logical_cases SELECT c.id,c.input,
        COALESCE((SELECT json_group_object(role,commit_id) FROM job_source_commits WHERE job=c.job),'{}')
        FROM calls c WHERE c.id=?", [issue])?;
    Ok(())
}

pub fn attach(db: &Connection, assignment: &str) -> Result<()> {
    for tool in ["case.record.read.v1", "case.record.update.v1", ASSIGNMENT_CONTEXT] {
        db.execute("UPDATE assignments SET settings=json_insert(settings,'$.tools[#]',json((SELECT definition FROM tools WHERE id=?2)))
          WHERE invocation=?1 AND NOT EXISTS(SELECT 1 FROM json_each(settings,'$.tools') WHERE json_extract(value,'$.id')=?2)",params![assignment,tool])?;
    }
    // Assignment-local guidance can evolve without mutating an enrolled v1
    // tool definition, existing jobs or their pinned schemas and permissions.
    db.execute("UPDATE assignments SET settings=json_set(settings,
        '$.tools['||(SELECT t.key FROM json_each(settings,'$.tools') t
            WHERE json_extract(t.value,'$.id')='case.record.read.v1')||'].description',?2)
        WHERE invocation=?1 AND EXISTS(SELECT 1 FROM json_each(settings,'$.tools') t
            WHERE json_extract(t.value,'$.id')='case.record.read.v1')", params![assignment,READ_GUIDANCE])?;
    Ok(())
}

fn identity(db: &Connection, call: &str) -> Result<(String, String, String, String)> {
    db.query_row("SELECT COALESCE((SELECT case_id FROM batch_case_occurrences WHERE occurrence=o.id),o.issue),o.id,json_extract(a.settings,'$.id'),a.invocation
        FROM assignment_calls ac JOIN assignments a ON a.invocation=ac.assignment
        JOIN occurrences o ON o.id=a.invocation JOIN calls c ON c.id=a.invocation
        JOIN calls child ON child.id=ac.invocation
        WHERE ac.invocation=? AND c.state='running' AND child.state='running' AND child.job=c.job
        AND EXISTS(SELECT 1 FROM json_each(a.settings,'$.tools') t WHERE json_extract(t.value,'$.id')=child.tool)",
        [call], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).map_err(Into::into)
}

fn section(section: &str) -> Result<(&str, &str)> {
    let (namespace, name) = section
        .split_once('/')
        .ok_or("section needs namespace/name")?;
    if !matches!(namespace, "draft" | "reviewed" | "restricted")
        || name.is_empty()
        || name.len() > 160
        || !name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._-/".contains(&b))
        || name.contains("..")
    {
        return Err("invalid typed case section".into());
    }
    Ok((namespace, name))
}

/// Internal machine-owned write, called only after the owning subsystem validates its contract.
/// expected=0 creates a section. A conflict returns the winning immutable revision without writing.
pub fn put_validated(
    db: &Connection,
    case: &str,
    section_name: &str,
    expected: u64,
    content: &Value,
    writer: &str,
    occurrence: Option<&str>,
    pin: &str,
    receipt: &str,
) -> Result<Value> {
    section(section_name)?;
    let current: u64 = db.query_row(
        "SELECT COALESCE(MAX(revision),0) FROM case_record_revisions WHERE case_id=? AND section=?",
        params![case, section_name],
        |r| r.get(0),
    )?;
    if expected != current {
        return Ok(
            json!({"conflict":true,"case":case,"section":section_name,"expected_revision":expected,"current_revision":current}),
        );
    }
    if content.to_string().len() > 16384 {
        return Err("case section exceeds 16384 bytes; retain a content-addressed artifact".into());
    }
    let next = current.checked_add(1).ok_or("revision exhausted")?;
    db.execute(
        "INSERT INTO case_record_revisions VALUES(?,?,?,?,?,?,?,?)",
        params![
            case,
            section_name,
            next,
            content.to_string(),
            writer,
            occurrence,
            pin,
            receipt
        ],
    )?;
    Ok(
        json!({"case":case,"section":section_name,"revision":next,"sha256":format!("{:x}",Sha256::digest(content.to_string().as_bytes())),"receipt":receipt}),
    )
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Read {
    section: String,
    revision: Option<u64>,
    offset: Option<usize>,
    limit: Option<usize>,
    purpose: Option<String>,
}

fn snapshot_read(req: &Read, occurrence: &str) -> Result<()> {
    let prefix = approved_views::prefix(occurrence);
    if !req.section.starts_with(&prefix) {
        return Err("section is outside this assignment's admitted snapshot; use the exact section from your context catalog".into());
    }
    if req.revision.is_some_and(|revision| revision != 1) {
        return Err("revision must be 1 for an admitted assignment snapshot".into());
    }
    if req.offset.is_some() || req.limit.is_some() {
        return Err("offset and limit do not apply to assignment snapshots; read the section and revision, then its page references if present".into());
    }
    // Older callers add the view name as a redundant selector. Accept only
    // that exact spelling; it cannot select a different view or widen custody.
    if req.purpose.as_deref().is_some_and(|purpose| {
        req.section.strip_prefix(&prefix) != Some(purpose)
            && req.section.strip_prefix(&prefix).and_then(|name| name.strip_prefix("task-input/")) != Some(purpose)
    }) {
        return Err("purpose conflicts with the assignment section; omit purpose and use the catalog's exact section and revision".into());
    }
    Ok(())
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Update {
    section: String,
    expected_revision: u64,
    content: Value,
}

pub fn run(db: &Mutex<Connection>, state: &Path, work: &Work) -> Result<()> {
    let mut guard = db.lock().unwrap();
    let tx = guard.transaction()?;
    let (case, occurrence, role, writer) = identity(&tx, &work.id)?;
    if work.tool.id != ASSIGNMENT_CONTEXT {
        ensure_case(&tx, &case)?;
    }
    let result = if work.tool.id == ASSIGNMENT_CONTEXT {
        assignment_context(&tx, work, &case, &occurrence)?
    } else if work.tool.id == "case.record.read.v1" {
        let req: Read = serde_json::from_value(work.input.clone())?;
        let (namespace, _) = section(&req.section)?;
        if namespace == "restricted" {
            return Err("restricted case section is machine owned".into());
        }
        if req.section.starts_with(approved_views::PREFIX) {
            snapshot_read(&req, &occurrence)?;
            let job: String = tx.query_row(
                "SELECT job FROM calls WHERE id=? AND caller='assignment:'||?",
                params![work.id, occurrence], |r| r.get(0),
            )?;
            if !Actor::Assignment(occurrence.clone()).action(&tx, &job, &work.tool.id, &work.input)? {
                return Err("case view outside caller authority".into());
            }
            read(&tx, &case, &req.section, Some(1))?.ok_or_else(|| format!(
                "admitted case view unavailable: {} revision 1; report the missing reference", req.section))?
        } else if req.section == "reviewed/owner-test-scope" {
            if !role.contains("mediator") || req.revision.is_some() || req.offset.is_some() || req.limit.is_some() || req.purpose.is_some() {
                return Err("owner test-scope proposal is available only to admitted Mediators".into());
            }
            crate::owner_test_scope::mediator_proposal(&tx,&case)?
        } else if req.section == crate::owner_test_scope::VIEW {
            if !role.contains("mediator") || req.revision.is_some() || req.offset.is_some() || req.limit.is_some() || req.purpose.is_some() {
                return Err("current owner-test policy is available only to admitted Mediators".into());
            }
            crate::owner_test_scope::policies(&tx,&case)?
        } else if req.section == TEST_EVIDENCE || req.section.starts_with("reviewed/test-evidence/") {
            let criterion = req.section.strip_prefix("reviewed/test-evidence/");
            if criterion == Some("") {
                return Err("missing evidence criterion".into());
            }
            crate::case_manifest::test_evidence(
                &tx, &case, &occurrence, req.revision, req.purpose.as_deref(),
                criterion, req.offset.unwrap_or(0), req.limit.unwrap_or(8),
            )?
        } else if req.section == "reviewed/manifest" {
            if req.revision.is_none() {crate::case_manifest::refresh(&tx,&case,&work.id)?;}
            if req.offset.is_some() || req.limit.is_some() || req.purpose.is_some() {
                crate::case_manifest::catalog(&tx,&case,req.revision,req.purpose.as_deref(),req.offset.unwrap_or(0),req.limit.unwrap_or(16))?
            } else {read(&tx,&case,&req.section,req.revision)?.ok_or("manifest revision not found")?}
        } else if req.offset.is_some() || req.limit.is_some() || req.purpose.is_some() {
            return Err("catalog paging applies only to reviewed/manifest".into());
        } else if req.section == "reviewed/intake" {
            let (request, pin): (String, String) = tx.query_row(
                "SELECT initial_request,source_pin FROM logical_cases WHERE case_id=?",
                [&case],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )?;
            if req.revision.is_some_and(|r| r != 1) {
                return Err("intake revision not found".into());
            }
            json!({"case":case,"section":req.section,"revision":1,"sha256":format!("{:x}",Sha256::digest(request.as_bytes())),"receipt":case,"content":{"request":serde_json::from_str::<Value>(&request)?,"source_pin":serde_json::from_str::<Value>(&pin)?}})
        } else {
            read(&tx, &case, &req.section, req.revision)?
                .ok_or("case section revision not found")?
        }
    } else {
        let req: Update = serde_json::from_value(work.input.clone())?;
        let (namespace, name) = section(&req.section)?;
        if namespace != "draft" || !name.starts_with(&format!("{role}/")) {
            return Err("write outside assignment role draft namespace".into());
        }
        validate_content(&req.content)?;
        if let Some(reference) = req.content.get("artifact") {
            artifacts::read(&tx, state, &work.id, reference)?;
        }
        put_validated(
            &tx,
            &case,
            &req.section,
            req.expected_revision,
            &req.content,
            &writer,
            Some(&occurrence),
            work.commit.as_deref().unwrap_or(""),
            &work.id,
        )?
    };
    revisions::completed(&tx, &work.id, &result)?;
    tx.commit()?;
    Ok(())
}

/// Validate the model-facing reference against the receiving job and role, not a caller's selector.
pub(crate) fn valid_minimal_handoff(occurrence: &str, role: &str, instructions: &str, context: &Value) -> bool {
    let supported = ["Scoper", "Tester", "Coder", "Reviewer", "Repair", "Migrator", "Deployer",
        "Acceptor", "Mediator"];
    let Ok(inline) = serde_json::from_str::<Value>(instructions) else { return false; };
    instructions.len() <= 1024
        && inline.as_object().is_some_and(|object| object.len() == 3)
        && inline["job"] == format!("work-{occurrence}")
        && inline["context"] == json!({"section":format!("{}catalog", approved_views::prefix(occurrence)), "revision":1})
        && inline["task"].as_str().is_some_and(|task| !task.trim().is_empty())
        && (supported.iter().any(|stage| context["stage"] == *stage
            && role == format!("{}.flow.v1", stage.to_ascii_lowercase()))
            || (crate::production_batch::is_batch_role(role)
                && context["batch"].is_string() && context["revision"].is_u64()
                && context["stage"].is_string() && context["members"].is_array()))
        && context["instruction"].as_str().is_some_and(|task| !task.trim().is_empty())
}

/// Seal the catalog with the admission transaction, before any provider or worker can read it.
pub(crate) fn retain_individual_context(db: &Connection, case: &str, occurrence: &str,
    job: &str, request: &Value, context: &Value, manifest: &Value) -> Result<()> {
    approved_views::materialize(db, case, occurrence, job, request, context, Some(manifest))?;
    Ok(())
}

/// Project the admission request and the manifest pinned by bind_handoff in the same transaction.
fn assignment_context(db: &Connection, work: &Work, case: &str, occurrence: &str) -> Result<Value> {
    if work.input.as_object().is_none_or(|input| !input.is_empty()) {
        return Err("assignment context takes no arguments".into());
    }
    let (job, request, purpose): (String, String, String) = db.query_row(
        "SELECT c.job,o.request,json_extract(a.settings,'$.purpose')
         FROM calls c JOIN occurrences o ON o.id=?2 JOIN assignments a ON a.invocation=o.id
         WHERE c.id=?1 AND c.caller='assignment:'||o.id",
        params![work.id, occurrence],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
    )?;
    if !Actor::Assignment(occurrence.into()).action(db, &job, ASSIGNMENT_CONTEXT, &work.input)? {
        return Err("assignment context outside caller authority".into());
    }

    let request: Value = serde_json::from_str(&request)?;
    let instructions = request["instructions"]
        .as_str()
        .ok_or("missing admitted instructions")?;
    let inline = serde_json::from_str::<Value>(instructions).unwrap_or_else(|_| json!(instructions));
    let minimal = request.get("individual_context").filter(|value| value.is_object());
    let context = minimal.or_else(|| request.get("handoff_overflow")
        .filter(|overflow| inline["handoff_overflow"] == occurrence && overflow.is_object()))
        .unwrap_or(&inline);
    let objective = ["objective", "request", "instruction"]
        .into_iter()
        .find_map(|field| context[field].as_str().filter(|text| !text.trim().is_empty()))
        .or_else(|| inline.as_str())
        .unwrap_or(&purpose);

    let section = format!("reviewed/handoff-{occurrence}");
    let handoff = read(db, case, &section, Some(1))?.ok_or("admitted handoff unavailable")?;
    let manifest = &handoff["content"]["manifest"];
    let saved = approved_views::materialize(db, case, occurrence, &job, &request, context,
        minimal.map(|_| manifest))?;
    let mut result = json!({
        "objective": objective,
        "views": {
            "intake": {"section":"reviewed/intake","revision":1},
            "manifest": manifest,
            "scope": {"section":section,"revision":1},
            "approved_scope": saved["approved_scope"],
            "plan": saved["plan"],
            "decision": saved["decision"],
            "criteria": saved["criteria"],
        },
    });
    if minimal.is_some() {
        // Preserve the established objective contract for callers explicitly asking
        // for assignment context. The normal bootstrap reads the catalog directly.
        let intake: String = db.query_row("SELECT initial_request FROM logical_cases WHERE case_id=?",
            [case], |row| row.get(0))?;
        let intake: Value = serde_json::from_str(&intake)?;
        if !request["role"].as_str().is_some_and(crate::production_batch::is_batch_role) {
            if let Some(objective) = intake["request"].as_str().or_else(|| intake.as_str()) {
                result["objective"] = json!(objective);
            }
        }
        result["views"]["task"] = saved["task"].clone();
        result["views"]["start_here"] = saved["start_here"].clone();
        if crate::production_batch::is_batch_role(request["role"].as_str().unwrap_or("")) {
            result["views"]["members"] = saved["members"].clone();
            result["views"]["batch_evidence"] = saved["batch_evidence"].clone();
        }
    }
    Ok(result)
}

fn validate_content(content: &Value) -> Result<()> {
    let map = content
        .as_object()
        .ok_or("case content needs typed object")?;
    if map.len() != 1
        || !(map.get("text").is_some_and(Value::is_string)
            || map.get("artifact").is_some_and(Value::is_object))
    {
        return Err("case content needs exactly text or artifact; credentials must stay outside case records".into());
    }
    Ok(())
}

pub fn read(
    db: &Connection,
    case: &str,
    section: &str,
    revision: Option<u64>,
) -> Result<Option<Value>> {
    let row:Option<(u64,String,String,Option<String>,String,String)>=db.query_row("SELECT revision,content,writer,occurrence,source_pin,receipt FROM case_record_revisions WHERE case_id=?1 AND section=?2 AND (?3 IS NULL OR revision=?3) ORDER BY revision DESC LIMIT 1",
        params![case,section,revision],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?))).optional()?;
    row.map(|(revision,content,writer,occurrence,pin,receipt)|Ok(json!({"case":case,"section":section,"revision":revision,"content":serde_json::from_str::<Value>(&content)?,"sha256":format!("{:x}",Sha256::digest(content.as_bytes())),"writer":writer,"occurrence":occurrence,"source_pin":pin,"receipt":receipt}))).transpose()
}

/// A retained artifact reference conveys read custody only to active assignments of this case.
pub fn artifact_readable(db: &Connection, call: &str, reference: &Value) -> Result<bool> {
    let case: Option<String> = db
        .query_row(
            "SELECT COALESCE((SELECT case_id FROM batch_case_occurrences WHERE occurrence=o.id),o.issue) FROM assignment_calls ac
        JOIN occurrences o ON o.id=ac.assignment JOIN calls c ON c.id=o.id
        JOIN calls child ON child.id=ac.invocation
        WHERE ac.invocation=? AND c.state='running' AND child.state='running' AND child.job=c.job
         AND json_type(o.request,'$.test_evidence') IS NOT 'object'",
            [call],
            |r| r.get(0),
        )
        .optional()?;
    let Some(case) = case else { return Ok(false) };
    Ok(db.query_row("SELECT EXISTS(SELECT 1 FROM case_record_revisions WHERE case_id=?1
        AND section NOT LIKE 'restricted/%' AND json_extract(content,'$.artifact.invocation')=?2
        AND json_extract(content,'$.artifact.sha256')=?3 AND json_extract(content,'$.artifact.size')=?4)",
        params![case,reference["invocation"].as_str(),reference["sha256"].as_str(),reference["size"].as_u64()],|r|r.get(0))?)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn snapshot_selectors_report_corrections_without_widening_scope() {
        let parse = |value| serde_json::from_value::<Read>(value).unwrap();
        let reference = json!({"section":"reviewed/assignment-worker/task-input/deployment_recovery","revision":1});
        assert!(snapshot_read(&parse(reference.clone()),"worker").is_ok());
        let mut redundant=reference.clone(); redundant["purpose"]=json!("deployment_recovery");
        assert!(snapshot_read(&parse(redundant),"worker").is_ok());
        for (field,value,message) in [("purpose",json!("another_view"),"purpose conflicts"),
            ("limit",json!(1),"offset and limit"),("revision",json!(2),"revision must be 1")] {
            let mut malformed=reference.clone();malformed[field]=value;
            assert!(snapshot_read(&parse(malformed),"worker").unwrap_err().to_string().contains(message));
            assert!(snapshot_read(&parse(reference.clone()),"worker").is_ok());
        }
        assert!(snapshot_read(&parse(reference),"another-worker").unwrap_err().to_string().contains("outside this assignment"));
    }
    fn fixture(db: &Connection) {
        db.execute_batch("CREATE TABLE calls(id TEXT PRIMARY KEY,job TEXT,input TEXT,state TEXT,tool TEXT,result TEXT);
            CREATE TABLE job_source_commits(job TEXT,role TEXT,commit_id TEXT);
            CREATE TABLE tools(id TEXT);CREATE TABLE job_actions(job TEXT,tool TEXT,role TEXT,operation TEXT);
            CREATE TABLE assignments(invocation TEXT,settings TEXT);
            CREATE TABLE occurrences(id TEXT PRIMARY KEY,issue TEXT,request TEXT);
            CREATE TABLE assignment_calls(invocation TEXT,assignment TEXT);").unwrap();
        db.execute_batch(include_str!("case_records.sql")).unwrap();
        db.execute_batch(include_str!("batch_case_records.sql")).unwrap();
        db.execute_batch("INSERT INTO calls VALUES('case','origin','{\"request\":\"original\"}','succeeded','intake',NULL);
            INSERT INTO job_source_commits VALUES('origin','source','pinned');
            INSERT INTO assignments VALUES('tester','{\"id\":\"tester.flow.v1\",\"tools\":[{\"id\":\"case.record.update.v1\"},{\"id\":\"case.record.read.v1\"}]}');
            INSERT INTO assignments SELECT 'reviewer',replace(settings,'tester.flow.v1','reviewer.flow.v1') FROM assignments WHERE invocation='tester';
            INSERT INTO assignments SELECT 'other',settings FROM assignments WHERE invocation='tester';
            INSERT INTO occurrences(id,issue) VALUES('tester','case'),('reviewer','case'),('other','other-case');
            INSERT INTO calls VALUES('tester','jt','{}','running','agent',NULL),('reviewer','jr','{}','running','agent',NULL),('other','jo','{}','running','agent',NULL);
            INSERT INTO calls VALUES('twrite','jt','{}','running','case.record.update.v1',NULL),('rread','jr','{}','running','case.record.read.v1',NULL),('oread','jo','{}','running','case.record.read.v1',NULL);
            INSERT INTO assignment_calls VALUES('twrite','tester'),('rread','reviewer'),('oread','other');").unwrap();
        ensure_case(db, "case").unwrap();
    }
    #[test]
    fn validated_batch_binding_keeps_tools_on_one_logical_case() {
        let db=Connection::open_in_memory().unwrap(); fixture(&db);
        db.execute("INSERT INTO batch_case_occurrences VALUES('reviewer','case')",[]).unwrap();
        db.execute("UPDATE occurrences SET issue='later-verify-receipt' WHERE id='reviewer'",[]).unwrap();
        assert_eq!(identity(&db,"rread").unwrap().0,"case");
        assert_eq!(identity(&db,"oread").unwrap().0,"other-case");
        let artifact=json!({"invocation":"retained-program","sha256":"d".repeat(64),"size":12});
        put_validated(&db,"case","reviewed/frozen-member-0-artifact-0",0,&json!({"artifact":artifact}),"production-batch",None,"","case").unwrap();
        assert!(artifact_readable(&db,"rread",&artifact).unwrap());
        assert!(!artifact_readable(&db,"oread",&artifact).unwrap());
    }

    fn work(id: &str, tool: &str, input: Value) -> Work {
        Work {
            participant: false,
            id: id.into(),
            tool: crate::store::Tool {
                id: tool.into(),
                description: "".into(),
                program: "@ascin".into(),
                args: vec![],
                output_binary: None,
                protocol: None,
                input_schema: None,
                artifact_field: None,
                output_schema: None,
            },
            source: ".".into(),
            commit: Some("pin".into()),
            input,
        }
    }
    #[test]
    fn minimal_reference_is_bound_to_its_job_role_and_revision() {
        let mut prompt = json!({"job":"work-tester","task":"Test the scoped change",
            "context":{"section":"reviewed/assignment-tester/catalog","revision":1}});
        let control = json!({"stage":"Tester","instruction":"Run the regression"});
        assert!(valid_minimal_handoff("tester", "tester.flow.v1", &prompt.to_string(), &control));
        assert!(!valid_minimal_handoff("other", "tester.flow.v1", &prompt.to_string(), &control));
        assert!(!valid_minimal_handoff("tester", "reviewer.flow.v1", &prompt.to_string(), &control));
        prompt["context"]["revision"] = json!(2);
        assert!(!valid_minimal_handoff("tester", "tester.flow.v1", &prompt.to_string(), &control));
        prompt["context"]["revision"] = json!(1);
        prompt["history"] = json!({});
        assert!(!valid_minimal_handoff("tester", "tester.flow.v1", &prompt.to_string(), &control));
    }

    #[test]
    fn assignment_context_uses_admitted_manifest_and_worker() -> Result<()> {
        let db = Connection::open_in_memory()?;
        fixture(&db);
        db.execute_batch(
            "ALTER TABLE calls ADD COLUMN caller TEXT;
             ALTER TABLE occurrences ADD COLUMN worker TEXT;
             ALTER TABLE occurrences ADD COLUMN parent TEXT;
             ALTER TABLE occurrences ADD COLUMN definition TEXT DEFAULT 'definition';
             ALTER TABLE occurrences ADD COLUMN dispatcher TEXT DEFAULT 'dispatcher';
             ALTER TABLE occurrences ADD COLUMN report TEXT;
             CREATE TABLE continuations(parent TEXT PRIMARY KEY,owner TEXT,answer TEXT);
             INSERT INTO occurrences(id,issue) VALUES('owner-first','case'),('owner-later','case');
             INSERT INTO calls(id,job,input,state,tool) VALUES
                 ('owner-first','origin','{}','succeeded','agent.provision.v1'),
                 ('owner-later','origin','{}','succeeded','agent.provision.v1');
             UPDATE occurrences SET parent='owner-first' WHERE id='tester';
             UPDATE occurrences SET parent='tester' WHERE id='owner-later';
             UPDATE occurrences SET parent='owner-later' WHERE id='reviewer';
             INSERT INTO continuations VALUES
                 ('owner-first','participant:owner','Initial owner rationale'),
                 ('owner-later','participant:owner','{\"choice\":\"approve\"}');
             UPDATE calls SET caller='assignment:reviewer' WHERE id='rread';
             CREATE TABLE jobs(id TEXT PRIMARY KEY,owner TEXT,receiver TEXT,job_type TEXT,source_set TEXT);
             CREATE TABLE participants(id TEXT PRIMARY KEY,role TEXT,receiver TEXT);
             CREATE TABLE agent_roles(id TEXT PRIMARY KEY,job_type TEXT,source_set TEXT);
             CREATE TABLE receiver_bindings(receiver TEXT,job_type TEXT,source_set TEXT);
             CREATE TABLE assignment_context(assignment TEXT PRIMARY KEY,job TEXT);
             INSERT INTO jobs VALUES('jt','tester-worker','core','ascin.case.v1','source'),
                 ('jr','reviewer-worker','core','ascin.case.v1','source');
             INSERT INTO participants VALUES('tester-worker','tester.flow.v1','core'),
                 ('reviewer-worker','reviewer.flow.v1','core');
             INSERT INTO agent_roles VALUES('tester.flow.v1','ascin.case.v1','source'),
                 ('reviewer.flow.v1','ascin.case.v1','source');
             INSERT INTO receiver_bindings VALUES('core','ascin.case.v1','source');
             UPDATE occurrences SET worker=id||'-worker';
             UPDATE assignments SET settings=json_insert(settings,'$.purpose','Role objective',
                 '$.tools[#]',json_object('id','case.assignment-context.read.v1'));
             INSERT INTO calls(id,job,input,state,tool,caller) VALUES
                 ('before','jt','{}','running','case.assignment-context.read.v1','assignment:tester'),
                 ('after','jt','{}','running','case.assignment-context.read.v1','assignment:tester'),
                 ('forged','jt','{}','running','case.assignment-context.read.v1','participant:tester-worker'),
                 ('selector','jt','{}','running','case.assignment-context.read.v1','assignment:tester'),
                 ('fresh','jr','{}','running','case.assignment-context.read.v1','assignment:reviewer');
             INSERT INTO assignment_calls VALUES('before','tester'),('after','tester'),
                 ('forged','tester'),('selector','tester'),('fresh','reviewer');",
        )?;
        let tester = Actor::Assignment("tester".into());
        assert!(tester.action(&db, "jt", ASSIGNMENT_CONTEXT, &json!({}))?);
        assert!(!tester.action(&db, "jr", ASSIGNMENT_CONTEXT, &json!({}))?);
        let participant = Actor::Participant("tester-worker".into());
        assert!(participant.job(&db, "jt")?);
        assert!(!participant.action(&db, "jt", ASSIGNMENT_CONTEXT, &json!({}))?);

        let db = Mutex::new(db);
        let retain = |occurrence: &str, request: Value, revision: u64| -> Result<()> {
            let db = db.lock().unwrap();
            db.execute("UPDATE occurrences SET request=? WHERE id=?",
                params![request.to_string(), occurrence])?;
            put_validated(&db, "case", "reviewed/manifest", revision - 1,
                &json!({"revision_test":revision}), "core:manifest", None, "", "case")?;
            put_validated(&db, "case", &format!("reviewed/handoff-{occurrence}"), 0,
                &json!({"manifest":{"section":"reviewed/manifest","revision":revision}}),
                "core:handoff", Some(occurrence), "", occurrence)?;
            Ok(())
        };
        let lookup = |id| -> Result<Value> {
            run(&db, Path::new("."), &work(id, ASSIGNMENT_CONTEXT, json!({})))?;
            let db = db.lock().unwrap();
            let raw: String = db.query_row("SELECT result FROM calls WHERE id=?", [id], |r| r.get(0))?;
            Ok(serde_json::from_str(&raw)?)
        };

        retain("tester", json!({
            "instructions": json!({"handoff_overflow":"tester","instruction":"Read the handoff"}).to_string(),
            "handoff_overflow": {
                "request":"Original objective", "history":{"prior":"retained"},
                "batch_acceptance":{"tester":{"report":"initial-plan"},
                    "plan":{"criterion":"combined proof","assertions":["one"]}},
            },
        }), 1)?;
        let original = lookup("before")?;
        assert_eq!(original["objective"], "Original objective");
        assert_eq!(original["views"]["intake"], json!({"section":"reviewed/intake","revision":1}));
        assert_eq!(original["views"]["manifest"], json!({"section":"reviewed/manifest","revision":1}));
        assert_eq!(original["views"]["scope"], json!({"section":"reviewed/handoff-tester","revision":1}));
        retain("reviewer", json!({"instructions":json!({
            "objective":"Revised objective",
            "applied_scope":{"revised_criteria":["corrected scope"]},
            "batch_acceptance":{"mediator":{"report":"corrected-plan"},
                "plan":{"criterion":"combined proof","assertions":["one","two"]}},
        }).to_string()}), 2)?;
        assert_eq!(lookup("after")?, original);
        let fresh = lookup("fresh")?;
        assert_eq!(fresh["objective"], "Revised objective");
        assert_eq!(fresh["views"]["manifest"]["revision"], 2);
        let saved = |reference: &Value| -> Result<Value> {
            Ok(read(&db.lock().unwrap(), "case", reference["section"].as_str().unwrap(),
                reference["revision"].as_u64())?.unwrap()["content"].clone())
        };
        let original_plan = saved(&original["views"]["plan"])?;
        assert_eq!(original_plan["batch_acceptance"]["tester"]["report"], "initial-plan");
        assert!(original_plan.get("history").is_none());
        let corrected_plan = saved(&fresh["views"]["plan"])?;
        assert_eq!(corrected_plan["batch_acceptance"]["mediator"]["report"], "corrected-plan");
        let scope = saved(&fresh["views"]["approved_scope"])?;
        assert_eq!(scope["request"], "original");
        assert_eq!(scope["applied_scope"]["revised_criteria"], json!(["corrected scope"]));
        let criteria = saved(&fresh["views"]["criteria"])?;
        assert_eq!(criteria["batch_acceptance"], json!({
            "criterion":"combined proof", "assertions":["one","two"],
            "stage":"batch-test-acceptor", "status":"pending",
        }));
        let first = saved(&original["views"]["decision"])?;
        assert_eq!(first["decision"]["parent"], "owner-first");
        let decision = saved(&fresh["views"]["decision"])?;
        assert_eq!(decision["decision"]["parent"], "owner-later");
        assert_eq!(decision["decision"]["choice"], "approve");
        let history = saved(&decision["history"])?;
        assert_eq!(history[1]["parent"], "owner-first");
        assert_eq!(saved(&history[1]["rationale"])?["case_continuation"], "Initial owner rationale");

        assert!(run(&db, Path::new("."), &work("rread", "case.record.read.v1",
            original["views"]["plan"].clone())).is_err());
        assert!(run(&db, Path::new("."), &work("oread", "case.record.read.v1",
            fresh["views"]["plan"].clone())).is_err());
        run(&db, Path::new("."), &work("rread", "case.record.read.v1",
            fresh["views"]["plan"].clone()))?;
        assert!(lookup("forged").is_err());
        let error = run(
            &db,
            Path::new("."),
            &work("selector", ASSIGNMENT_CONTEXT, json!({"job":"jr"})),
        ).unwrap_err();
        assert_eq!(error.to_string(), "assignment context takes no arguments");
        Ok(())
    }

    #[test]
    fn durable_cas_history_and_immutable_binding() {
        let path =
            std::env::temp_dir().join(format!("ascin-case-records-{}.db", std::process::id()));
        let _ = std::fs::remove_file(&path);
        {
            let db = Connection::open(&path).unwrap();
            fixture(&db);
            ensure_case(&db, "case").unwrap();
            assert_eq!(
                db.query_row("SELECT count(*) FROM logical_cases", [], |r| r
                    .get::<_, u64>(0))
                    .unwrap(),
                1
            );
            let a = put_validated(
                &db,
                "case",
                "draft/tester.flow.v1/findings",
                0,
                &json!({"text":"first"}),
                "tester",
                Some("tester"),
                "pin",
                "twrite",
            )
            .unwrap();
            assert_eq!(a["revision"], 1);
            let conflict = put_validated(
                &db,
                "case",
                "draft/tester.flow.v1/findings",
                0,
                &json!({"text":"lost"}),
                "other",
                None,
                "pin",
                "twrite",
            )
            .unwrap();
            assert_eq!(conflict["current_revision"], 1);
            put_validated(
                &db,
                "case",
                "draft/tester.flow.v1/findings",
                1,
                &json!({"text":"second"}),
                "tester",
                None,
                "pin",
                "twrite",
            )
            .unwrap();
            assert!(db
                .execute("UPDATE case_record_revisions SET content='{}'", [])
                .is_err());
            assert!(db.execute("DELETE FROM logical_cases", []).is_err());
        }
        let db = Connection::open(&path).unwrap();
        assert_eq!(
            read(&db, "case", "draft/tester.flow.v1/findings", Some(1))
                .unwrap()
                .unwrap()["content"]["text"],
            "first"
        );
        assert_eq!(
            read(&db, "case", "draft/tester.flow.v1/findings", None)
                .unwrap()
                .unwrap()["revision"],
            2
        );
        drop(db);
        std::fs::remove_file(path).unwrap();
    }
    #[test]
    fn artifact_custody_survives_producer_retirement() {
        let db = Connection::open_in_memory().unwrap();
        fixture(&db);
        let reference = json!({"invocation":"artifact", "sha256":"abc", "size":99});
        put_validated(
            &db,
            "case",
            "draft/tester.flow.v1/program",
            0,
            &json!({"artifact":reference}),
            "tester",
            Some("tester"),
            "pin",
            "twrite",
        )
        .unwrap();
        db.execute("UPDATE calls SET state='succeeded' WHERE id='tester'", [])
            .unwrap();
        assert!(artifact_readable(&db, "rread", &reference).unwrap());
        assert!(!artifact_readable(&db, "oread", &reference).unwrap());
        assert!(!artifact_readable(
            &db,
            "rread",
            &json!({"invocation":"artifact","sha256":"other","size":99})
        )
        .unwrap());
        assert!(!artifact_readable(
            &db,
            "rread",
            &json!({"invocation":"artifact","sha256":"abc","size":98})
        )
        .unwrap());
        assert!(!artifact_readable(&db, "twrite", &reference).unwrap());
    }
    #[test]
    fn assignment_permissions_and_cross_case_isolation() {
        let db = Connection::open_in_memory().unwrap();
        fixture(&db);
        let db = Mutex::new(db);
        let section = "draft/tester.flow.v1/findings";
        run(
            &db,
            Path::new("."),
            &work(
                "twrite",
                "case.record.update.v1",
                json!({"section":section,"expected_revision":0,"content":{"text":"retained"}}),
            ),
        )
        .unwrap();
        run(
            &db,
            Path::new("."),
            &work("rread", "case.record.read.v1", json!({"section":section})),
        )
        .unwrap();
        assert!(run(
            &db,
            Path::new("."),
            &work("oread", "case.record.read.v1", json!({"section":section}))
        )
        .is_err());
        for section in [
            "reviewed/approval",
            "restricted/route",
            "draft/reviewer.flow.v1/findings",
        ] {
            assert!(run(
                &db,
                Path::new("."),
                &work(
                    "twrite",
                    "case.record.update.v1",
                    json!({"section":section,"expected_revision":0,"content":{"text":"wrong"}})
                )
            )
            .is_err());
        }
        assert!(serde_json::from_value::<Read>(json!({"section":section,"case":"other"})).is_err());
        let conn = db.lock().unwrap();
        conn.execute("UPDATE calls SET state='succeeded' WHERE id='tester'", [])
            .unwrap();
        assert!(identity(&conn, "twrite").is_err());
    }
}
