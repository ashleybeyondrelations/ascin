//! Versioned logical-case data. Narrative records never confer routing authority.
use crate::{
    artifacts, revisions,
    store::{Result, Work},
};
use rusqlite::{params, Connection, OptionalExtension};
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{path::Path, sync::Mutex};

/// Idempotent admission binding, retaining the original intake and source pins once.
pub fn ensure_case(db: &Connection, issue: &str) -> Result<()> {
    db.execute("INSERT OR IGNORE INTO logical_cases SELECT c.id,c.input,
        COALESCE((SELECT json_group_object(role,commit_id) FROM job_source_commits WHERE job=c.job),'{}')
        FROM calls c WHERE c.id=?", [issue])?;
    Ok(())
}

pub fn attach(db: &Connection, assignment: &str) -> Result<()> {
    for tool in ["case.record.read.v1", "case.record.update.v1"] {
        db.execute("UPDATE assignments SET settings=json_insert(settings,'$.tools[#]',json((SELECT definition FROM tools WHERE id=?2)))
          WHERE invocation=?1 AND NOT EXISTS(SELECT 1 FROM json_each(settings,'$.tools') WHERE json_extract(value,'$.id')=?2)",params![assignment,tool])?;
    }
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
    ensure_case(&tx, &case)?;
    let result = if work.tool.id == "case.record.read.v1" {
        let req: Read = serde_json::from_value(work.input.clone())?;
        let (namespace, _) = section(&req.section)?;
        if namespace == "restricted" {
            return Err("restricted case section is machine owned".into());
        }
        if req.section == "reviewed/manifest" {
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
        WHERE ac.invocation=? AND c.state='running' AND child.state='running' AND child.job=c.job",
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
    fn fixture(db: &Connection) {
        db.execute_batch("CREATE TABLE calls(id TEXT PRIMARY KEY,job TEXT,input TEXT,state TEXT,tool TEXT,result TEXT);
            CREATE TABLE job_source_commits(job TEXT,role TEXT,commit_id TEXT);
            CREATE TABLE tools(id TEXT);CREATE TABLE job_actions(job TEXT,tool TEXT,role TEXT,operation TEXT);
            CREATE TABLE assignments(invocation TEXT,settings TEXT);
            CREATE TABLE occurrences(id TEXT PRIMARY KEY,issue TEXT);
            CREATE TABLE assignment_calls(invocation TEXT,assignment TEXT);").unwrap();
        db.execute_batch(include_str!("case_records.sql")).unwrap();
        db.execute_batch(include_str!("batch_case_records.sql")).unwrap();
        db.execute_batch("INSERT INTO calls VALUES('case','origin','{\"request\":\"original\"}','succeeded','intake',NULL);
            INSERT INTO job_source_commits VALUES('origin','source','pinned');
            INSERT INTO assignments VALUES('tester','{\"id\":\"tester.flow.v1\",\"tools\":[{\"id\":\"case.record.update.v1\"},{\"id\":\"case.record.read.v1\"}]}');
            INSERT INTO assignments SELECT 'reviewer',replace(settings,'tester.flow.v1','reviewer.flow.v1') FROM assignments WHERE invocation='tester';
            INSERT INTO assignments SELECT 'other',settings FROM assignments WHERE invocation='tester';
            INSERT INTO occurrences VALUES('tester','case'),('reviewer','case'),('other','other-case');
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
