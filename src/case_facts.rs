//! Machine-attested case facts. Narrative sections never confer transition authority.
use crate::{
    case_records, internal,
    participants::{forbidden, Actor},
    store, HttpError, Hub,
};
use axum::{
    extract::{Path, State},
    Extension, Json,
};
use rusqlite::{params, Connection, OptionalExtension};
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Requirement {
    case: String,
    definition: String,
    writer: String,
    receipt: String,
    schema: String,
}

pub async fn attest(
    State(h): State<Hub>,
    Extension(actor): Extension<Actor>,
    Path(id): Path<String>,
    Json(req): Json<Requirement>,
) -> Result<Json<Value>, HttpError> {
    let mut db = h.db.lock().unwrap();
    let tx = db.transaction().map_err(internal)?;
    let dispatcher: Option<String> = tx
        .query_row(
            "SELECT dispatcher FROM occurrences WHERE id=?",
            [&id],
            |r| r.get(0),
        )
        .optional()
        .map_err(internal)?;
    if !matches!(actor, Actor::Operator)
        && !matches!(actor,Actor::Participant(ref p) if Some(p)==dispatcher.as_ref())
    {
        return Err(forbidden());
    }
    let value = settled(&tx, &actor, &id, &req)
        .map_err(|e| (axum::http::StatusCode::CONFLICT, e.to_string()))?;
    tx.commit().map_err(internal)?;
    Ok(Json(value))
}

fn settled(db: &Connection, actor: &Actor, id: &str, req: &Requirement) -> store::Result<Value> {
    if req.schema != "settled-report.v1" {
        return Err("unsupported case fact schema".into());
    }
    // Authentication is the actual dispatch relationship, never a supplied case ID or role.
    let dispatcher: Option<String> = db
        .query_row("SELECT dispatcher FROM occurrences WHERE id=?", [id], |r| {
            r.get(0)
        })
        .optional()?;
    if !matches!(actor, Actor::Operator)
        && !matches!(actor,Actor::Participant(p) if Some(p)==dispatcher.as_ref())
    {
        return Err(forbidden().1.into());
    }
    let row: Option<(String, String, String)> = db
        .query_row(
            "SELECT r.result,c.job,o.report FROM occurrences o JOIN calls c ON c.id=o.id
         JOIN calls r ON r.id=o.report JOIN assignments a ON a.invocation=o.id
         WHERE o.id=?1 AND o.issue=?2 AND o.definition=?3
         AND json_extract(o.request,'$.role')=?4 AND json_extract(a.settings,'$.id')=?4
         AND o.report=?5 AND c.state='succeeded' AND r.state='succeeded'
         AND r.tool='case.report.v1' AND r.job=c.job AND r.caller='assignment:'||o.id
         AND NOT EXISTS(SELECT 1 FROM cancelled_jobs WHERE job=c.job)",
            params![id, req.case, req.definition, req.writer, req.receipt],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()?;
    let (report, job, receipt) = row.ok_or("case fact needs exact settled authorized report")?;
    let report_value: Value = serde_json::from_str(&report)?;
    if !matches!(
        report_value["outcome"].as_str(),
        Some("passed" | "failed" | "blocked" | "clarification" | "mediate")
    ) || !report_value["detail"].is_string()
        || !report_value["evidence"].is_array()
    {
        return Err("invalid settled-report.v1 report".into());
    }
    let pin: String = db.query_row("SELECT coalesce(json_group_object(role,commit_id),'{}') FROM (SELECT role,commit_id FROM job_source_commits WHERE job=? ORDER BY role)",[job],|r|r.get(0))?;
    let handoff = case_records::read(db, &req.case, &format!("reviewed/handoff-{id}"), Some(1))?;
    let manifest = handoff.as_ref().map(|record| {
        json!({"handoff":{"case":record["case"],
        "section":record["section"],"revision":record["revision"],"sha256":record["sha256"]},
        "manifest":record["content"]["manifest"]})
    });
    let content = json!({"schema":"settled-report.v1","occurrence":id,"definition":req.definition,
        "role":req.writer,"report":receipt,"outcome":report_value["outcome"],
        "report_sha256":format!("{:x}",Sha256::digest(report.as_bytes())),
        "source_pin":serde_json::from_str::<Value>(&pin)?,"manifest_input":manifest});
    case_records::ensure_case(db, &req.case)?;
    let section = format!("reviewed/facts/{id}");
    if let Some(record) = case_records::read(db, &req.case, &section, Some(1))? {
        if record["content"] != content
            || record["writer"] != req.writer
            || record["receipt"] != receipt
            || record["source_pin"] != pin
        {
            return Err("settled case fact provenance changed".into());
        }
        return Ok(record);
    }
    case_records::put_validated(
        db,
        &req.case,
        &section,
        0,
        &content,
        &req.writer,
        Some(id),
        &pin,
        &receipt,
    )?;
    Ok(case_records::read(db, &req.case, &section, Some(1))?.ok_or("fact retention failed")?)
}

#[cfg(test)]
mod tests {
    use super::*;
    fn fixture() -> Connection {
        let db = Connection::open_in_memory().unwrap();
        db.execute_batch("CREATE TABLE calls(id TEXT PRIMARY KEY,job TEXT,input TEXT,state TEXT,tool TEXT,result TEXT,caller TEXT);
            CREATE TABLE job_source_commits(job TEXT,role TEXT,commit_id TEXT);
            CREATE TABLE assignments(invocation TEXT,settings TEXT);
            CREATE TABLE occurrences(id TEXT,issue TEXT,definition TEXT,dispatcher TEXT,request TEXT,report TEXT);
            CREATE TABLE cancelled_jobs(job TEXT);CREATE TABLE tools(id TEXT);CREATE TABLE job_actions(job TEXT,tool TEXT,role TEXT,operation TEXT);").unwrap();
        db.execute_batch(include_str!("case_records.sql")).unwrap();
        db.execute_batch("INSERT INTO calls VALUES('case','origin','{}','succeeded','intake','{}','owner');
            INSERT INTO calls VALUES('tester','jt','{}','succeeded','agent','{}','flow');
            INSERT INTO calls VALUES('report','jt','{}','succeeded','case.report.v1','{\"outcome\":\"passed\",\"detail\":\"verified\",\"evidence\":[]}','assignment:tester');
            INSERT INTO job_source_commits VALUES('jt','source','immutable-pin');
            INSERT INTO assignments VALUES('tester','{\"id\":\"tester.flow.v1\"}');
            INSERT INTO occurrences VALUES('tester','case','definition','flow-route','{\"role\":\"tester.flow.v1\"}','report');").unwrap();
        db
    }
    fn req() -> Requirement {
        Requirement {
            case: "case".into(),
            definition: "definition".into(),
            writer: "tester.flow.v1".into(),
            receipt: "report".into(),
            schema: "settled-report.v1".into(),
        }
    }
    #[test]
    fn real_core_receipt_attests_immutable_fact_and_denies_forgery() {
        let db = fixture();
        let actor = Actor::Participant("flow-route".into());
        let a = settled(&db, &actor, "tester", &req()).unwrap();
        assert_eq!(a["content"]["source_pin"]["source"], "immutable-pin");
        assert_eq!(a, settled(&db, &actor, "tester", &req()).unwrap());
        assert!(settled(
            &db,
            &Actor::Participant("other-flow".into()),
            "tester",
            &req()
        )
        .is_err());
        let mut wrong = req();
        wrong.writer = "reviewer.flow.v1".into();
        assert!(settled(&db, &actor, "tester", &wrong).is_err());
        wrong = req();
        wrong.receipt = "old-report".into();
        assert!(settled(&db, &actor, "tester", &wrong).is_err());
        wrong = req();
        wrong.schema = "draft/notes".into();
        assert!(settled(&db, &actor, "tester", &wrong).is_err());
        wrong = req();
        wrong.case = "unrelated".into();
        assert!(settled(&db, &actor, "tester", &wrong).is_err());
        db.execute("UPDATE calls SET state='running' WHERE id='report'", [])
            .unwrap();
        assert!(settled(&db, &actor, "tester", &req()).is_err());
        db.execute(
            "UPDATE calls SET state='succeeded',caller='assignment:forged' WHERE id='report'",
            [],
        )
        .unwrap();
        assert!(settled(&db, &actor, "tester", &req()).is_err());
    }
}
