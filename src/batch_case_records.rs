//! Consumer custody for a frozen batch. An index never upgrades draft evidence or approvals.
use crate::{case_records, store::Result};
use rusqlite::{params, Connection, OptionalExtension};
use serde_json::{json, Value};

fn artifact_references(value: &Value, out: &mut Vec<Value>) {
    if value["invocation"].is_string() && value["sha256"].is_string() && value["size"].is_number() {
        let reference=json!({"invocation":value["invocation"],"sha256":value["sha256"],"size":value["size"]});
        if !out.contains(&reference) { out.push(reference); }
    }
    match value { Value::Object(items)=>for child in items.values(){artifact_references(child,out)}, Value::Array(items)=>for child in items{artifact_references(child,out)}, _=>{} }
}

/// Deterministic Verify artifacts do not occur in assignment_calls. Retain only
/// the proof bound to accepted deployment/verification and independently read by
/// its Acceptor; a free-form reference must never extend case custody.
fn retain_verification_proof(db: &Connection, issue: &str, accepted: &Value) -> Result<()> {
    let Some(verification) = accepted["disposable_verification"].as_str() else { return Ok(()) };
    let raw: String = db.query_row(
        "SELECT result FROM calls WHERE id=? AND tool='maintenance.observe.v1' AND state='succeeded'",
        [verification], |r| r.get(0))?;
    let observed: Value = serde_json::from_str(&raw)?;
    let proof = &observed["probe_result"];
    if proof.is_null() { return Ok(()) } // Older routes may have no artifact proof.
    let (Some(proof_id), Some(sha), Some(size)) =
        (proof["invocation"].as_str(), proof["sha256"].as_str(), proof["size"].as_u64()) else {
        return Err("invalid accepted verification proof reference".into());
    };
    let linked: Option<(String,String)> = db.query_row(
        "SELECT d.result,p.result FROM calls v JOIN calls d ON d.id=?2
         JOIN occurrences a ON a.id=?3 AND a.issue=?4 AND a.report=?5
         JOIN calls ac ON ac.id=a.id AND ac.state='succeeded'
         JOIN calls report ON report.id=a.report AND report.tool='case.report.v1'
           AND report.state='succeeded' AND json_extract(report.result,'$.outcome')='passed'
         JOIN calls p ON p.id=?6 AND p.tool='artifact.put.v1' AND p.state='succeeded' AND p.artifact_sha256=?7
         WHERE v.id=?1 AND v.job='flow-deployment' AND d.job=v.job AND d.caller=v.caller
           AND d.tool='maintenance.deploy.v1' AND d.state='succeeded'
           AND json_extract(v.input,'$.deployment_receipt')=d.id
           AND json_extract(d.input,'$.publication_receipt')=?8
           AND json_extract(a.request,'$.role')='acceptor.flow.v1'
           AND EXISTS(SELECT 1 FROM assignment_calls link JOIN calls r ON r.id=link.invocation
             JOIN json_each(report.result,'$.evidence') e ON e.value=r.id
             WHERE link.assignment=a.id AND r.tool='artifact.read.v1' AND r.state='succeeded'
               AND json_extract(r.result,'$.reference.invocation')=p.id
               AND json_extract(r.result,'$.reference.sha256')=?7
               AND json_extract(r.result,'$.reference.size')=?9)",
        params![verification,accepted["disposable_deployment"].as_str(),
            accepted["disposable_occurrence"].as_str(),issue,accepted["disposable_acceptance"].as_str(),
            proof_id,sha,accepted["publication_receipt"].as_str(),size],
        |r| Ok((r.get(0)?,r.get(1)?))).optional()?;
    let (deployment, artifact) = linked.ok_or("verification proof lacks accepted receipt custody")?;
    let deployment: Value = serde_json::from_str(&deployment)?;
    if accepted["issue"] != issue || observed["passed"] != true
        || serde_json::from_str::<Value>(&artifact)? != *proof
        || observed["commit"] != accepted["publication"]["commit"]
        || observed["artifact_sha256"] != accepted["artifact_sha256"]
        || deployment["commit"] != observed["commit"]
        || deployment["artifact_sha256"] != observed["artifact_sha256"]
        || (observed["installed_checks"].is_object()
            && (observed["installed_checks"]["issue"] != issue
                || observed["installed_checks"]["definition"] != accepted["definition"]
                || observed["installed_checks"] != deployment["installed_checks"]))
    {
        return Err("verification proof differs from accepted member bindings".into());
    }
    let section = format!("reviewed/disposable-verification-proof-{verification}");
    let content = json!({"purpose":"installed_verification","artifact":proof,
        "verification":verification,"deployment":accepted["disposable_deployment"],
        "acceptance":accepted["disposable_acceptance"],"definition":accepted["definition"],
        "commit":observed["commit"],"artifact_sha256":observed["artifact_sha256"]});
    if let Some(previous) = case_records::read(db,issue,&section,Some(1))? {
        if previous["content"] != content { return Err("retained verification proof changed".into()) }
    } else {
        case_records::ensure_case(db,issue)?;
        case_records::put_validated(db,issue,&section,0,&content,"core:verification",
            accepted["disposable_occurrence"].as_str(),observed["commit"].as_str().unwrap_or(""),verification)?;
    }
    Ok(())
}

/// Called by placement only after eligibility, ownership and membership checks.
pub fn freeze(db: &Connection, job: &str, placement: u64, issue: &str) -> Result<()> {
    let accepted: String = db.query_row("SELECT member FROM production_eligibility WHERE issue=?", [issue], |r|r.get(0))?;
    let accepted: Value = serde_json::from_str(&accepted)?;
    let receipt = accepted["disposable_acceptance"].as_str().ok_or("missing acceptance")?;
    retain_verification_proof(db,issue,&accepted)?;
    let mut selected = Vec::new();
    artifact_references(&accepted,&mut selected);
    if let Some(id) = accepted["disposable_verification"].as_str() {
        let raw: String = db.query_row("SELECT result FROM calls WHERE id=? AND state='succeeded'",[id],|r|r.get(0))?;
        artifact_references(&serde_json::from_str::<Value>(&raw)?,&mut selected);
    }
    let manifest = crate::case_manifest::refresh(db, issue, receipt)?;
    let revision = manifest["revision"].as_u64().ok_or("missing manifest revision")?;
    let mut entries = Vec::new();
    let mut offset = 0;
    loop {
        let page = crate::case_manifest::catalog(db, issue, Some(revision), None, offset, 64)?;
        entries.extend(page["entries"].as_array().ok_or("missing manifest entries")?.iter().filter(|entry| selected.contains(&entry["reference"])).cloned());
        let Some(next) = page["next"].as_u64() else { break };
        offset = next as usize;
    }
    if selected.iter().any(|reference| !entries.iter().any(|entry| entry["reference"] == *reference)) {
        return Err("accepted member artifact absent from retained manifest".into());
    }
    let frozen = json!({"case":issue,"section":"reviewed/manifest","revision":revision,
        "sha256":manifest["sha256"],"entries":entries});
    db.execute("INSERT INTO batch_member_manifests VALUES(?,?,?,?)",params![job,placement,issue,frozen.to_string()])?;
    Ok(())
}

pub fn member(db: &Connection, job: &str, revision: u64, issue: &str) -> Result<Option<Value>> {
    let raw: Option<String> = db.query_row("SELECT m.manifest FROM batch_member_manifests m JOIN batch_placements p ON p.job=m.job AND p.revision=m.placement_revision AND p.issue=m.issue WHERE m.job=?1 AND m.issue=?2 AND p.revision<=?3 AND (p.removed_revision IS NULL OR p.removed_revision>?3)", params![job,issue,revision], |r|r.get(0)).optional()?;
    raw.map(|s|serde_json::from_str(&s).map_err(Into::into)).transpose()
}

/// Reattach provenance from the exact frozen member manifest named by a validated batch header.
pub fn catalogued_member_entries(db: &Connection, case: &str) -> Result<Vec<Value>> {
    let mut query = db.prepare(
        "SELECT r.content, e.value FROM case_record_revisions r
         JOIN batch_member_manifests m ON m.issue=json_extract(r.content,'$.case')
         JOIN json_each(m.manifest,'$.entries') e
         JOIN case_record_revisions retained ON retained.case_id=r.case_id
           AND retained.section=r.section||'-artifact-'||e.key
           AND retained.writer='production-batch' AND retained.revision=1
           AND json_extract(retained.content,'$.artifact')=json_extract(e.value,'$.reference')
           AND json_extract(retained.content,'$.purpose')=json_extract(e.value,'$.purpose')
         WHERE r.case_id=? AND r.writer='production-batch' AND r.revision=1
           AND r.section GLOB 'reviewed/frozen-member-*'
           AND json_extract(m.manifest,'$.revision')=json_extract(r.content,'$.revision')
           AND json_extract(m.manifest,'$.sha256')=json_extract(r.content,'$.sha256')
           AND json_array_length(m.manifest,'$.entries')=json_extract(r.content,'$.entries')
         GROUP BY r.section, e.key, e.value ORDER BY r.section, CAST(e.key AS INTEGER)",
    )?;
    let rows = query.query_map([case], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?;
    rows.map(|row| {
        let (header, entry) = row?;
        let header: Value = serde_json::from_str(&header)?;
        let mut entry: Value = serde_json::from_str(&entry)?;
        entry["frozen_member"] = json!({"case":header["case"],"section":header["section"],
            "revision":header["revision"],"sha256":header["sha256"]});
        Ok(entry)
    }).collect()
}

/// This entry point is reached only after production_batch validates the saved revision,
/// exact prior receipt, role, route and evidence. Never resolve identity from free-form context.
pub fn bind_validated(db: &Connection, occurrence: &str, batch: &Value) -> Result<()> {
    let Some(case) = batch["proof"]["generation"]["id"].as_str() else {
        if batch["members"].as_array().is_some_and(|members| members.iter().all(|m|m["case_manifest"].is_null())) { return Ok(()); }
        return Err("missing batch generation receipt".into());
    };
    case_records::ensure_case(db,case)?;
    db.execute("INSERT OR IGNORE INTO batch_case_occurrences VALUES(?,?)",params![occurrence,case])?;
    let bound: String = db.query_row("SELECT case_id FROM batch_case_occurrences WHERE occurrence=?",[occurrence],|r|r.get(0))?;
    if bound != case { return Err("batch occurrence already bound to another case".into()); }
    // Retain only the explicitly frozen catalog entries. Member case histories remain private.
    for (i, member) in batch["members"].as_array().ok_or("missing frozen members")?.iter().enumerate() {
        let frozen = &member["case_manifest"];
        if frozen.is_null() { continue; } // Legacy admitted batches retain existing scoped custody.
        let section = format!("reviewed/frozen-member-{i}");
        let header=json!({"case":frozen["case"],"section":frozen["section"],"revision":frozen["revision"],"sha256":frozen["sha256"],"entries":frozen["entries"].as_array().map(Vec::len)});
        if let Some(prior)=case_records::read(db,case,&section,Some(1))? {
            if prior["content"] != header { return Err("frozen member manifest changed".into()); }
        } else {
            case_records::put_validated(db,case,&section,0,&header,"production-batch",None,"",case)?;
        }
        for (n, entry) in frozen["entries"].as_array().ok_or("missing frozen catalog")?.iter().enumerate() {
            let artifact = &entry["reference"];
            if !artifact["invocation"].is_string() || !artifact["sha256"].is_string() || !artifact["size"].is_number() { continue; }
            let section = format!("reviewed/frozen-member-{i}-artifact-{n}");
            let content=json!({"member":member["issue"],"manifest_revision":frozen["revision"],"purpose":entry["purpose"],"artifact":artifact});
            if let Some(prior)=case_records::read(db,case,&section,Some(1))? {
                if prior["content"] != content { return Err("frozen batch artifact changed".into()); }
            } else {
                case_records::put_validated(db,case,&section,0,&content,"production-batch",None,"",case)?;
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn placement_revision_selects_historical_frozen_member() {
        let db=Connection::open_in_memory().unwrap();
        db.execute_batch("CREATE TABLE batch_placements(issue TEXT,job TEXT,revision INTEGER,removed_revision INTEGER); CREATE TABLE calls(id TEXT PRIMARY KEY); CREATE TABLE occurrences(id TEXT PRIMARY KEY); CREATE TABLE logical_cases(case_id TEXT PRIMARY KEY);").unwrap();
        db.execute_batch(include_str!("batch_case_records.sql")).unwrap();
        db.execute_batch("INSERT INTO calls VALUES('member'); INSERT INTO batch_placements VALUES('member','batch',1,3),('member','batch',4,NULL); INSERT INTO batch_member_manifests VALUES('batch',1,'member','{\"revision\":2}'),('batch',4,'member','{\"revision\":9}');").unwrap();
        assert_eq!(member(&db,"batch",2,"member").unwrap().unwrap()["revision"],2);
        assert!(member(&db,"batch",3,"member").unwrap().is_none());
        assert_eq!(member(&db,"batch",4,"member").unwrap().unwrap()["revision"],9);
        assert!(member(&db,"other",4,"member").unwrap().is_none());
        assert!(db.execute("UPDATE batch_member_manifests SET manifest='{}'",[]).is_err());
    }

    #[test]
    fn frozen_two_member_custody_survives_reopen_and_changed_draft() {
        let path=std::env::temp_dir().join(format!("ascin-batch-custody-{}.sqlite",std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos()));
        let db=Connection::open(&path).unwrap();
        db.execute_batch("CREATE TABLE calls(id TEXT PRIMARY KEY,input TEXT,job TEXT); CREATE TABLE job_source_commits(job TEXT,role TEXT,commit_id TEXT); CREATE TABLE occurrences(id TEXT PRIMARY KEY); CREATE TABLE tools(id TEXT); CREATE TABLE job_actions(job TEXT,tool TEXT,role TEXT,operation TEXT);").unwrap();
        db.execute_batch(include_str!("case_records.sql")).unwrap();
        db.execute_batch(include_str!("batch_case_records.sql")).unwrap();
        db.execute_batch("INSERT INTO calls VALUES('generation','{}','batch'),('one','{}','case'),('two','{}','case');
            INSERT INTO occurrences VALUES('implementer'),('acceptor');").unwrap();
        let artifact=|id:&str|json!({"invocation":id,"sha256":"a".repeat(64),"size":42});
        let batch=json!({"proof":{"generation":{"id":"generation"}},"members":[
            {"issue":"one","case_manifest":{"case":"one","section":"reviewed/manifest","revision":2,"sha256":"first","entries":[{"purpose":"installed_program","reference":artifact("p1"),
                "provenance":{"occurrence":"tester-one","receipt":"report-one","role":"tester.flow.v1","source":{"source":"exact-pin"}}}] }},
            {"issue":"two","case_manifest":{"case":"two","section":"reviewed/manifest","revision":3,"sha256":"second","entries":[{"purpose":"fixture","reference":artifact("p2")}] }}]});
        for member in batch["members"].as_array().unwrap() {
            db.execute("INSERT INTO batch_member_manifests VALUES('batch',1,?,?)",
                params![member["issue"].as_str(),member["case_manifest"].to_string()]).unwrap();
        }
        let mut neighbor = batch["members"][0]["case_manifest"].clone();
        neighbor["entries"][0]["reference"] = artifact("foreign-p1");
        db.execute("INSERT INTO batch_member_manifests VALUES('foreign-batch',1,'one',?)",
            [neighbor.to_string()]).unwrap();
        bind_validated(&db,"implementer",&batch).unwrap();
        drop(db); // A fresh assignment has no retained worker scratch or process state.
        let db=Connection::open(&path).unwrap();
        bind_validated(&db,"acceptor",&batch).unwrap();
        assert_eq!(db.query_row("SELECT count(DISTINCT case_id) FROM batch_case_occurrences",[],|r|r.get::<_,u64>(0)).unwrap(),1);
        let record=case_records::read(&db,"generation","reviewed/frozen-member-0-artifact-0",Some(1)).unwrap().unwrap();
        assert_eq!(record["content"]["artifact"],artifact("p1"));
        assert_eq!(record["content"]["manifest_revision"],2);
        let entries = catalogued_member_entries(&db,"generation").unwrap();
        assert_eq!(entries.len(),2);
        assert_eq!(entries[0]["reference"],artifact("p1"));
        assert_eq!(entries[0]["provenance"],batch["members"][0]["case_manifest"]["entries"][0]["provenance"]);
        assert_eq!(entries[0]["frozen_member"]["revision"],2);
        assert!(catalogued_member_entries(&db,"foreign").unwrap().is_empty());
        assert!(case_records::read(&db,"generation","reviewed/frozen-member-2",None).unwrap().is_none());
        // Altering caller data cannot replace previously retained reviewed custody.
        let mut changed=batch.clone(); changed["members"][0]["case_manifest"]["entries"][0]["reference"]=artifact("draft-new");
        assert!(bind_validated(&db,"acceptor",&changed).is_err());
        assert_eq!(case_records::read(&db,"generation","reviewed/frozen-member-0-artifact-0",Some(1)).unwrap().unwrap(),record);
        assert!(db.execute("DELETE FROM batch_case_occurrences",[]).is_err());

        drop(db); std::fs::remove_file(path).unwrap();
    }
}
