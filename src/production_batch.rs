//! Core admission, serialization and receipts for Flow's explicitly selected production batches.
use crate::{
    bridges::writable, internal,
    participants::{forbidden, Actor},
    store::{self, Admission},
    validate_id, HttpError, Hub,
};
use axum::{
    extract::{Path, State},
    http::StatusCode,
    Extension, Json,
};
use rusqlite::{params, Connection, OptionalExtension};
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

const DISPOSABLE_JOB: &str = "flow-deployment";
const PRODUCTION_JOB: &str = "flow-production-batch-deployment";
const GENERATION: &str = "maintenance.batch-generation.v1";
const PREPARE: &str = "maintenance.batch-prepare.v1";
const VERIFY: &str = "maintenance.batch-verify.v1";
const PROMOTE: &str = "maintenance.batch-promote.v1";
const RECOVER: &str = "maintenance.batch-recover.v1";
const TERMINAL: &str = "'accepted','recovered','rejected'";

pub(crate) fn reserved(tool: &str) -> bool {
    matches!(tool, GENERATION | PREPARE | VERIFY | PROMOTE | RECOVER)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Eligibility {
    publication: String,
    deployment: String,
    verification: String,
    acceptance: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Trigger {
    issues: Vec<String>,
    expected_generation: u64,
}

fn conflict(message: &str) -> HttpError {
    (StatusCode::CONFLICT, message.into())
}

fn missing() -> HttpError {
    (StatusCode::NOT_FOUND, "unknown production batch".into())
}

fn operator(actor: &Actor) -> Result<(), HttpError> {
    if matches!(actor, Actor::Operator) {
        Ok(())
    } else {
        Err(forbidden())
    }
}

fn flow(db: &Connection, actor: &Actor) -> Result<(), HttpError> {
    if matches!(actor, Actor::Participant(_)) && actor.job(db, DISPOSABLE_JOB).map_err(internal)? {
        Ok(())
    } else {
        Err(forbidden())
    }
}

fn hex(value: &Value, sizes: &[usize]) -> bool {
    value.as_str().is_some_and(|s| {
        sizes.contains(&s.len()) && s.bytes().all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
    })
}

fn settled(db: &Connection, id: &str, tool: &str) -> Result<Value, HttpError> {
    let receipt = store::receipt(db, id).map_err(internal)?
        .filter(|r| r.tool == tool && r.state == "succeeded")
        .ok_or_else(|| conflict("required evidence is missing or unsettled"))?;
    receipt.result.ok_or_else(|| conflict("required evidence has no result"))
}

pub async fn eligible(
    State(hub): State<Hub>,
    Extension(actor): Extension<Actor>,
    Path(issue): Path<String>,
    Json(input): Json<Eligibility>,
) -> Result<Json<Value>, HttpError> {
    let mut db = hub.db.lock().unwrap();
    let tx = db.transaction().map_err(internal)?;
    flow(&tx, &actor)?;
    writable(&tx)?;
    let prepared = crate::case_check::disposable_build(&tx, &input.publication).map_err(internal)?;
    let (reference, publication) = match prepared {
        Some((ref owner, ref candidate)) if owner == &issue =>
            (candidate["check"].as_str().unwrap_or_default().to_owned(), candidate.clone()),
        Some(_) => return Err(conflict("reviewed build belongs to a different issue")),
        None => (input.publication.clone(), settled(&tx, &input.publication, "case.publish.v1")?),
    };
    let related: Option<(String, String, String)> = tx.query_row(
        "SELECT a.id,a.definition,a.dispatcher FROM occurrences a
         JOIN calls origin ON origin.id=a.issue AND origin.tool='flow.start.v1' AND origin.state='succeeded'
         JOIN calls report ON report.id=a.report AND report.state='succeeded'
         JOIN assignment_calls ap ON ap.invocation=?3
         JOIN occurrences p ON p.id=ap.assignment AND p.issue=a.issue
           AND json_extract(p.request,'$.role')=CASE WHEN ?4 THEN 'reviewer.flow.v1' ELSE 'implementer.flow.v1' END
         JOIN calls pub_report ON pub_report.id=p.report AND pub_report.state='succeeded'
         JOIN json_each(pub_report.result,'$.evidence') e ON e.value=?3
         WHERE a.issue=?1 AND a.report=?2 AND json_extract(a.request,'$.role')='acceptor.flow.v1' AND p.rowid<a.rowid
           AND json_extract(report.result,'$.outcome')='passed'
           AND json_extract(pub_report.result,'$.outcome')='passed'",
        params![issue, input.acceptance, reference, prepared.is_some()],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
    ).optional().map_err(internal)?;
    let (acceptor, definition, dispatcher) = related
        .ok_or_else(|| conflict("publication and disposable acceptance must belong to the same issue"))?;
    let deployment = settled(&tx, &input.deployment, "maintenance.deploy.v1")?;
    let verification = settled(&tx, &input.verification, "maintenance.observe.v1")?;
    let links: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM calls d JOIN calls v ON v.id=?2
           WHERE d.id=?1 AND d.job=?4 AND v.job=d.job AND d.caller=?5 AND v.caller=d.caller
           AND json_extract(d.input,'$.publication_receipt')=?3
           AND json_extract(v.input,'$.deployment_receipt')=d.id)",
        params![input.deployment, input.verification, input.publication, DISPOSABLE_JOB, actor.label()],
        |r| r.get(0),
    ).map_err(internal)?;
    if !links || !hex(&publication["base"], &[40, 64]) || !hex(&publication["commit"], &[40, 64])
        || !hex(&verification["artifact_sha256"], &[64])
        || publication["commit"] != deployment["commit"] || deployment["commit"] != verification["commit"]
        || deployment["artifact_sha256"] != verification["artifact_sha256"]
        || (!publication["artifact_sha256"].is_null()
            && publication["artifact_sha256"] != verification["artifact_sha256"])
    {
        return Err(conflict("disposable receipts do not verify the reviewed publication"));
    }
    let member = json!({
        "issue": issue, "definition": definition, "dispatcher": dispatcher,
        "publication_receipt": input.publication, "publication": publication,
        "disposable_deployment": input.deployment, "disposable_verification": input.verification,
        "disposable_acceptance": input.acceptance, "disposable_occurrence": acceptor,
        "artifact_sha256": verification["artifact_sha256"],
    });
    let changed = tx.execute(
        "INSERT INTO production_eligibility VALUES(?1,?2)
         ON CONFLICT(issue) DO UPDATE SET issue=excluded.issue WHERE member=excluded.member",
        params![issue, member.to_string()],
    ).map_err(internal)?;
    if changed != 1 {
        return Err(conflict("different eligibility evidence is already recorded for this issue"));
    }
    tx.commit().map_err(internal)?;
    Ok(Json(member))
}

fn get_in(db: &Connection, id: &str) -> Result<Option<Value>, HttpError> {
    let data = db.query_row(
        "SELECT request,members,disposable_revision,production_revision,stage,proof,detail
         FROM production_batches WHERE id=?",
        [id],
        |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?, row.get::<_, i64>(2)?,
            row.get::<_, i64>(3)?, row.get::<_, String>(4)?, row.get::<_, String>(5)?, row.get::<_, String>(6)?)),
    ).optional().map_err(internal)?;
    data.map(|(request, members, disposable, production, stage, proof, detail)| {
        Ok(json!({"id":id, "request":decode(&request)?, "members":decode(&members)?,
            "disposable_revision":disposable, "production_revision":production,
            "stage":stage, "proof":decode(&proof)?, "detail":detail}))
    }).transpose()
}

fn decode(raw: &str) -> Result<Value, HttpError> {
    serde_json::from_str(raw).map_err(internal)
}

fn binding(db: &Connection, job: &str) -> Result<(String, i64), HttpError> {
    db.query_row(
        "SELECT j.receiver,r.serving FROM jobs j JOIN connector_receivers r ON r.receiver=j.receiver
         JOIN connector_bindings b ON b.receiver=j.receiver AND b.revision=r.serving
         JOIN receiver_credentials c ON c.receiver=r.receiver
         WHERE j.id=? AND b.confirmation IS NOT NULL AND NOT b.revoked",
        [job],
        |r| Ok((r.get(0)?, r.get(1)?)),
    ).optional().map_err(internal)?
        .ok_or_else(|| conflict("batch requires enrolled disposable and production receivers"))
}

pub async fn admit(
    State(hub): State<Hub>,
    Extension(actor): Extension<Actor>,
    Path(id): Path<String>,
    Json(input): Json<Trigger>,
) -> Result<Json<Value>, HttpError> {
    let mut db = hub.db.lock().unwrap();
    let tx = db.transaction().map_err(internal)?;
    let batch = admit_in(&tx, &actor, &id, input)?;
    tx.commit().map_err(internal)?;
    Ok(Json(batch))
}

fn admit_in(db: &Connection, actor: &Actor, id: &str, input: Trigger) -> Result<Value, HttpError> {
    operator(actor)?;
    validate_id(id)?;
    if input.issues.is_empty() || input.issues.len() > 16 || input.expected_generation >= i64::MAX as u64 {
        return Err((StatusCode::BAD_REQUEST, "expected 1-16 distinct issues and a valid generation".into()));
    }
    let mut unique = std::collections::HashSet::new();
    for issue in &input.issues {
        validate_id(issue)?;
        if !unique.insert(issue) {
            return Err((StatusCode::BAD_REQUEST, "duplicate issue in selection".into()));
        }
    }
    let request = json!({"issues":input.issues,"expected_generation":input.expected_generation});
    if let Some(prior) = get_in(db, id)? {
        return if prior["request"] == request {
            Ok(prior)
        } else {
            Err(conflict("trigger ID is already bound to a different selection or generation"))
        };
    }
    // Trigger admission needs no target call and is safe during an active production rollout.
    writable(db)?;
    let (disposable, disposable_revision) = binding(db, DISPOSABLE_JOB)?;
    let (production, production_revision) = binding(db, PRODUCTION_JOB)?;
    if disposable == production {
        return Err(conflict("batch receivers must be separate"));
    }
    let mut members = Vec::new();
    for issue in &input.issues {
        let member: String = db.query_row(
            "SELECT e.member FROM production_eligibility e JOIN calls c ON c.id=e.issue
             WHERE e.issue=?1 AND NOT EXISTS(SELECT 1 FROM cancelled_jobs WHERE job=c.job)
             AND NOT EXISTS(SELECT 1 FROM production_batches b, json_each(b.members) m
                WHERE json_extract(m.value,'$.issue')=e.issue AND b.stage NOT IN ('recovered','rejected'))",
            [issue], |r| r.get(0),
        ).optional().map_err(internal)?
            .ok_or_else(|| conflict("every selected issue must be eligible and available"))?;
        members.push(decode(&member)?);
    }
    db.execute(
        "INSERT INTO production_batches(id,request,members,disposable_revision,production_revision) VALUES(?,?,?,?,?)",
        params![id, request.to_string(), json!(members).to_string(), disposable_revision, production_revision],
    ).map_err(internal)?;
    get_in(db, id)?.ok_or_else(missing)
}

pub async fn get(
    State(hub): State<Hub>,
    Extension(actor): Extension<Actor>,
    Path(id): Path<String>,
) -> Result<Json<Value>, HttpError> {
    operator(&actor)?;
    let db = hub.db.lock().unwrap();
    let mut batch = get_in(&db, &id)?.ok_or_else(missing)?;
    if batch["stage"] == "accepting" {
        member_work(&db, &mut batch)?;
    }
    Ok(Json(batch))
}

pub async fn issue_batches(
    State(hub): State<Hub>,
    Extension(actor): Extension<Actor>,
    Path(issue): Path<String>,
) -> Result<Json<Value>, HttpError> {
    let db = hub.db.lock().unwrap();
    flow(&db, &actor)?;
    let mut query = db.prepare(
        "SELECT b.id FROM production_batches b, json_each(b.members) m
         WHERE json_extract(m.value,'$.issue')=? ORDER BY b.rowid"
    ).map_err(internal)?;
    let ids = query.query_map([&issue], |r| r.get::<_, String>(0)).map_err(internal)?;
    let batches = ids.map(|id| {
        let batch = get_in(&db, &id.map_err(internal)?)?.ok_or_else(missing)?;
        Ok(json!({
            "id":batch["id"], "stage":batch["stage"], "detail":batch["detail"],
            "expected_generation":batch["request"]["expected_generation"],
            "acceptance":batch["proof"]["acceptances"][issue.as_str()],
        }))
    }).collect::<Result<Vec<_>, HttpError>>()?;
    if batches.is_empty() {
        let acceptance = db.query_row(
            "SELECT json_extract(member,'$.disposable_acceptance')
             FROM production_eligibility WHERE issue=?",
            [&issue], |row| row.get::<_, Option<String>>(0),
        ).optional().map_err(internal)?.flatten();
        if let Some(receipt) = acceptance {
            return Ok(Json(json!({
                "batches": batches,
                "waiting": {
                    "message": "Waiting for an explicit production batch",
                    "disposable_acceptance": receipt,
                },
            })));
        }
    }
    Ok(Json(Value::Array(batches)))
}

fn operation_id(batch: &str, stage: &str, suffix: &str) -> String {
    let digest = format!("{:x}", Sha256::digest(json!([batch, stage, suffix]).to_string().as_bytes()));
    format!("batch-op-{}", &digest[..40])
}

fn call(
    db: &Connection,
    batch: &Value,
    stage: &str,
    tool: &str,
    input: Value,
) -> Result<Option<Value>, HttpError> {
    let id = batch["id"].as_str().ok_or_else(missing)?;
    let suffix = if stage == "recover" {
        batch["proof"]["recovery_request"].as_str().unwrap_or("")
    } else {
        ""
    };
    let invocation = operation_id(id, stage, suffix);
    if let Some(receipt) = store::receipt(db, &invocation).map_err(internal)? {
        return match receipt.state.as_str() {
            "remote-queued" | "remote-running" => Ok(None),
            _ => Ok(Some(json!({"id":invocation,"state":receipt.state,
                "result":receipt.result,"detail":receipt.detail}))),
        };
    }
    let (job, revision) = if matches!(tool, PREPARE | VERIFY) {
        (DISPOSABLE_JOB, &batch["disposable_revision"])
    } else {
        (PRODUCTION_JOB, &batch["production_revision"])
    };
    if binding(db, job)?.1 != revision.as_i64().ok_or_else(missing)? {
        return Err(conflict("enrolled receiver revision changed during production batch"));
    }
    match store::admit_batch_operation(db, &invocation, tool, job, &input).map_err(internal)? {
        Admission::Accepted(_) => Ok(None),
        Admission::Draining => Err(crate::draining()),
        Admission::Unselected => Err((StatusCode::SERVICE_UNAVAILABLE, "batch receiver unavailable".into())),
        _ => Err(conflict("batch operation is outside the enrolled receiver contract")),
    }
}

fn selected(value: &Value) -> bool {
    value["generation"].as_u64().is_some_and(|n| n < i64::MAX as u64)
        && hex(&value["artifact_sha256"], &[64])
        && hex(&value["commit"], &[40, 64])
        && value["deployment"].as_str().is_some_and(|s| !s.is_empty())
}

fn set(db: &Connection, batch: &Value, stage: &str, detail: &str) -> Result<(), HttpError> {
    db.execute("UPDATE production_batches SET stage=?,proof=?,detail=? WHERE id=?",
        params![stage, batch["proof"].to_string(), detail, batch["id"].as_str()])
        .map_err(internal)?;
    Ok(())
}

fn member_receipts(db: &Connection, batch: &mut Value) -> Result<bool, HttpError> {
    let mut receipts = serde_json::Map::new();
    let mut complete = true;
    for member in batch["members"].as_array().ok_or_else(missing)? {
        let issue = member["issue"].as_str().ok_or_else(missing)?;
        let key = member["production_occurrence"].as_str().ok_or_else(missing)?;
        let result: Option<(String, Option<String>, Option<String>, Option<String>)> = db.query_row(
            "SELECT a.state,o.report,r.result,a.detail FROM occurrences o JOIN calls a ON a.id=o.id
             LEFT JOIN calls r ON r.id=o.report AND r.state='succeeded'
             WHERE o.id=?1 AND o.issue=?2 AND json_extract(o.request,'$.role')='production-acceptor.flow.v1'
               AND o.dispatcher=?3
               AND json_extract(json_extract(o.request,'$.instructions'),'$.production')=json(?4)",
            params![key, issue, member["dispatcher"].as_str(), batch["proof"]["production"].to_string()],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        ).optional().map_err(internal)?;
        let (id, report) = match result {
            Some((state, Some(id), Some(report), _)) if state == "succeeded" => (id, decode(&report)?),
            Some((state, _, _, detail)) if matches!(state.as_str(),
                "failed" | "interrupted" | "cancelled" | "expired" | "succeeded") => {
                (key.to_owned(), json!({"outcome":"failed","detail":detail.unwrap_or(state)}))
            }
            _ => {
                complete = false;
                continue;
            }
        };
        receipts.insert(issue.into(), json!({
            "id":id,"occurrence":key,"batch":batch["id"],
            "generation":batch["proof"]["production"]["generation"],
            "artifact_sha256":batch["proof"]["production"]["artifact_sha256"],
            "report":report,
        }));
    }
    batch["proof"]["acceptances"] = Value::Object(receipts);
    Ok(complete)
}

fn member_work(db: &Connection, batch: &mut Value) -> Result<(), HttpError> {
    let id = batch["id"].as_str().ok_or_else(missing)?.to_owned();
    for member in batch["members"].as_array_mut().ok_or_else(missing)? {
        let issue = member["issue"].as_str().ok_or_else(missing)?;
        let digest = format!("{:x}", Sha256::digest(json!([id, issue]).to_string().as_bytes()));
        let key = format!("occ-batch-{}", &digest[..32]);
        let parent: Option<String> = db.query_row(
            "SELECT o.id FROM occurrences o WHERE o.issue=?1 AND o.id<>?2
             ORDER BY o.rowid DESC LIMIT 1",
            params![issue, key], |r| r.get(0),
        ).optional().map_err(internal)?;
        member["production_occurrence"] = json!(key);
        member["production_parent"] = json!(parent);
    }
    Ok(())
}

fn member_cancelled(db: &Connection, stage: &str, args: &Value) -> Result<bool, HttpError> {
    let cancelled: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM json_each(?1) m JOIN calls c ON c.id=json_extract(m.value,'$.issue')
           JOIN cancelled_jobs j ON j.job=c.job)",
        [args["members"].to_string()], |r| r.get(0),
    ).map_err(internal)?;
    if !cancelled {
        return Ok(false);
    }
    // A promotion may already be in flight. Reconcile its original receipt first.
    if stage == "promote" {
        let id = args["id"].as_str().ok_or_else(missing)?;
        if store::receipt(db, &operation_id(id, stage, "")).map_err(internal)?.is_some() {
            return Ok(false);
        }
    }
    Ok(true)
}

fn progress(db: &Connection, state: &std::path::Path, batch: &mut Value) -> Result<(), HttpError> {
    let id = batch["id"].as_str().ok_or_else(missing)?.to_owned();
    let stage = batch["stage"].as_str().ok_or_else(missing)?.to_owned();
    if stage == "queued" {
        return set(db, batch, "generation", "");
    }
    if matches!(stage.as_str(), "generation" | "prepare" | "verify" | "promote")
        && member_cancelled(db, &stage, batch)?
    {
        return set(db, batch, "rejected", "selected issue cancelled before production dispatch");
    }
    if stage == "accepting" {
        member_work(db, batch)?;
        let complete = member_receipts(db, batch)?;
        if member_cancelled(db, &stage, batch)? {
            return set(db, batch, "recover", "selected issue cancelled during production acceptance");
        }
        if complete {
            let passed = batch["proof"]["acceptances"].as_object().ok_or_else(missing)?
                .values().all(|r| r["report"]["outcome"] == "passed");
            return if passed {
                set(db, batch, "accepted", "")
            } else {
                set(db, batch, "recover", "member acceptance did not pass")
            };
        }
        return set(db, batch, "accepting", "");
    }
    if stage == "recover" && batch["proof"]["recovery_error"] == true {
        return Ok(());
    }

    let expected = batch["request"]["expected_generation"].clone();
    let source = batch["proof"]["source"].clone();
    let previous = batch["proof"]["previous"].clone();
    let prepared = batch["proof"]["prepare"].clone();
    let verified = batch["proof"]["verify"].clone();
    let artifact = &verified["result"]["artifact_sha256"];
    let promotion = batch["proof"]["promote"].clone();
    let manifest = format!("{:x}", Sha256::digest(batch["members"].to_string().as_bytes()));
    let (tool, args) = match stage.as_str() {
        "generation" | "observe" => (GENERATION, json!({"batch":id,"phase":stage})),
        "prepare" => (PREPARE, json!({"batch":id,"source":source,"membership_sha256":manifest,"members":batch["members"]})),
        "verify" => (VERIFY, json!({"batch":id,"source":source,"deployment":prepared["id"],
            "artifact_sha256":prepared["result"]["artifact_sha256"],"membership_sha256":manifest,"members":batch["members"]})),
        "promote" => (PROMOTE, json!({"batch":id,"source":source,"expected_generation":expected,
            "previous":previous,"artifact_sha256":artifact,"disposable_verification":verified["id"]})),
        "recover" => (RECOVER, json!({"batch":id,"previous":previous,"promotion":promotion["id"],
            "artifact_sha256":artifact})),
        _ => return Err(internal("unknown production batch stage")),
    };
    let Some(receipt) = call(db, batch, &stage, tool, args)? else {
        return Ok(());
    };
    let result = &receipt["result"];
    let success = receipt["state"] == "succeeded" && result["batch"] == id;
    if stage == "recover" {
        let attempt = batch["proof"]["recovery_request"].as_str().unwrap_or("").to_owned();
        batch["proof"]["recoveries"][if attempt.is_empty() {"initial"} else {&attempt}] = receipt.clone();
        let current = &result["selected"];
        if success && selected(current) &&
            (result["resolution"] == "no-effect"
                || (result["resolution"] == "restored" && current["commit"] == previous["commit"]
                    && current["artifact_sha256"] == previous["artifact_sha256"]
                    && current["generation"].as_u64() >= previous["generation"].as_u64()))
        {
            return set(db, batch, "recovered", "production recovery confirmed by receiver");
        }
        batch["proof"]["recovery_error"] = json!(true);
        return set(db, batch, "recover", "recovery remains unresolved; explicit recovery retry required");
    }
    batch["proof"][stage.as_str()] = receipt.clone();
    match stage.as_str() {
        "generation" if success && selected(&result["selected"]) => {
            let selection = &result["selected"];
            if selection["generation"] != expected {
                return set(db, batch, "rejected", "stale expected generation; submit a fresh explicit trigger");
            }
            batch["proof"]["previous"] = selection.clone();
            let members = batch["members"].as_array().ok_or_else(missing)?.iter().map(|m| {
                Ok((m["publication"]["base"].as_str().ok_or_else(missing)?.to_owned(),
                    m["publication"]["commit"].as_str().ok_or_else(missing)?.to_owned()))
            }).collect::<Result<Vec<_>, HttpError>>()?;
            let repo: String = db.query_row("SELECT path FROM workspace", [], |row| row.get(0)).map_err(internal)?;
            match crate::git::compose(
                std::path::Path::new(&repo),
                &state.join("checkouts").join(format!("batch-{id}.index")),
                selection["commit"].as_str().ok_or_else(missing)?, &members,
            ) {
                Ok(commit) => {
                    batch["proof"]["source"] = json!(commit);
                    set(db, batch, "prepare", "")
                }
                Err(error) => set(db, batch, "rejected", &format!("could not combine reviewed inputs: {error}")),
            }
        }
        "prepare" if success && result["commit"] == source && result["membership_sha256"] == manifest
            && hex(&result["artifact_sha256"], &[64]) => {
            set(db, batch, "verify", "")
        }
        "verify" if success && result["commit"] == source && result["verified"] == true
            && result["membership_sha256"] == manifest
            && result["artifact_sha256"] == prepared["result"]["artifact_sha256"]
            && result["deployment"] == prepared["id"] =>
        {
            set(db, batch, "promote", "")
        }
        "promote" if success && selected(&result["selected"])
            && result["selected"]["generation"].as_u64() == expected.as_u64().map(|n| n + 1)
            && result["selected"]["commit"] == source && &result["selected"]["artifact_sha256"] == artifact
            && result["selected"]["deployment"] == receipt["id"] =>
        {
            set(db, batch, "observe", "")
        }
        "observe" if success && result["selected"] == promotion["result"]["selected"] => {
            batch["proof"]["production"] = json!({"batch":id,"observation":receipt["id"],
                "generation":result["selected"]["generation"],"commit":source,"artifact_sha256":artifact,
                "deployment":promotion["id"]});
            set(db, batch, "accepting", "")
        }
        "promote" | "observe" => set(db, batch, "recover", "production effects require reconciliation"),
        _ => set(db, batch, "rejected", "required generation or disposable verification evidence did not match"),
    }
}

fn next(db: &Connection) -> Result<Option<String>, HttpError> {
    db.query_row(
        &format!("SELECT id FROM production_batches WHERE stage NOT IN ({TERMINAL})
         ORDER BY stage='queued',rowid LIMIT 1"), [], |r| r.get(0),
    ).optional().map_err(internal)
}

pub async fn advance(
    State(hub): State<Hub>,
    Extension(actor): Extension<Actor>,
) -> Result<Json<Value>, HttpError> {
    let mut db = hub.db.lock().unwrap();
    let tx = db.transaction().map_err(internal)?;
    flow(&tx, &actor)?;
    writable(&tx)?;
    let id = next(&tx)?;
    let Some(id) = id else {
        return Ok(Json(Value::Null));
    };
    let mut batch = get_in(&tx, &id)?.ok_or_else(missing)?;
    progress(&tx, &hub.state, &mut batch)?;
    let mut updated = get_in(&tx, &id)?.ok_or_else(missing)?;
    if updated["stage"] == "accepting" {
        member_work(&tx, &mut updated)?;
    }
    tx.commit().map_err(internal)?;
    Ok(Json(updated))
}

pub async fn retry_recovery(
    State(hub): State<Hub>,
    Extension(actor): Extension<Actor>,
    Path((id, request)): Path<(String, String)>,
) -> Result<Json<Value>, HttpError> {
    operator(&actor)?;
    validate_id(&request)?;
    let db = hub.db.lock().unwrap();
    writable(&db)?;
    let mut batch = get_in(&db, &id)?.ok_or_else(missing)?;
    if batch["proof"]["recovery_request"] == request || !batch["proof"]["recoveries"][request.as_str()].is_null() {
        return Ok(Json(batch));
    }
    if batch["stage"] != "recover" || batch["proof"]["recovery_error"] != true || request == "initial" {
        return Err(conflict("there is no failed recovery to retry"));
    }
    batch["proof"]["recovery_request"] = json!(request);
    batch["proof"]["recovery_error"] = json!(false);
    set(&db, &batch, "recover", "explicit recovery retry admitted")?;
    get_in(&db, &id)?.map(Json).ok_or_else(missing)
}

pub(crate) fn acceptance_context(
    db: &Connection,
    occurrence: &str,
    issue: &str,
    dispatcher: &str,
    definition: &str,
    instructions: &str,
) -> Result<String, HttpError> {
    let context: Value = serde_json::from_str(instructions)
        .map_err(|_| conflict("production acceptance requires batch instructions"))?;
    let id = context["production"]["batch"].as_str().ok_or_else(forbidden)?;
    let mut batch = get_in(db, id)?.filter(|b| b["stage"] == "accepting").ok_or_else(forbidden)?;
    if batch["proof"]["production"] != context["production"] {
        return Err(forbidden());
    }
    member_work(db, &mut batch)?;
    let matches = batch["members"].as_array().ok_or_else(missing)?.iter().any(|m| {
        m["issue"] == issue && m["definition"] == definition && m["dispatcher"] == dispatcher
            && m["production_occurrence"] == occurrence
            && m["disposable_acceptance"] == context["disposable_acceptance"]
    });
    if !matches {
        return Err(forbidden());
    }
    batch["proof"]["production"]["observation"].as_str().map(str::to_owned).ok_or_else(missing)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_db() -> Connection {
        let db = Connection::open_in_memory().unwrap();
        db.execute_batch(
            "CREATE TABLE calls(id TEXT PRIMARY KEY, job TEXT, state TEXT, result TEXT, detail TEXT);
             CREATE TABLE occurrences(id TEXT, issue TEXT, dispatcher TEXT, request TEXT, report TEXT);
             CREATE TABLE cancelled_jobs(job TEXT);
             CREATE TABLE rollout_gate(singleton INTEGER);
             CREATE TABLE jobs(id TEXT, receiver TEXT);
             CREATE TABLE connector_receivers(receiver TEXT, serving INTEGER);
             CREATE TABLE connector_bindings(receiver TEXT, revision INTEGER, confirmation TEXT, revoked INTEGER);
             CREATE TABLE receiver_credentials(receiver TEXT);
             INSERT INTO jobs VALUES ('flow-deployment','disposable'),
                 ('flow-production-batch-deployment','isolated');
             INSERT INTO connector_receivers VALUES ('disposable',1),('isolated',2);
             INSERT INTO connector_bindings VALUES ('disposable',1,'connector',0),('isolated',2,'connector',0);
             INSERT INTO receiver_credentials VALUES ('disposable'),('isolated');",
        ).unwrap();
        db.execute_batch(include_str!("production_batch.sql")).unwrap();
        db
    }

    fn eligible_issue(db: &Connection, issue: &str, publication: &str) {
        let member = json!({"issue":issue,"dispatcher":"flow-route","publication_receipt":publication});
        db.execute("INSERT INTO calls(id,job) VALUES (?1,?1)", [issue]).unwrap();
        db.execute("INSERT INTO production_eligibility VALUES (?,?)",
            params![issue, member.to_string()]).unwrap();
    }

    fn trigger(issues: &[&str], generation: u64) -> Trigger {
        Trigger { issues: issues.iter().map(|s| (*s).into()).collect(), expected_generation: generation }
    }

    #[test]
    fn explicit_trigger_freezes_the_exact_eligible_selection_through_recovery() {
        let db = test_db();
        let operator = Actor::Operator;
        eligible_issue(&db, "alpha", "alpha-review");
        eligible_issue(&db, "beta", "beta-review");
        eligible_issue(&db, "gamma", "gamma-review");
        assert_eq!(next(&db).unwrap(), None);
        assert_eq!(admit_in(&db, &Actor::Participant("unprivileged".into()), "first",
            trigger(&["alpha"], 7)).unwrap_err().0, StatusCode::FORBIDDEN);
        assert_eq!(admit_in(&db, &operator, "first", trigger(&[], 7)).unwrap_err().0,
            StatusCode::BAD_REQUEST);
        assert!(admit_in(&db, &operator, "first", trigger(&["alpha", "unknown"], 7)).is_err());
        let first = admit_in(&db, &operator, "first", trigger(&["alpha","beta"], 7)).unwrap();
        set(&db, &first, "accepting", "").unwrap();
        let second = admit_in(&db, &operator, "second", trigger(&["gamma"], 7)).unwrap();
        eligible_issue(&db, "late", "late-review");
        assert_eq!(admit_in(&db, &operator, "second", trigger(&["gamma"], 7)).unwrap(), second);
        assert!(admit_in(&db, &operator, "second", trigger(&["gamma","late"], 7)).is_err());
        assert!(admit_in(&db, &operator, "second", trigger(&["gamma"], 8)).is_err());
        assert_eq!(get_in(&db, "first").unwrap().unwrap()["members"], first["members"]);
        assert_eq!(second["members"][0]["publication_receipt"], "gamma-review");
        assert_eq!(next(&db).unwrap().as_deref(), Some("first"));
        set(&db, &first, "recover", "").unwrap();
        assert_eq!(next(&db).unwrap().as_deref(), Some("first"));
        set(&db, &first, "recovered", "").unwrap();
        assert_eq!(next(&db).unwrap().as_deref(), Some("second"));
        assert_eq!(get_in(&db, "second").unwrap(), Some(second));
    }

    #[test]
    fn individual_receipts_share_the_observed_generation_and_remain_distinct() {
        let db = test_db();
        eligible_issue(&db, "alpha", "alpha-review");
        eligible_issue(&db, "beta", "beta-review");
        let mut batch = admit_in(&db, &Actor::Operator, "first", trigger(&["alpha","beta"], 7)).unwrap();
        batch["proof"]["production"] = json!({"batch":"first","generation":8,"artifact_sha256":"digest"});
        member_work(&db, &mut batch).unwrap();
        for (issue, outcome, key) in [("alpha", "passed", 0), ("beta", "failed", 1)] {
            let id = batch["members"][key]["production_occurrence"].as_str().unwrap();
            let report = format!("{issue}-result");
            let instructions = json!({"production":batch["proof"]["production"]}).to_string();
            let request = json!({"role":"production-acceptor.flow.v1","instructions":instructions}).to_string();
            db.execute("INSERT INTO calls(id,state,result) VALUES (?,'succeeded',NULL)", [id]).unwrap();
            db.execute("INSERT INTO calls(id,state,result) VALUES (?,'succeeded',?)",
                params![report,json!({"outcome":outcome}).to_string()]).unwrap();
            db.execute("INSERT INTO occurrences VALUES (?,?,'flow-route',?,?)",
                params![id,issue,request,report]).unwrap();
            assert_eq!(member_receipts(&db, &mut batch).unwrap(), key == 1);
        }
        let receipts = &batch["proof"]["acceptances"];
        assert_eq!(receipts["alpha"]["id"], "alpha-result");
        assert_eq!(receipts["beta"]["id"], "beta-result");
        assert_eq!(receipts["alpha"]["report"]["outcome"], "passed");
        assert_eq!(receipts["beta"]["report"]["outcome"], "failed");
        for issue in ["alpha", "beta"] {
            assert_eq!(receipts[issue]["batch"], "first");
            assert_eq!(receipts[issue]["generation"], 8);
            assert_eq!(receipts[issue]["artifact_sha256"], "digest");
        }
    }
}
