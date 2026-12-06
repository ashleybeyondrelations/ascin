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
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};

const DISPOSABLE_JOB: &str = "flow-deployment";
const PRODUCTION_JOB: &str = "flow-production-batch-deployment";
const GENERATION: &str = "maintenance.batch-generation.v1";
const COMPOSE: &str = "maintenance.batch-compose.v1";
const COMPOSE_V2: &str = "maintenance.batch-compose.v2";
const MIGRATION_SOURCE: &str = "maintenance.batch-migration-source.v1";
const RUNTIME: &str = "maintenance.batch-runtime.v1";
const BASELINES: &str = "maintenance.batch-baselines.v1";
const READINESS: &str = "maintenance.batch-readiness.v1";
const PREPARE: &str = "maintenance.batch-prepare.v1";
const VERIFY: &str = "maintenance.batch-verify.v1";
const TEST_PROGRAM: &str = "maintenance.batch-test-program.v1";
const PUBLISH: &str = "maintenance.batch-publish.v1";
const PROMOTE: &str = "maintenance.batch-promote.v1";
const CLEAN: &str = "maintenance.batch-clean.v1";
pub(crate) const MIGRATION_MEDIATOR: &str = "batch-migration-mediator.flow.v1";
const RECOVER: &str = "maintenance.batch-recover.v1";

const TERMINAL: &str = "'accepted','recovered','rejected'";

pub(crate) fn disposable_reserved(db: &Connection) -> rusqlite::Result<bool> {
    db.query_row("SELECT EXISTS(SELECT 1 FROM production_batches
        WHERE json_type(request,'$.batch_job')='text' AND (
          stage IN ('migration-baselines','planning-migration','migration-source','disposable-readiness','planning-review','prepare','disposable-runtime','verify','combined-accepting','acceptance-testing','planning-disposable-repair')
          OR stage='cancelled-publication'
          OR (stage='rejected' AND (
            json_extract(proof,'$.cancelled_publication.held')=1
            OR (json_type(proof,'$.cancelled_publication') IS NULL AND detail='selected issue cancelled before production dispatch'
                AND json_type(request,'$.expected_main')='text'
                AND (json_type(proof,'$.publish.id')='text'
                    OR json_type(proof,'$.accept_combined.report')='text'))
            OR json_extract(proof,'$.cancelled_preparation.held')=1
            OR (json_type(proof,'$.cancelled_preparation') IS NULL
                AND detail='selected issue cancelled before production dispatch'
                AND json_type(proof,'$.prepare.id')='text'
                AND json_type(proof,'$.prepare.state') IS NULL)
          ))) )",
        [], |r| r.get(0))
}

pub(crate) fn reserved(tool: &str) -> bool {
    matches!(tool, GENERATION | COMPOSE | COMPOSE_V2 | MIGRATION_SOURCE | RUNTIME | BASELINES | READINESS | PREPARE | VERIFY | TEST_PROGRAM | PUBLISH | PROMOTE | RECOVER | CLEAN)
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
    batch_job: Option<String>,
    revision: Option<u64>,
    expected_main: Option<String>,
    expected_release: Option<String>,
    definition: Option<String>,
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

fn utility_name(name: &str) -> bool {
    name.starts_with("utility.")
        && name.as_bytes().get(8).is_some_and(u8::is_ascii_lowercase)
        && name.rsplit_once(".v").is_some_and(|(base, version)| {
            base.len() > "utility.".len() && !version.is_empty()
                && version.bytes().all(|byte| byte.is_ascii_digit())
        })
        && crate::capabilities::valid_name(name)
}

fn utility_fields(schema: &Value) -> Option<Vec<String>> {
    if schema["type"] != "object" || schema["additionalProperties"] != false {
        return None;
    }
    let fields = match schema.get("properties") {
        Some(value) => value.as_object()?,
        None => return Some(Vec::new()),
    };
    (fields.len() <= 32 && fields.iter().all(|(name, field)| {
        name.as_bytes().first().is_some_and(u8::is_ascii_lowercase)
            && crate::capabilities::valid_name(name)
            && matches!(field["type"].as_str(), Some("string" | "null" | "integer" | "boolean" | "number"))
    })).then(|| fields.keys().cloned().collect())
}

fn utility_catalog(db: &Connection) -> Result<Map<String, Value>, HttpError> {
    let mut statement = db.prepare(
        "SELECT b.tool,b.revision,b.activation,r.commit_id,t.definition,a.purpose
         FROM tool_bindings b JOIN tool_revisions r ON r.id=b.revision
         JOIN calls activation ON activation.id=b.activation AND activation.state='succeeded'
         JOIN tools t ON t.id=b.tool
         JOIN agent_roles a ON a.id=b.tool AND a.job_type='use.'||b.tool
         JOIN role_completion c ON c.role=a.id AND c.tool=b.tool
         JOIN receiver_bindings j ON j.job_type=a.job_type AND j.receiver=b.receiver
         WHERE b.receiver='ascin.coordination' AND b.tool LIKE 'utility.%'
         ORDER BY b.tool"
    ).map_err(internal)?;
    let rows = statement.query_map([], |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?,
        row.get::<_, String>(2)?, row.get::<_, String>(3)?, row.get::<_, String>(4)?,
        row.get::<_, String>(5)?))).map_err(internal)?;
    let mut catalog = Map::new();
    for row in rows {
        let (tool, revision, activation, commit, definition, purpose) = row.map_err(internal)?;
        let contract = decode(&definition)?;
        if !utility_name(&tool) || contract["protocol"] != crate::revisions::EXECUTION
            || !contract["args"][1].as_str().is_some_and(|path| path.starts_with("utilities/"))
            || !contract["artifact_field"].is_null()
        {
            continue;
        }
        let (Some(inputs), Some(fields)) = (utility_fields(&contract["input_schema"]),
            utility_fields(&contract["output_schema"])) else { continue };
        if fields.is_empty() {
            continue;
        }
        catalog.insert(tool.clone(), json!({"inputs":inputs,"fields":fields,
            "description":contract["description"],"purpose":purpose,
            "required":contract["input_schema"]["required"].as_array().cloned().unwrap_or_default(),
            "implementation":{"tool":tool,"revision":revision,"commit":commit,"activation":activation}}));
        // Preserve existing catalog/recipe serialization for ordinary utilities.
        if contract["args"][1] != format!("utilities/{tool}/entry.py") {
            catalog.get_mut(&tool).unwrap()["entry"] = contract["args"][1].clone();
        }
    }
    Ok(catalog)
}

pub async fn utilities(
    State(hub): State<Hub>,
    Extension(actor): Extension<Actor>,
) -> Result<Json<Map<String, Value>>, HttpError> {
    let db = hub.db.lock().expect("database lock");
    if !matches!(actor, Actor::Operator) {
        flow(&db, &actor)?;
    }
    utility_catalog(&db).map(Json)
}

pub(crate) fn utility_repair_source(db: &Connection, case: &str) -> store::Result<Option<String>> {
    Ok(db.query_row("SELECT r.candidate FROM production_batches b,
        json_each(b.proof,'$.utility_requests') u
        JOIN tool_revisions r ON r.id=json_extract(u.value,'$.previous_implementation.revision')
          AND r.tool=json_extract(u.value,'$.repairs')
          AND r.commit_id=json_extract(u.value,'$.previous_implementation.commit')
        JOIN calls a ON a.id=json_extract(u.value,'$.previous_implementation.activation')
          AND a.tool='tool.activate.v1' AND a.state='succeeded'
          AND json_extract(a.input,'$.revision')=r.id
        WHERE json_extract(u.value,'$.case')=? AND b.stage NOT IN ('rejected','recovered')",
        [case], |row| row.get(0)).optional()?)
}

// Repairs may themselves be repaired: use the enrolled entry directory, not
// the new registry ID, which deliberately remains separate from source layout.
fn enrolled_utility_directory(db: &Connection, tool: &str) -> store::Result<String> {
    let registered: String = db.query_row("SELECT definition FROM tools WHERE id=?",
        [tool], |row| row.get(0))?;
    let registered: Value = serde_json::from_str(&registered)?;
    let entry = registered["args"][1].as_str().ok_or("utility has no enrolled entry")?;
    let source_tool = entry.strip_prefix("utilities/").and_then(|v| v.strip_suffix("/entry.py"))
        .filter(|v| utility_name(v)).ok_or("utility entry is outside an approved directory")?;
    Ok(format!("utilities/{source_tool}/"))
}

pub(crate) fn reviewed_utility(db: &Connection, case: &str) -> store::Result<Option<Value>> {
    let review: Option<(String, String, String, String, String, Option<String>)> = db.query_row(
        "SELECT u.key,checked.id,checked.result,s.path,b.id,json_extract(u.value,'$.repairs')
         FROM production_batches b, json_each(b.proof,'$.utility_requests') u
         JOIN occurrences review ON review.issue=json_extract(u.value,'$.case')
         JOIN calls report ON report.id=review.report AND report.state='succeeded'
         JOIN json_each(report.result,'$.evidence') e
         JOIN calls checked ON checked.id=e.value AND checked.tool='case.check.v1' AND checked.state='succeeded'
         JOIN assignment_calls c ON c.assignment=review.id AND c.invocation=checked.id
         JOIN call_sources s ON s.id=checked.id
         JOIN assignment_calls p ON p.invocation=json_extract(checked.result,'$.patch.invocation')
         JOIN occurrences author ON author.id=p.assignment AND author.issue=review.issue AND author.worker<>review.worker
         JOIN assignment_calls r ON r.invocation=json_extract(checked.result,'$.regression.invocation')
         JOIN occurrences tester ON tester.id=r.assignment AND tester.issue=review.issue AND tester.worker<>author.worker
         WHERE review.issue=? AND b.stage NOT IN ('rejected','recovered')
           AND json_extract(review.request,'$.role')='reviewer.flow.v1'
           AND json_extract(author.request,'$.role')='coder.flow.v1'
           AND json_extract(tester.request,'$.role')='tester.flow.v1' AND tester.worker<>review.worker
           AND json_extract(report.result,'$.outcome')='passed'
           AND json_extract(checked.result,'$.passed')=1
         ORDER BY checked.rowid DESC LIMIT 1",
        [case], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?, row.get(5)?)),
    ).optional()?;
    let Some((tool, review, result, repository, batch, repairs)) = review else { return Ok(None); };
    let result: Value = serde_json::from_str(&result)?;
    let commit = result["commit"].as_str().ok_or("utility review has no checked commit")?;
    let base = result["base"].as_str().ok_or("utility review has no source base")?;
    if !hex(&result["commit"], &[40, 64]) || !hex(&result["base"], &[40, 64]) {
        return Err("invalid utility source revision".into());
    }
    let directory = if let Some(original) = repairs.as_deref() {
        if !utility_name(original) || original == tool {
            return Err("utility repair must publish a distinct versioned ID".into());
        }
        let expected: String = db.query_row("SELECT json_extract(u.value,'$.previous_implementation.commit')
            FROM production_batches b,json_each(b.proof,'$.utility_requests') u
            WHERE b.id=? AND u.key=?", params![batch,tool], |row| row.get(0))?;
        if base != expected {
            return Err("utility repair must be checked against its exact enrolled source commit".into());
        }
        enrolled_utility_directory(db, original)?
    } else { format!("utilities/{tool}/") };
    let source = std::path::Path::new(&repository);
    let changed = crate::git::run(source, &["diff", "--no-renames", "--name-only", base, commit])?;
    if changed.is_empty() || changed.lines().any(|path| !path.starts_with(&directory)) {
        return Err("utility proposal changes files outside its own directory".into());
    }
    let manifest_path = format!("{commit}:{directory}definition.json");
    let size: usize = crate::git::run(source, &["cat-file", "-s", &manifest_path])?.parse()?;
    if size > 16_384 {
        return Err("utility definition exceeds 16 KiB".into());
    }
    let manifest: Value = serde_json::from_str(&crate::git::run(source, &["cat-file", "blob", &manifest_path])?)?;
    let definition = &manifest["definition"];
    let entry = format!("{directory}entry.py");
    if definition["id"] != tool || definition["entry"] != entry
        || !definition["artifact_field"].is_null()
        || utility_fields(&definition["input_schema"]).is_none()
        || utility_fields(&definition["output_schema"]).is_none_or(|fields| fields.is_empty())
        || manifest["check"].as_object().is_none_or(|check| check.len() != 2
            || !check.contains_key("input") || !check.contains_key("expected"))
    {
        return Err("utility definition must name its own entry, scalar contract and reviewed check".into());
    }
    if let Some(original) = repairs.as_deref() {
        let registered: String = db.query_row("SELECT definition FROM tools WHERE id=?",
            [original], |row| row.get(0))?;
        let registered: Value = serde_json::from_str(&registered)?;
        for field in ["input_schema", "output_schema"] {
            let before: crate::schema::Schema = serde_json::from_value(registered[field].clone())?;
            let after: crate::schema::Schema = serde_json::from_value(definition[field].clone())?;
            if serde_json::to_value(before)? != serde_json::to_value(after)? {
                return Err("utility repair must preserve the enrolled scalar contract".into());
            }
        }
    }
    if let Some(program) = manifest.get("disposable") {
        if program.as_object().is_none_or(|v| v.len() != 2)
            || program["entry"] != format!("{directory}program.py")
            || program["requirements"].as_array().is_none_or(|v| v.is_empty() || v.len() > 96)
        {
            return Err("disposable utility needs its own program and bounded reviewed requirements".into());
        }
        let program_path = format!("{commit}:{directory}program.py");
        let bytes: usize = crate::git::run(source, &["cat-file", "-s", &program_path])?.parse()?;
        if bytes == 0 || bytes > 65536 {
            return Err("disposable utility program exceeds 64 KiB".into());
        }
    }
    Ok(Some(json!({"case":case,"batch":batch,"check_receipt":review,"commit":commit,
        "definition":definition,"check":manifest["check"]})))
}

pub async fn utility_proposal(
    State(hub): State<Hub>,
    Extension(actor): Extension<Actor>,
    Path(case): Path<String>,
) -> Result<Json<Value>, HttpError> {
    let db = hub.db.lock().expect("database lock");
    if !matches!(actor, Actor::Operator) {
        flow(&db, &actor)?;
    }
    reviewed_utility(&db, &case)
        .map_err(|error| conflict(&error.to_string()))?
        .map(Json).ok_or_else(missing)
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

// These role stages are pinned independently of the individual authoring route.
fn versioned(batch: &Value) -> bool {
    matches!(batch["request"]["workflow_version"].as_u64(), Some(2 | 3 | 4))
}

fn retain_composition_recovery(batch: &mut Value) {
    if batch["proof"]["migration_hold"]["composition"] != true {
        return;
    }
    let record = json!({"hold":batch["proof"]["migration_hold"],"mediation":batch["proof"]["migration_mediation"]});
    if !batch["proof"]["composition_recoveries"].is_array() {
        batch["proof"]["composition_recoveries"] = json!([]);
    }
    batch["proof"]["composition_recoveries"].as_array_mut().unwrap().push(record);
    batch["proof"]["migration_hold"] = Value::Null;
    batch["proof"]["migration_mediation"] = Value::Null;
}

fn requires_program_acceptance(batch: &Value) -> bool {
    if batch["proof"]["verify"]["result"]["deferred_programs"].is_object() { return true; }
    if let Some(bindings)=batch["proof"]["disposable-readiness"]["result"]["recipes"]["members"].as_object() {
        return bindings.values().any(|binding| binding.get("program").is_some());
    }
    batch["members"].as_array().is_some_and(|members| members.iter().any(|member|
        member["batch_acceptance"]["program"].is_object()))
}

// Planning mediation reuses the enrolled batch Mediator but keeps planning
// stage and recovery lineage separate from migration recovery.
fn planning_prior(stage: &str) -> Option<&'static str> {
    match stage {
        "planning-source" => Some("generation"),
        "planning-checks" => Some("compose"),
        _ => None,
    }
}

fn planning_blocked(report: &Value) -> bool {
    matches!(report["outcome"].as_str(), Some("blocked"|"clarification"|"mediate"))
        || (report["outcome"] == "failed" && report["detail"].as_str()
            .and_then(|detail| decode(detail).ok()).is_some_and(|detail| {
                ["operation","prerequisite","recovery"].iter().all(|key|
                    detail["blocker"][*key].as_str().is_some_and(|s| !s.trim().is_empty()))
            }))
}

fn decision_role(batch: &Value) -> Option<(&'static str,&'static str,&'static str)> {
    if batch["proof"]["planning_hold"].is_object() {
        if let Some(prior) = planning_prior(batch["stage"].as_str()?) {
            return Some(("migration_mediation", MIGRATION_MEDIATOR, prior));
        }
    }
    match batch["stage"].as_str()? {
        "planning-migration-support" => Some(("migration_mediation", MIGRATION_MEDIATOR,
            if matches!(batch["proof"]["migration_hold"]["step"].as_str(), Some("repair"|"compose")) { "repair_conflict" } else { "migration-baselines" })),
        "planning-source" if versioned(batch) =>
            Some(("implementer","batch-implementer.flow.v2","generation")),
        "planning-repair" if batch["request"]["workflow_version"] == 4
            && batch["proof"]["repair_conflict"]["result"]["migration_collision"].is_object() =>
            Some(("repair","batch-migrator.flow.v2","repair_conflict")),
        "planning-repair" => Some(("repair","batch-implementer.flow.v2","repair_conflict")),
        "planning-checks" => Some(("plan_checks","batch-implementer.flow.v2","compose")),
        "planning-review" => Some(("review","batch-reviewer.flow.v1","disposable-readiness")),
        "planning-source" => Some(("implementer","batch-implementer.flow.v1","generation")),
        "planning-migration" if batch["request"]["workflow_version"] == 4 =>
            Some(("migrator","batch-migrator.flow.v2","migration-baselines")),
        "planning-migration" if versioned(batch) =>
            Some(("migrator","batch-migrator.flow.v1","migration-baselines")),
        "planning-migration" => Some(("migrator","batch-migrator.flow.v1","compose")),
        "planning-disposable-repair" => Some(("test_deployer","batch-test-deployer.flow.v1","disposable_failure")),
        "combined-accepting" if requires_program_acceptance(batch) =>
            Some(("accept_combined","batch-test-acceptor.flow.v2","verify")),
        "combined-accepting" => Some(("accept_combined","batch-test-acceptor.flow.v1","verify")),
        "planning-recovery" => Some(("installer","batch-installer.flow.v1","recovery_failure")),
        _ => None,
    }
}

pub(crate) fn is_batch_role(role: &str) -> bool {
    matches!(role,MIGRATION_MEDIATOR|"batch-implementer.flow.v1"|"batch-implementer.flow.v2"|"batch-reviewer.flow.v1"|"batch-migrator.flow.v1"|"batch-migrator.flow.v2"|
        "batch-test-acceptor.flow.v1"|"batch-test-acceptor.flow.v2"|"batch-test-deployer.flow.v1"|"batch-installer.flow.v1")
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
    let mut member = json!({
        "issue": issue, "definition": definition, "dispatcher": dispatcher,
        "publication_receipt": input.publication, "publication": publication,
        "disposable_deployment": input.deployment, "disposable_verification": input.verification,
        "disposable_acceptance": input.acceptance, "disposable_occurrence": acceptor,
        "artifact_sha256": verification["artifact_sha256"],
    });
    let approved_regressions = reviewed_regression_ledger(&tx,&publication)?;
    if let Some(ledger) = deployment["installed_checks"].get("source_regressions") {
        if verification["installed_checks"]["source_regressions"] != *ledger
            || *ledger != approved_regressions || ledger.as_array().is_none_or(|items| items.is_empty()) {
            return Err(conflict("reviewed source regression ledger differs from individual verification"));
        }
        member["source_regressions"] = ledger.clone();
    } else if approved_regressions.as_array().is_some_and(|items| !items.is_empty()) {
        member["source_regressions"] = approved_regressions;
    }
    let obligation = &deployment["installed_checks"]["batch_acceptance"];
    if !obligation.is_null() || !verification["installed_checks"]["batch_acceptance"].is_null() {
        let checks = &deployment["installed_checks"];
        if !obligation.is_object() || verification["installed_checks"] != *checks
            || checks["issue"] != issue || checks["definition"] != definition
            || !checks["recipe"].is_null() || verification["passed"] != true
        {
            return Err(conflict("the batch acceptance obligation differs from individual verification"));
        }
        member["batch_acceptance"] = obligation.clone();
    }
    let changed = tx.execute(
        "INSERT INTO production_eligibility VALUES(?1,?2)
         ON CONFLICT(issue) DO UPDATE SET issue=excluded.issue WHERE member=excluded.member",
        params![issue, member.to_string()],
    ).map_err(internal)?;
    if changed != 1 {
        return Err(conflict("different eligibility evidence is already recorded for this issue"));
    }
    if let Some(release_id) = deployment["release"].as_str() {
        if let Some(release) = crate::release::lookup(&tx,release_id).map_err(internal)? {
            if release["manifest"]["source"]["commit"] != publication["commit"]
                || release["manifest"]["artifact_sha256"] != verification["artifact_sha256"]
            {
                return Err(conflict("disposable release manifest differs from accepted candidate"));
            }
            let job: String = tx.query_row("SELECT job FROM calls WHERE id=?", [&issue], |r| r.get(0))
                .map_err(internal)?;
            crate::batch_jobs::pin_manifest(&tx,&job,&input.acceptance,&release)?;
        }
    }
    crate::provision_wake::assignment_case(&tx, &issue);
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
        let mut value=json!({"id":id, "request":decode(&request)?, "members":decode(&members)?,
            "disposable_revision":disposable, "production_revision":production,
            "stage":stage, "proof":decode(&proof)?, "detail":detail});
        crate::owner_test_scope::overlay(db,&mut value)?;
        Ok(value)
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
    let mut request = json!({"issues":input.issues,"expected_generation":input.expected_generation});
    match (&input.batch_job,input.revision,&input.expected_main,&input.definition) {
        (None,None,None,None) => {}
        (Some(job),Some(revision),Some(head),Some(definition)) if
            revision>0 && revision<i64::MAX as u64
            && hex(&json!(head),&[40,64]) && hex(&json!(definition),&[64]) =>
        {
            validate_id(job)?;
            request["batch_job"]=json!(job);
            request["definition"]=json!(definition);
            static DEFINITIONS: std::sync::LazyLock<[String; 3]> = std::sync::LazyLock::new(|| {
                [include_str!("../flow/batch-delivery.v2.json"),include_str!("../flow/batch-delivery.v3.json"),
                 include_str!("../flow/batch-delivery.json")]
                    .map(|raw| {
                        let definition: Value = serde_json::from_str(raw).expect("valid built-in batch definition");
                        format!("{:x}", Sha256::digest(definition.to_string().as_bytes()))
                    })
            });
            if let Some(index) = DEFINITIONS.iter().position(|known| known == definition) {
                request["workflow_version"] = json!(index + 2);
            }
            request["revision"]=json!(revision);
            request["expected_main"]=json!(head);
        }
        _ => return Err(conflict("a batch request requires a job, revision, definition digest and exact main commit")),
    }
    if let Some(release) = &input.expected_release {
        if input.batch_job.is_none() {
            return Err(conflict("a release baseline requires an explicit batch job"));
        }
        validate_id(release)?;
        request["expected_release"] = json!(release);
    }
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
    if let Some(job)=&input.batch_job {
        let revision=input.revision.expect("validated revision");
        crate::batch_jobs::dependencies(db, &input.issues)?;
        let draft = db.query_row("SELECT revision,attempt FROM batch_drafts WHERE job=?", [job],
            |r| Ok((r.get::<_,u64>(0)?,r.get::<_,Option<String>>(1)?)))
            .optional().map_err(internal)?;
        if draft!=Some((revision,None)) || crate::batch_jobs::snapshot(db,job,revision)?!=input.issues {
            return Err(conflict("batch must name the current open revision in placement order"));
        }
    }
    let mut members = Vec::new();
    for issue in &input.issues {
        let member: String = db.query_row(
            "SELECT e.member FROM production_eligibility e JOIN calls c ON c.id=e.issue
             WHERE e.issue=?1 AND NOT EXISTS(SELECT 1 FROM cancelled_jobs WHERE job=c.job)
             AND NOT EXISTS(SELECT 1 FROM production_batches b, json_each(b.members) m
                WHERE json_extract(m.value,'$.issue')=e.issue AND (b.stage NOT IN ('recovered','rejected')
                    OR (b.stage='rejected' AND (
                        json_extract(b.proof,'$.cancelled_publication.held')=1
                        OR (json_type(b.proof,'$.cancelled_publication') IS NULL
                            AND b.detail='selected issue cancelled before production dispatch'
                            AND json_type(b.request,'$.expected_main')='text'
                            AND (json_type(b.proof,'$.publish.id')='text'
                                OR json_type(b.proof,'$.accept_combined.report')='text'))))))",
            [issue], |r| r.get(0),
        ).optional().map_err(internal)?
            .ok_or_else(|| conflict("every selected issue must be eligible and available"))?;
        let mut member = decode(&member)?;
        if request["workflow_version"] == 4 && member.get("source_regressions").is_none() {
            let ledger = reviewed_regression_ledger(db,&member["publication"])?;
            if ledger.as_array().is_some_and(|items| !items.is_empty()) {
                member["source_regressions"] = ledger;
            }
        }
        if !member["batch_acceptance"].is_null() && request["workflow_version"] != 4 {
            return Err(conflict("use a batch definition that enforces deferred installed checks"));
        }
        if let (Some(job),Some(revision)) = (&input.batch_job,input.revision) {
            member["case_manifest"] = crate::batch_case_records::member(db,job,revision,issue).map_err(internal)?.ok_or_else(|| conflict("member manifest was not frozen at placement"))?;
        }
        members.push(member);
    }
    db.execute(
        "INSERT INTO production_batches(id,request,members,disposable_revision,production_revision) VALUES(?,?,?,?,?)",
        params![id, request.to_string(), json!(members).to_string(), disposable_revision, production_revision],
    ).map_err(internal)?;
    if let Some(job) = &input.batch_job {
        db.execute("UPDATE batch_drafts SET attempt=? WHERE job=?", params![id,job]).map_err(internal)?;
    }
    get_in(db, id)?.ok_or_else(missing)
}


/// Return only the historical delivery records needed to reconcile published
/// source. Read raw frozen members (not today's owner-test overlay).
fn source_history_in(db: &Connection) -> Result<Vec<Value>, HttpError> {
    let mut query = db.prepare("SELECT id,stage,members,proof FROM production_batches
        WHERE (stage='recovered' AND (json_type(proof,'$.source_disposition')='object'
                OR json_extract(proof,'$.publish.state')='succeeded'))
           OR (stage='accepted' AND json_type(proof,'$.source_reconciliation')='object')
        ORDER BY rowid").map_err(internal)?;
    let rows = query.query_map([], |row| Ok((row.get::<_,String>(0)?, row.get::<_,String>(1)?,
        row.get::<_,String>(2)?, row.get::<_,String>(3)?))).map_err(internal)?
        .collect::<rusqlite::Result<Vec<_>>>().map_err(internal)?;
    let mut history = Vec::new();
    for (id,stage,members,proof) in rows {
        let members = decode(&members)?;
        let mut proof = decode(&proof)?;
        if stage == "recovered" && proof["source_disposition"].is_null() {
            // Pre-disposition records still have the original confirmed
            // publication and frozen members. Derive the same delta identities
            // for this read; do not rewrite the historical recovery receipt.
            let publication = &proof["publish"];
            let invocation = publication["id"].as_str().ok_or_else(missing)?;
            if !hex(&publication["result"]["new"], &[40,64]) {
                return Err(conflict("recovered publication has no exact source identity"));
            }
            let mut deltas = Map::new();
            for member in members.as_array().ok_or_else(missing)? {
                let issue = member["issue"].as_str().ok_or_else(missing)?;
                let commit = member["publication"]["commit"].as_str().ok_or_else(missing)?;
                let hash = format!("{:x}", Sha256::digest(json!([id,invocation,issue,commit]).to_string()));
                let delta = format!("delta-{}", &hash[..58]);
                deltas.insert(delta.clone(), json!({"id":delta,"issue":issue,"commit":commit,"status":"unresolved"}));
            }
            proof["source_disposition"] = json!({"derived":true,"deltas":deltas});
        }
        history.push(json!({"id":id,"stage":stage,"members":members,"proof":{
            "source_disposition":proof["source_disposition"],"publish":proof["publish"],
            "production":proof["production"],"acceptances":proof["acceptances"],
            "source_reconciliation":proof["source_reconciliation"]}}));
    }
    Ok(history)
}

/// An operator's historical disposition is not evidence of a tested release.
/// Retire obligations only through a later fully accepted delivery, without
/// mutating the original publication, disposition or failed acceptance.
fn source_obligations(history: &[Value]) -> Result<Map<String, Value>, HttpError> {
    let mut pending = Map::new();
    let mut completed = std::collections::HashSet::new();
    for record in history {
        let proof = &record["proof"];
        if record["stage"] == "accepted" {
            let reconciliation = &proof["source_reconciliation"];
            if hex(&reconciliation["commit"], &[40,64]) && hex(&reconciliation["artifact_sha256"], &[64])
                && reconciliation["commit"] == proof["publish"]["result"]["new"]
                && reconciliation["commit"] == proof["production"]["commit"]
                && reconciliation["artifact_sha256"] == proof["publish"]["result"]["artifact_sha256"]
                && reconciliation["artifact_sha256"] == proof["production"]["artifact_sha256"]
                && reconciliation["verification"] == proof["publish"]["result"]["disposable_verification"]
                && reconciliation["combined_acceptance"] == proof["publish"]["result"]["combined_acceptance"]
            {
                if let Some(deltas) = reconciliation["deltas"].as_object() {
                    for (id, resolution) in deltas {
                        let issue = resolution["issue"].as_str().ok_or_else(missing)?;
                        let acceptance = &proof["acceptances"][issue];
                        if acceptance["report"]["outcome"] == "passed"
                            && acceptance["artifact_sha256"] == reconciliation["artifact_sha256"]
                            && acceptance["generation"] == proof["production"]["generation"]
                        {
                            completed.insert(id.clone());
                        }
                    }
                }
            }
        } else {
            let deltas = proof["source_disposition"]["deltas"].as_object()
                .ok_or_else(|| conflict("recovered publication lacks retained deltas"))?;
            let members = record["members"].as_array().ok_or_else(missing)?;
            if deltas.len() != members.len() || deltas.is_empty() {
                return Err(conflict("recovered publication lacks complete member dispositions"));
            }
            for (id, delta) in deltas {
                validate_id(id)?;
                let member = members.iter().find(|member| member["issue"] == delta["issue"]
                    && member["publication"]["commit"] == delta["commit"]).ok_or_else(missing)?;
                if delta["id"].as_str() != Some(id.as_str()) || !matches!(delta["status"].as_str(), Some("resolved"|"unresolved")) {
                    return Err(conflict("invalid historical source delta"));
                }
                let issue = delta["issue"].as_str().ok_or_else(missing)?;
                let acceptance = &proof["acceptances"][issue];
                // A synthetic terminal assignment finding (interrupted,
                // cancelled, expired) is retained but is not an inspectable
                // case.report receipt. Require inspection only for real reports.
                let report = if acceptance["report"]["evidence"].is_array() {
                    acceptance["id"].clone()
                } else { Value::Null };
                if pending.insert(id.clone(), json!({"batch":record["id"],"delta":delta,
                    "member":member,"publication":proof["publish"]["id"],
                    "acceptance":report,"prior_acceptance":acceptance})).is_some()
                {
                    return Err(conflict("duplicate historical source delta"));
                }
            }
        }
    }
    pending.retain(|id,_| !completed.contains(id));
    Ok(pending)
}

pub async fn source_history(
    State(hub): State<Hub>,
    Extension(actor): Extension<Actor>,
) -> Result<Json<Vec<Value>>, HttpError> {
    operator(&actor)?;
    let db = hub.db.lock().unwrap();
    Ok(Json(source_history_in(&db)?))
}

fn retained_source_member(original: &Value, current: &Value) -> bool {
    // Ignore placement and production occurrence, which belong to a new batch.
    // Keep the exact accepted publication, manifest and obligations. Additional
    // independently reviewed regressions may be carried, never fewer.
    ["issue","definition","dispatcher","publication","publication_receipt",
        "disposable_verification","disposable_acceptance","artifact_sha256",
        "case_manifest","batch_acceptance"].iter().all(|key| original[*key] == current[*key])
        && original["source_regressions"].as_array().is_none_or(|old|
            current["source_regressions"].as_array().is_some_and(|new|
                old.iter().all(|entry| new.contains(entry))))
}

fn exact_member_regression(db: &Connection, batch: &Value, member: &Value) -> bool {
    let Some(issue) = member["issue"].as_str() else { return false; };
    let result = &batch["proof"]["verify"]["result"]["member_results"][issue];
    let Some(approved) = member["publication"]["check"].as_str()
        .and_then(|id| settled(db,id,"case.check.v1").ok()) else { return false; };
    let Some(rerun) = result["regression"].as_str()
        .and_then(|id| settled(db,id,"case.check.v1").ok()) else { return false; };
    approved["passed"] == true && result["passed"] == true && rerun["passed"] == true
        && approved["regression"].is_object() && rerun["regression"] == approved["regression"]
        && rerun["base"] == batch["proof"]["source"] && rerun["patch"].is_null()
}

/// Construct a publication authorization only after the normal reviewed combined
/// verification/acceptance (including deferred programs) has succeeded.
fn reconcile_source_before_publish(db: &Connection, batch: &Value, pending: &Map<String,Value>)
    -> Result<Value, HttpError>
{
    if pending.is_empty() { return Ok(Value::Null); }
    let proof = &batch["proof"];
    let verified = &proof["verify"]["result"];
    if batch["request"]["workflow_version"] != 4
        || proof["source_reconciliation_required"] != json!(pending)
        || proof["verify"]["state"] != "succeeded" || verified["commit"] != proof["source"]
        || verified["artifact_sha256"] != proof["prepare"]["result"]["artifact_sha256"]
        || !hex(&verified["artifact_sha256"], &[64])
        || proof["review"]["outcome"]["outcome"] != "passed"
        || proof["accept_combined"]["outcome"]["outcome"] != "passed"
        || !verified_member_checks(db,batch,verified)
    {
        return Err(conflict("published source reconciliation requires the same reviewed obligations and exact combined acceptance"));
    }
    let review_detail = proof["review"]["outcome"]["detail"].as_str()
        .and_then(|detail| decode(detail).ok()).unwrap_or(Value::Null);
    let links = &review_detail["source_compensations"];
    let members = batch["members"].as_array().ok_or_else(missing)?;
    let mut resolutions = Map::new();
    for (id, obligation) in pending {
        let original = &obligation["member"];
        let retained = members.iter().find(|member| retained_source_member(original,member));
        let link = &links[id];
        let (member, mode) = if let Some(member) = retained {
            if !link.is_null() { return Err(conflict("one source delta cannot be both retained and compensated")); }
            (member, "retain")
        } else {
            // A separate, individually accepted member must implement the
            // compensation. The independent Batch Reviewer explicitly links
            // it to this delta and to the exact assembled candidate.
            let member = members.iter().find(|member| member["issue"] == link["issue"]
                && member["publication"]["commit"] == link["commit"]
                && member["publication_receipt"] != original["publication_receipt"])
                .filter(|_| link["candidate"] == proof["source"]
                    && link.as_object().is_some_and(|fields| fields.len() == 3))
                .ok_or_else(|| conflict("unaccounted published source delta; retain its frozen member or review an explicit compensation"))?;
            (member, "compensate")
        };
        if !exact_member_regression(db,batch,member)
            || !member["batch_acceptance"]["owner_assumed"].is_null()
        {
            return Err(conflict("source reconciliation member lacks complete exact-candidate checks"));
        }
        let issue = member["issue"].as_str().ok_or_else(missing)?;
        if verified["member_results"][issue]["deferred"] == true
            && (proof["program_results"][issue]["state"] != "succeeded"
                || proof["program_results"][issue]["verification"] != proof["verify"]["id"])
        {
            return Err(conflict("source reconciliation member program has not passed on this candidate"));
        }
        resolutions.insert(id.clone(), json!({"batch":obligation["batch"],"issue":issue,"mode":mode,
            "commit":member["publication"]["commit"],"review":proof["review"]["report"]}));
    }
    if links.as_object().is_some_and(|entries| entries.keys().any(|id| !pending.contains_key(id))) {
        return Err(conflict("source compensation references an unknown or already accepted delta"));
    }
    Ok(json!({"commit":proof["source"],"artifact_sha256":verified["artifact_sha256"],
        "verification":proof["verify"]["id"],"combined_acceptance":proof["accept_combined"]["report"],
        "deltas":resolutions}))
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
    expose_publication_hold(&mut batch)?;
    Ok(Json(batch))
}

pub(crate) fn flow_status(db: &Connection, draft: Value, id: &str) -> Result<Value, HttpError> {
    let Some(mut batch) = get_in(db, id)? else { return Ok(Value::Null) };
    if batch["request"]["batch_job"] != draft["job"] || batch["request"]["revision"] != draft["revision"] {
        return Ok(Value::Null);
    }

    let mut receipts = Map::new();
    if batch["stage"] == "accepting" {
        member_work(db, &mut batch)?;
        member_receipts(db, &mut batch)?;
    }
    let proof = &batch["proof"];
    for member in batch["members"].as_array().ok_or_else(missing)? {
        let issue = member["issue"].as_str().ok_or_else(missing)?;
        let (key, state) = if batch["stage"] == "accepting" {
            let key = member["production_occurrence"].as_str().ok_or_else(missing)?;
            let state = member_acceptance(db, member, &proof["production"])?
                .map(|(state, _, _, _)| state);
            (key, state)
        } else if let Some(key) = proof["acceptances"][issue]["occurrence"].as_str() {
            // The saved report binds this occurrence to the frozen member and generation.
            let state = db.query_row("SELECT state FROM calls WHERE id=?", [key], |r| r.get::<_, String>(0))
                .optional().map_err(internal)?;
            (key, state)
        } else {
            continue;
        };
        if let Some(state) = state {
            receipts.insert(key.into(), json!({"id":key,"state":state}));
        }
    }
    let members = batch["members"].as_array().ok_or_else(missing)?.iter().map(|member|
        json!({"issue":member["issue"],"production_occurrence":member["production_occurrence"]})
    ).collect::<Vec<_>>();
    let mut production = proof["production"].clone();
    if let Some(key) = production["observation"].as_str() {
        receipts.insert(key.into(), json!({"id":key,"state":"succeeded"}));
    } else if batch["stage"] == "observe" {
        let key = operation_id(id, "observe", "");
        let state: Option<String> = db.query_row(
            "SELECT state FROM calls WHERE id=?1 AND job=?2 AND tool=?3",
            params![key, PRODUCTION_JOB, GENERATION], |r| r.get(0),
        ).optional().map_err(internal)?;
        if let Some(state) = state {
            let selected = &proof["promote"]["result"]["selected"];
            production = json!({"observation":key,"release":selected["release"],
                "generation":selected["generation"]});
            receipts.insert(key.clone(), json!({"id":key,"state":state}));
        }
    }
    let delivery = json!({"id":id,"request":{"batch_job":draft["job"],"revision":draft["revision"]},
        "stage":batch["stage"],"detail":batch["detail"],"members":members,
        "proof":{"acceptances":proof["acceptances"],"production":production}});
    let mut delivery = delivery;
    if publication_held(&batch) || !proof["cancelled_publication"].is_null() {
        let hold = &proof["cancelled_publication"];
        delivery["proof"]["cancelled_publication"] = if hold.is_null() {
            json!({"held":true,"invocation":original_publication(&batch)?})
        } else { hold.clone() };
        if publication_held(&batch) {
            delivery["stage"] = json!("cancelled-publication");
        }
    }
    if !proof["cancelled_preparation"].is_null() {
        let hold = &proof["cancelled_preparation"];
        delivery["proof"]["cancelled_preparation"] = json!({
            "held":hold["held"], "invocation":hold["invocation"],
            "operation_state":hold["operation"]["state"],
            "observation":hold["observation"]["id"],
            "observation_state":hold["observation"]["state"]
        });
    }
    Ok(json!({"draft":draft,"batch":delivery,"receipts":receipts}))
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
            "id":batch["id"], "stage":if publication_held(&batch) { json!("cancelled-publication") } else { batch["stage"].clone() }, "detail":batch["detail"],
            "expected_generation":batch["request"]["expected_generation"],
            "acceptance":batch["proof"]["acceptances"][issue.as_str()],
            "batch_job":batch["request"]["batch_job"],"revision":batch["request"]["revision"],
            "cleanup":batch["proof"]["cleanup"],"production":batch["proof"]["production"],
            "cancelled_publication":batch["proof"]["cancelled_publication"],
        }))
    }).collect::<Result<Vec<_>, HttpError>>()?;
    if batches.is_empty() {
        let units=crate::batch_jobs::units(&db,&issue)?;
        if !units.is_empty() {
            return Ok(Json(json!({"batches":batches,"split":units,"delivered":
                units.iter().all(|unit| unit["delivered"]==true)})));
        }
        let placement: Option<(String,u64)> = db.query_row(
            "SELECT job,revision FROM batch_placements WHERE issue=? AND removed_revision IS NULL", [&issue],
            |r| Ok((r.get(0)?,r.get(1)?)),
        ).optional().map_err(internal)?;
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
                    "placement": placement.map(|(job,revision)| json!({"job":job,"revision":revision})),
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

fn check_plan_parent(batch: &Value) -> &Value {
    batch["proof"]["check_plan_replan"].get("parent").unwrap_or(&batch["proof"]["utility_parent"])
}

fn planning_base_id(batch: &Value, step: &str, prior: &str) -> String {
    let id = batch["id"].as_str().expect("stored batch ID");
    if step == "plan_checks" {
        if let Some(report) = batch["proof"]["check_plan_replan"]["epoch"].as_str()
            .or(batch["proof"]["utility_replan"].as_str())
        {
            return operation_id(id, step, &format!("{prior}:{report}"));
        }
    }
    operation_id(id, step, prior)
}

fn active_planning_retry<'a>(batch: &'a Value, step: &str, prior: &str) -> Option<&'a Value> {
    if !matches!(step, "implementer"|"plan_checks") { return None; }
    let retry = &batch["proof"]["planning_retries"][step];
    (retry["base"] == planning_base_id(batch,step,prior)).then_some(retry)
}

fn decision_id(batch: &Value, step: &str, prior: &str) -> String {
    let id = batch["id"].as_str().expect("stored batch ID");
    if step == "migration_mediation" {
        if let Some(report) = batch["proof"]["planning_hold"]["report"].as_str() {
            return operation_id(id, "planning-mediation", report);
        }
    }
    if let Some(retry) = active_planning_retry(batch,step,prior) {
        if let Some(report) = retry["mediation"]["report"].as_str() {
            return operation_id(id, step, &format!("{}:{report}",planning_base_id(batch,step,prior)));
        }
    }
    if step == "plan_checks" {
        if let Some(report) = batch["proof"]["check_plan_replan"]["epoch"].as_str()
            .or(batch["proof"]["utility_replan"].as_str())
        {
            return operation_id(id, step, &format!("{prior}:{report}"));
        }
    }
    if matches!(step,"migrator"|"repair") {
        if let Some(report) = batch["proof"]["migration_mediation"]["report"].as_str() {
            return operation_id(id, step, &format!("{prior}:{report}"));
        }
    }
    if step == "accept_combined" {
        if let Some(report) = batch["proof"]["program_request"]["report"].as_str() {
            return operation_id(id, step, &format!("{prior}:{report}"));
        }
    }
    operation_id(id, step, prior)
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct UtilityDependency {
    issue: String,
    assertions: Vec<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct MissingUtility {
    utility: String,
    issue: String,
    assertion: String,
    purpose: String,
    #[serde(default)]
    repairs: Option<String>,
    #[serde(default, deserialize_with="deserialize_dependencies")]
    dependencies: Option<Vec<UtilityDependency>>,
}

fn deserialize_dependencies<'de,D:serde::Deserializer<'de>>(de:D)
    -> Result<Option<Vec<UtilityDependency>>,D::Error> {
    Vec::<UtilityDependency>::deserialize(de).map(Some)
}

impl MissingUtility {
    fn validate(&self) -> crate::store::Result<()> {
        const MAX_PURPOSE_BYTES: usize = 1024;
        if self.purpose.len() > MAX_PURPOSE_BYTES {
            return Err(format!("utility request purpose is {} UTF-8 bytes; maximum is {MAX_PURPOSE_BYTES}. Shorten the purpose and resubmit this report.", self.purpose.len()).into());
        }
        if self.purpose.trim().is_empty() { return Err("utility request purpose is required".into()); }
        if !utility_name(&self.utility) { return Err("utility must be a versioned utility ID".into()); }
        if self.repairs.as_deref().is_some_and(|old| !utility_name(old) || old == self.utility) {
            return Err("repairs must name a different versioned utility ID".into());
        }
        if let Some(selected) = &self.dependencies {
            validate_dependency_shape(selected)?;
            if !selected.iter().any(|d| d.issue == self.issue && d.assertions.contains(&self.assertion)) {
                return Err("utility dependencies must include the origin issue and assertion".into());
            }
        }
        Ok(())
    }

    fn selections(&self, members: &[Value]) -> store::Result<Vec<UtilityDependency>> {
        let selected = self.dependencies.clone().unwrap_or_else(|| vec![UtilityDependency {
            issue:self.issue.clone(), assertions:vec![self.assertion.clone()]}]);
        validate_dependencies(members, &selected)?;
        Ok(selected)
    }

    fn covers(&self, member: &Value) -> bool {
        member["issue"] == self.issue && member["batch_acceptance"]["plan"]["assertions"].as_array()
            .is_some_and(|ids| ids.iter().any(|id| id == &self.assertion))
    }
}

fn validate_dependency_shape(selected: &[UtilityDependency]) -> store::Result<()> {
    if selected.is_empty() || selected.len() > 32 { return Err("utility dependencies must select 1 to 32 members".into()); }
    let mut issues = std::collections::BTreeSet::new();
    for dependency in selected {
        let mut assertions = std::collections::BTreeSet::new();
        if dependency.issue.is_empty() || !issues.insert(&dependency.issue)
            || dependency.assertions.is_empty() || dependency.assertions.len() > 256
            || dependency.assertions.iter().any(|a| a.is_empty() || !assertions.insert(a)) {
            return Err("utility dependencies require distinct members and nonempty distinct assertion IDs".into());
        }
    }
    Ok(())
}

fn validate_dependencies(members: &[Value], selected: &[UtilityDependency]) -> store::Result<()> {
    validate_dependency_shape(selected)?;
    for dependency in selected {
        let member = members.iter().find(|m| m["issue"] == dependency.issue)
            .ok_or("utility dependency member is outside its frozen parent")?;
        let assertions = member["batch_acceptance"]["plan"]["assertions"].as_array()
            .ok_or("utility dependency member lacks an approved assertion plan")?;
        if dependency.assertions.iter().any(|a| !assertions.contains(&json!(a))) {
            return Err("utility dependency assertion is outside its frozen approved plan".into());
        }
    }
    Ok(())
}

pub(crate) fn validate_utility_dependency_selections(batch: &Value, request: &Value) -> store::Result<()> {
    let Some(selected)=request.get("dependencies") else { return Ok(()) };
    let selected:Vec<UtilityDependency>=serde_json::from_value(selected.clone())?;
    validate_dependencies(batch["members"].as_array().ok_or("missing frozen members")?,&selected)?;
    if !selected.iter().any(|d| json!(d.issue)==request["issue"] && d.assertions.iter().any(|a|json!(a)==request["assertion"])) {
        return Err("utility dependencies omit their origin assertion".into());
    }
    Ok(())
}

// Shared with owner scope projection: missing metadata is supported, malformed
// present metadata cannot disappear merely because a criterion is waived.
pub(crate) fn validate_member_utility_requests(member: &Value) -> store::Result<()> {
    let Some(requests) = member["batch_acceptance"].get("utility_requests") else { return Ok(()) };
    let requests = requests.as_array().ok_or("invalid utility request in a frozen acceptance plan")?;
    for value in requests {
        let request: MissingUtility = serde_json::from_value(value.clone())?;
        request.validate()?;
        if !request.covers(member) { return Err("utility request differs from its member or approved assertion".into()); }
    }
    Ok(())
}

fn parse_utility_request(batch: &Value, detail: &Value) -> crate::store::Result<MissingUtility> {
    let value = match detail.get("utility_requests") {
        Some(Value::Array(list)) if list.len() == 1 => &list[0],
        Some(_) => return Err("utility_requests must contain exactly one request".into()),
        None => detail,
    };
    let request: MissingUtility = serde_json::from_value(value.clone())
        .map_err(|e| format!("utility request: {e}"))?;
    request.validate()?;
    request.selections(batch["members"].as_array().ok_or("missing frozen members")?)?;
    if !batch["proof"]["utility_requests"][&request.utility].is_null() {
        return Err("this batch already requested that utility ID; use the saved dependency".into());
    }
    Ok(request)
}

fn requested_utility(batch: &Value, outcome: &Value) -> Option<MissingUtility> {
    let detail: Value = serde_json::from_str(outcome["detail"].as_str()?).ok()?;
    parse_utility_request(batch, &detail).ok()
}

// Report settlement closes the worker's turn. Validate recoverable input while the
// worker can still change it. Ordinary blocked reports retain their normal routing.
pub(crate) fn validate_utility_report(db: &Connection, assignment: &str, detail: &str,
    evidence: &[String]) -> crate::store::Result<()>
{
    let Ok(detail) = serde_json::from_str::<Value>(detail) else { return Ok(()) };
    if detail.get("utility").is_none() && detail.get("utility_requests").is_none() { return Ok(()); }
    let row: Option<(String, String, String)> = db.query_row(
        "SELECT json_extract(request,'$.role'),issue,
            coalesce(json_extract(request,'$.individual_context'),json_extract(request,'$.instructions'))
         FROM occurrences WHERE id=? AND json_extract(request,'$.role') IN
         ('batch-implementer.flow.v2','batch-test-acceptor.flow.v1','batch-test-acceptor.flow.v2')",
        [assignment], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?;
    let Some((role,issue,instructions)) = row else { return Ok(()) };
    let context: Value = serde_json::from_str(&instructions)?;
    let batch_id = context["batch"].as_str().ok_or("batch ID missing from assignment")?;
    let batch = get_in(db, batch_id).map_err(|e| e.1)?.ok_or("batch missing")?;
    let Some((step, expected_role, prior)) = decision_role(&batch) else { return Ok(()) };
    if !matches!(step,"plan_checks"|"accept_combined") { return Ok(()); }
    if role != expected_role || batch["proof"][prior]["id"] != issue || decision_id(&batch,step,&issue) != assignment {
        return Err("utility request is outside this batch assignment".into());
    }
    let request = parse_utility_request(&batch, &detail)?;
    if let Some(old) = request.repairs {
        let catalog = utility_catalog(db).map_err(|e| e.1)?;
        if !catalog.contains_key(&old) || catalog.contains_key(&request.utility) {
            return Err("utility repair requires an enrolled original and a fresh versioned utility ID".into());
        }
    }
    if !inspected(db, assignment, &json!({"evidence":evidence}), &issue).map_err(|e| e.1)? {
        return Err(format!("utility request must cite this assignment's successful inspection of {issue}").into());
    }
    Ok(())
}

fn available_utility(db: &Connection, batch: &Value, tool: &str) -> Result<Option<Value>, HttpError> {
    let Some(approved) = utility_catalog(db)?.remove(tool) else { return Ok(None) };
    let dependency = &batch["proof"]["utility_requests"][tool];
    if let Some(case) = dependency["case"].as_str() {
        let Some(proposal) = reviewed_utility(db, case).map_err(internal)? else { return Ok(None) };
        let candidate: Option<String> = db.query_row(
            "SELECT candidate FROM tool_revisions WHERE id=?",
            [approved["implementation"]["revision"].as_str().ok_or_else(missing)?],
            |row| row.get(0)).optional().map_err(internal)?;
        if approved["implementation"]["commit"] != proposal["commit"]
            || candidate.as_deref() != proposal["check_receipt"].as_str() {
            return Ok(None);
        }
    } else if dependency["implementation"].is_object()
        && dependency["implementation"] != approved["implementation"] {
        return Ok(None);
    }
    Ok(Some(approved))
}

/// Validate exact content custody, including the receiver's size, before exposing
/// a frozen artifact. Matching only an invocation or digest is insufficient.
fn settled_utility_artifact(db: &Connection, reference: &Value) -> store::Result<()> {
    let id=reference["invocation"].as_str().ok_or("utility evidence lacks invocation")?;
    if reference.as_object().is_none_or(|fields| fields.len()!=3)
        || !hex(&reference["sha256"], &[64]) || reference["size"].as_u64().is_none_or(|size| size==0) {
        return Err("utility evidence has invalid content binding".into());
    }
    let valid: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM calls WHERE id=?1
        AND tool='artifact.put.v1' AND state='succeeded' AND artifact_sha256=?2
        AND json_extract(result,'$.invocation')=?1 AND json_extract(result,'$.sha256')=?2
        AND json_extract(result,'$.size')=?3)",
        params![id,reference["sha256"].as_str(),reference["size"].as_u64()], |row| row.get(0))?;
    if !valid { return Err("utility evidence is not the settled content-addressed artifact".into()); }
    Ok(())
}

// Additive immutable sections also support plans larger than one case-record page.
fn retain_utility_view(db: &Connection, child: &str, section: &str, content: &Value,
    receipt: &str) -> store::Result<Value> {
    let text=content.to_string();
    let mut retained = if text.len() > 16384 {
        let mut start=0; let mut pages=0;
        while start < text.len() {
            let mut end=(start+7000).min(text.len());
            while !text.is_char_boundary(end) { end-=1; }
            retain_utility_view(db,child,&format!("{section}/page-{pages}"),
                &json!({"text":&text[start..end]}),receipt)?;
            start=end; pages+=1;
        }
        json!({"page_section_prefix":format!("{section}/page-"),"page_revision":1,"pages":pages,
            "sha256":format!("{:x}",Sha256::digest(text.as_bytes())),
            "format":"concatenate page text in order, then parse JSON"})
    } else { content.clone() };
    // Paging must not hide exact artifact custody in escaped page text. Existing
    // case/artifact tools inspect the top-level binding on this immutable view.
    if let Some(artifact)=content.get("artifact") { retained["artifact"]=artifact.clone(); }
    if let Some(saved)=crate::case_records::read(db,child,section,Some(1))? {
        if saved["content"] != retained { return Err("utility dependency differs from its retained binding".into()); }
    } else {
        crate::case_records::put_validated(db,child,section,0,&retained,"core:utility-dependency",None,"",receipt)?;
    }
    Ok(json!({"section":section,"revision":1}))
}

/// Bind only structured selections from the child's exact frozen parent. Existing
/// v1 sections and admitted catalogs remain immutable on waiting-child recovery.
pub(crate) fn retain_utility_parent(db: &Connection, child: &str) -> store::Result<()> {
    let mut query = db.prepare("SELECT b.id,u.key,u.value,b.members,b.proof,b.request FROM production_batches b,
        json_each(b.proof,'$.utility_requests') u
        JOIN calls child ON child.id=json_extract(u.value,'$.case') AND child.tool='flow.start.v1'
        JOIN calls origin ON origin.id=json_extract(u.value,'$.issue') AND origin.job=child.job
        WHERE child.id=? AND b.stage NOT IN ('rejected','recovered')")?;
    let rows = query.query_map([child], |row| Ok((row.get::<_,String>(0)?,row.get::<_,String>(1)?,row.get::<_,String>(2)?,
        row.get::<_,String>(3)?,row.get::<_,String>(4)?,row.get::<_,String>(5)?)))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    if rows.is_empty() { return Ok(()); }
    if rows.len() != 1 { return Err("utility child has ambiguous parent dependency".into()); }
    let (parent, tool, raw, members, proof, request) = &rows[0];
    let dependency: Value = serde_json::from_str(raw)?;
    let members: Vec<Value> = serde_json::from_str(members)?;
    let proof: Value=serde_json::from_str(proof)?;
    let request: Value=serde_json::from_str(request)?;
    let selected = if let Some(selected)=dependency.get("dependencies") {
        let selected:Vec<UtilityDependency>=serde_json::from_value(selected.clone())?;
        if dependency["binding"]["source"] != proof["source"]
            || dependency["binding"]["revision"] != request["revision"]
            || !request["revision"].is_u64() || !hex(&proof["source"],&[40,64]) {
            return Err("utility dependencies differ from their frozen revision or candidate".into());
        }
        selected
    } else { vec![UtilityDependency {
        issue:dependency["issue"].as_str().ok_or("utility origin missing")?.to_owned(),
        assertions:vec![dependency["assertion"].as_str().ok_or("utility assertion missing")?.to_owned()]}] };
    validate_dependencies(&members,&selected)?;
    if !selected.iter().any(|d| json!(d.issue)==dependency["issue"] && d.assertions.iter().any(|a|json!(a)==dependency["assertion"])) {
        return Err("utility dependencies omit their origin assertion".into());
    }
    let recipe=dependency.get("recipe").filter(|r|!r.is_null());
    if let Some(recipe)=recipe { settled_utility_artifact(db,recipe)?; }
    // Validate every selected frozen artifact before retaining any read custody.
    for selection in &selected {
        let member=members.iter().find(|m|m["issue"]==selection.issue).unwrap();
        if dependency.get("dependencies").is_some() && !member["case_manifest"].is_null() {
            let frozen=&member["case_manifest"];
            if frozen["case"] != selection.issue || !frozen["revision"].is_u64()
                || !hex(&frozen["sha256"],&[64]) {
                return Err("utility member evidence differs from its frozen catalog".into());
            }
            for entry in frozen["entries"].as_array().ok_or("missing frozen utility evidence catalog")? {
                settled_utility_artifact(db,&entry["reference"])?;
            }
        }
    }
    crate::case_records::ensure_case(db,child)?;
    if dependency.get("dependencies").is_none() {
        // Preserve the legacy single-member section byte-for-byte.
        let member=members.iter().find(|m|m["issue"]==dependency["issue"]).unwrap();
        let mut content=json!({"parent":parent,"utility":tool,"member":dependency["issue"],
            "assertion":dependency["assertion"],"request_report":dependency["report"],
            "approved_plan":member["batch_acceptance"]["plan"],"source":proof["source"],"revision":request["revision"]});
        if let Some(recipe)=recipe { content["artifact"]=recipe.clone(); }
        let section=format!("reviewed/utility-dependency-{:x}",Sha256::digest(parent.as_bytes()));
        retain_utility_view(db,child,&section,&content,recipe.and_then(|r|r["invocation"].as_str()).unwrap_or(child))?;
        return Ok(());
    }
    let binding=json!({"parent":parent,"utility":tool,"source":proof["source"],"revision":request["revision"],
        "dependencies":selected,"request_report":dependency["report"],"recipe":recipe});
    let section=format!("reviewed/utility-dependency-v2-{:x}",Sha256::digest(binding.to_string().as_bytes()));
    let mut index=Vec::new();
    for (i,selection) in selected.iter().enumerate() {
        let member=members.iter().find(|m|m["issue"]==selection.issue).unwrap();
        let mut evidence=Vec::new();
        if let Some(entries)=member["case_manifest"]["entries"].as_array() {
            for (n,entry) in entries.iter().enumerate() {
                let content=json!({"member":selection.issue,"purpose":entry["purpose"],
                    "artifact":entry["reference"],"frozen_manifest":member["case_manifest"]["sha256"],
                    "manifest_revision":member["case_manifest"]["revision"],"provenance":entry["provenance"]});
                let reference=retain_utility_view(db,child,&format!("{section}/member-{i}/evidence-{n}"),
                    &content,entry["reference"]["invocation"].as_str().unwrap())?;
                evidence.push(reference);
            }
        }
        let content=json!({"issue":selection.issue,"assertions":selection.assertions,
            "approved_plan":member["batch_acceptance"]["plan"],"approval":member["batch_acceptance"]["mediator"],
            "definition":member["definition"],"publication":member["publication"],"evidence":evidence});
        let reference=retain_utility_view(db,child,&format!("{section}/member-{i}"),&content,child)?;
        index.push(json!({"issue":selection.issue,"assertions":selection.assertions,"reference":reference}));
    }
    let mut content=json!({"schema":"ascin.utility-dependency.v2","binding":binding,"members":index,
        "guidance":"Read each selected member reference and its evidence through case.record.read.v1 and artifact.read.v1. Plans retain their approved meaning; selection grants no new test scope. Additional interaction checks require normal planning/review against these requirements."});
    if let Some(recipe)=recipe { content["artifact"]=recipe.clone(); }
    retain_utility_view(db,child,&section,&content,recipe.and_then(|r|r["invocation"].as_str()).unwrap_or(child))?;
    Ok(())
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UtilityDependencyUpdate {
    request: String,
    child: String,
    revision: u64,
    source: String,
    expected_sha256: String,
    dependencies: Vec<UtilityDependency>,
}

fn update_utility_dependencies_in(db: &Connection, id: &str, tool: &str,
    input: &UtilityDependencyUpdate) -> Result<Value,HttpError> {
    validate_id(&input.request)?;
    let mut batch=get_in(db,id)?.ok_or_else(missing)?;
    let dependency=&batch["proof"]["utility_requests"][tool];
    let proposal=json!({"request":input.request,"child":input.child,"revision":input.revision,
        "source":input.source,"expected_sha256":input.expected_sha256,"dependencies":input.dependencies});
    let saved=&dependency["dependency_updates"][&input.request];
    if !saved.is_null() {
        if saved["input"] != proposal { return Err(conflict("utility dependency update replay differs from its original input")); }
        if batch["request"]["revision"] != input.revision || batch["proof"]["source"] != input.source
            || dependency["case"] != input.child {
            return Err(conflict("utility dependency update is stale for this frozen batch"));
        }
        return Ok(batch);
    }
    if dependency.get("dependencies").is_some() {
        return Err(conflict("utility dependency already has structured context; a new utility child is required for another binding"));
    }
    if batch["stage"] != "queued" || batch["proof"]["awaiting_utility"] != tool
        || dependency["case"] != input.child || batch["request"]["revision"] != input.revision
        || batch["proof"]["source"] != input.source || !hex(&json!(input.source),&[40,64]) {
        return Err(conflict("utility dependency update must match the waiting child, frozen revision and source"));
    }
    let digest=format!("{:x}",Sha256::digest(dependency.to_string().as_bytes()));
    if input.expected_sha256 != digest { return Err(conflict("utility dependency changed before this update")); }
    let active:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM occurrences o JOIN calls a ON a.id=o.id
        WHERE o.issue=? AND (a.state NOT IN ('succeeded','failed','cancelled','expired') OR EXISTS(
            SELECT 1 FROM assignment_calls ac JOIN calls c ON c.id=ac.invocation
            WHERE ac.assignment=o.id AND c.state NOT IN ('succeeded','failed','cancelled','expired'))))",
        [&input.child],|r|r.get(0)).map_err(internal)?;
    if active { return Err(conflict("utility child still has an admitted role or unsettled tool effect")); }
    let mut selected=dependency.clone(); selected["dependencies"]=json!(input.dependencies);
    validate_utility_dependency_selections(&batch,&selected).map_err(|e|conflict(&e.to_string()))?;
    selected["binding"]=json!({"revision":input.revision,"source":input.source});
    let now:String=db.query_row("SELECT strftime('%Y-%m-%dT%H:%M:%fZ','now')",[],|r|r.get(0)).map_err(internal)?;
    selected["dependency_updates"][&input.request]=json!({"input":proposal,"previous":dependency,
        "actor":"operator","at":now});
    batch["proof"]["utility_requests"][tool]=selected;
    set(db,&batch,"queued","validated utility dependency context updated; normal child continuation required")?;
    retain_utility_parent(db,&input.child).map_err(|e|conflict(&e.to_string()))?;
    get_in(db,id)?.ok_or_else(missing)
}

/// Explicit context repair for a quiescent pre-upgrade child. This grants no owner
/// answer, acceptance exception or enrollment bypass; Flow still needs its normal
/// fresh assignment/continuation and independent utility activation.
pub async fn update_utility_dependencies(
    State(hub):State<Hub>, Extension(actor):Extension<Actor>,
    Path((id,tool)):Path<(String,String)>, Json(input):Json<UtilityDependencyUpdate>,
) -> Result<Json<Value>,HttpError> {
    operator(&actor)?;
    let mut db=hub.db.lock().unwrap();
    let tx=db.transaction().map_err(internal)?; writable(&tx)?;
    let batch=update_utility_dependencies_in(&tx,&id,&tool,&input)?;
    tx.commit().map_err(internal)?;
    Ok(Json(batch))
}

fn request_utility(db: &Connection, batch: &mut Value, occurrence: Option<&str>, report: &str, utility: MissingUtility,
    recipe: Option<Value>) -> Result<(), HttpError>
{
    let catalog = utility_catalog(db)?;
    let prior = catalog.get(&utility.utility).cloned();
    let repaired = utility.repairs.as_deref().map(|old| catalog.get(old).cloned()
        .ok_or_else(|| conflict("utility repair requires an enrolled original implementation"))).transpose()?;
    if utility.repairs.is_some() && prior.is_some() {
        return Err(conflict("utility repair requires a fresh versioned utility ID"));
    }
    utility.validate().map_err(|e| conflict(&e.to_string()))?;
    utility.selections(batch["members"].as_array().ok_or_else(missing)?)
        .map_err(|e| conflict(&e.to_string()))?;
    let mut dependency = json!({"report":report,"occurrence":occurrence,"issue":utility.issue,"assertion":utility.assertion,
        "purpose":utility.purpose,"recipe":recipe});
    if let Some(selected) = &utility.dependencies {
        if !batch["request"]["revision"].is_u64() || !hex(&batch["proof"]["source"], &[40,64]) {
            return Err(conflict("shared utility dependencies require the exact frozen revision and source"));
        }
        dependency["dependencies"] = json!(selected);
        dependency["binding"] = json!({"revision":batch["request"]["revision"],"source":batch["proof"]["source"]});
    }
    if let Some(prior) = prior {
        dependency["implementation"] = prior["implementation"].clone();
    } else {
        let child = operation_id(batch["id"].as_str().ok_or_else(missing)?,
                                 "utility", &utility.utility).replace("batch-op-", "batch-utility-case-");
        let job: String = db.query_row("SELECT job FROM calls WHERE id=? AND tool='flow.start.v1'",
            [&utility.issue], |row| row.get(0)).map_err(internal)?;
        if let Some(repaired) = repaired {
            dependency["repairs"] = json!(utility.repairs);
            dependency["previous_implementation"] = repaired["implementation"].clone();
        }
        let directory = if let Some(original) = utility.repairs.as_deref() {
            enrolled_utility_directory(db, original).map_err(internal)?
        } else { format!("utilities/{}/", utility.utility) };
        let source_tool = directory.strip_prefix("utilities/").unwrap().trim_end_matches('/');
        let brief = format!(
            "Build the reusable Ascin utility {} for the batch dependency anchored by assertion {} on case {}. {}\n\n\
             Use the format in utilities/README.md. Keep all changes in utilities/{}/. It runs in \
             the isolated tool worker for computation. For live setup or observation, include a \
             disposable program with reviewed requirements as documented in that format. The Tester \
             should specify the independent check and Reviewer should verify it against the entry. \
             Flow publishes and validates the reviewed utility separately from a Core release. \
             The case manifest indexes a reviewed/utility-dependency section with the frozen \
             parent plans, selected assertion IDs and exact evidence; read that before asking for scope. \
             Structured selections define access; purpose prose grants no additional authority. \
             Develop any additional interaction checks through normal planning and review against the selected requirements.",
            utility.utility, utility.assertion, utility.issue, utility.purpose, source_tool);
        let brief = if let Some(old) = utility.repairs.as_deref() {
            format!("{brief}\n\nRepair the existing utility {old} in {directory}. Publish the manifest under the new immutable ID {} while retaining that directory entry path. Preserve its existing contract; retain the original utility binding and all other jobs’ exact pins. The new ID must pass the normal independent review, check, signing and activation lifecycle. Resume the normal combined planner and Batch Test Acceptor with the new ID.", utility.utility)
        } else { brief };
        match store::admit_as(db, &Actor::Operator, &child, "flow.start.v1", Some(&job),
            &json!({"request":brief})).map_err(internal)?
        {
            Admission::Accepted(_) => {}
            Admission::Draining => return Err(crate::draining()),
            _ => return Err(conflict("the member's managed intake cannot open the utility case")),
        }
        dependency["case"] = json!(child);
    }
    batch["proof"]["utility_requests"][&utility.utility] = dependency;
    batch["proof"]["awaiting_utility"] = json!(utility.utility);
    set(db, batch, "queued", &format!("Waiting for the validated disposable utility {}",utility.utility))
}

// Each frozen member carries the plan already approved at individual acceptance.
// Consume outstanding dependencies before dispatching the first combined planner.
fn dispatch_member_utility(db: &Connection, batch: &mut Value) -> Result<bool, HttpError> {
    if batch["stage"] != "planning-checks" || !versioned(batch)
        || batch["proof"]["planning_hold"].is_object() {
        return Ok(false);
    }
    let compose = batch["proof"]["compose"]["id"].as_str().ok_or_else(missing)?;
    let planner = decision_id(batch, "plan_checks", compose);
    if db.query_row("SELECT EXISTS(SELECT 1 FROM occurrences WHERE id=?)", [&planner], |r| r.get(0))
        .map_err(internal)? {
        return Ok(false);
    }
    for member in batch["members"].as_array().ok_or_else(missing)? {
        if let Err(error) = validate_member_utility_requests(member) {
            set(db, batch, "rejected", &error.to_string())?;
            return Ok(true);
        }
        let Some(requests) = member["batch_acceptance"]["utility_requests"].as_array() else { continue };
        for value in requests {
            let request = match serde_json::from_value::<MissingUtility>(value.clone()) {
                Ok(request) if request.validate().is_ok() && request.covers(member)
                    && request.selections(batch["members"].as_array().ok_or_else(missing)?).is_ok() => request,
                _ => {
                    set(db, batch, "rejected", "utility request differs from its member or approved assertion")?;
                    return Ok(true);
                }
            };
            if batch["proof"]["utility_requests"][&request.utility].is_null() {
                let receipt = member["disposable_acceptance"].as_str().ok_or_else(missing)?.to_owned();
                request_utility(db, batch, None, &receipt, request, None)?;
                return Ok(true);
            }
        }
    }
    Ok(false)
}

fn utility_operation_id(batch: &Value, id: &str, stage: &str, suffix: &str) -> String {
    let epoch = batch["proof"]["test_scope_epoch"].as_str()
        .or(batch["proof"]["utility_acceptance_return"].as_str()).unwrap_or("");
    let suffix = if !epoch.is_empty() && matches!(stage,
        "migration-baselines" | "disposable-readiness" | "prepare" | "disposable-runtime" | "verify" | "acceptance-testing") {
        format!("{suffix}:{epoch}")
    } else { suffix.to_owned() };
    let suffix = match (stage, batch["proof"]["program_readiness_failure"]["id"].as_str()) {
        ("disposable-readiness", Some(receipt)) => format!("{suffix}:{receipt}"),
        _ => suffix,
    };
    let suffix = if stage == "compose" {
        batch["proof"]["migration_mediation"]["report"].as_str()
            .map(|report| format!("{suffix}:{report}")).unwrap_or(suffix)
    } else { suffix };
    operation_id(id, stage, &suffix)
}

// Derive cancellation's original invocation with exactly the admission identity,
// including retry and utility-return epochs.
fn invocation_for(batch: &Value, stage: &str) -> Result<String, HttpError> {
    let id = batch["id"].as_str().ok_or_else(missing)?;
    let suffix = if stage == "recover" {
        batch["proof"]["recovery_request"].as_str().unwrap_or("")
    } else if stage == "compose" && batch["proof"]["repairs"].is_array() {
        batch["proof"]["repair_conflict"]["id"].as_str().unwrap_or("")
    } else if matches!(stage,"migration-baselines"|"migration-source"|"disposable-readiness") {
        batch["proof"]["migration_mediation"]["report"].as_str().unwrap_or("")
    } else if matches!(stage,"prepare"|"verify") {
        batch["proof"]["disposable_retries"][stage].as_str().or_else(||
            batch["proof"]["migration_mediation"]["report"].as_str()).unwrap_or("")
    } else if stage == "cancelled-prepare-observation" {
        batch["proof"]["cancelled_preparation"]["invocation"].as_str().ok_or_else(missing)?
    } else if stage == "cancelled-publication-observation" {
        batch["proof"]["cancelled_publication"]["invocation"].as_str().ok_or_else(missing)?
    } else if stage=="cleanup" {
        batch["proof"]["cleanup_request"].as_str().unwrap_or("")
    } else if stage == "acceptance-testing" {
        batch["proof"]["program_request"]["report"].as_str().unwrap_or("")
    } else {
        ""
    };
    let retrying_program = stage == "acceptance-testing"
        && batch["proof"]["program_request"]["member"].as_str().is_some_and(|issue| {
            let retry = &batch["proof"]["program_retries"][issue];
            retry["recipe"].is_object()
                && retry["recipe"] == batch["proof"]["program_request"]["recipe"]
                && retry["verification"] == batch["proof"]["verify"]["id"]
        });
    Ok(if retrying_program {
        utility_operation_id(batch, id, stage, &format!("{suffix}:read-retry"))
    } else {
        utility_operation_id(batch, id, stage, suffix)
    })
}

fn call(
    db: &Connection,
    batch: &Value,
    stage: &str,
    tool: &str,
    input: Value,
) -> Result<Option<Value>, HttpError> {
    let invocation = invocation_for(batch, stage)?;
    if let Some(receipt) = store::receipt(db, &invocation).map_err(internal)? {
        return match receipt.state.as_str() {
            "remote-queued" | "remote-running" => Ok(None),
            _ => Ok(Some(json!({"id":invocation,"state":receipt.state,
                "result":receipt.result,"detail":receipt.detail}))),
        };
    }
    let (job, revision) = if stage == "disposable-runtime"
        || matches!(tool, COMPOSE | COMPOSE_V2 | MIGRATION_SOURCE | BASELINES | READINESS | PREPARE | VERIFY | TEST_PROGRAM) {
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

fn batch_disposable_target(prepared: &Value, verified: &Value, composition: &Value, membership: &str) -> bool {
    if prepared.get("fresh_target").is_none() && prepared.get("disposable_vm").is_none() {
        return verified.get("fresh_target").is_none() && verified.get("disposable_vm").is_none();
    }
    selected(prepared)
        && prepared["fresh_target"].as_str().is_some_and(|slot| !slot.is_empty())
        && prepared["target_hub"].as_str().is_some_and(|hub| !hub.is_empty())
        && prepared["disposable_vm"]["instance"].as_str().is_some_and(|id| !id.is_empty())
        && hex(&prepared["disposable_vm"]["image_sha256"], &[64])
        && composition.is_string() && &prepared["composition"] == composition
        && prepared["membership_sha256"] == membership
        && prepared.as_object().is_some_and(|selection|
            selection.iter().all(|(key, expected)| verified.get(key) == Some(expected)))
}

/// Build the authoritative initial source disposition from retained, confirmed
/// publication/recovery evidence. Never copy a later draft's membership or
/// infer that a rollback (or deferral) rewrote the canonical Git ref.
fn retain_source_disposition(db: &Connection, batch: &mut Value, receipt: &Value)
    -> Result<(), HttpError>
{
    if !batch["proof"]["source_disposition"].is_null() {
        // A recovery replay must not overwrite any explicit delta resolutions.
        return Ok(());
    }
    let publication = &batch["proof"]["publish"];
    let (Some(invocation), Some(mut published)) =
        (publication["id"].as_str(), publication["result"].as_object().cloned()) else {
        // Older or incomplete evidence must not fabricate a publication.
        return Ok(());
    };
    if publication["state"] != "succeeded" || !hex(&publication["result"]["new"], &[40, 64])
        || !hex(&publication["result"]["artifact_sha256"], &[64])
    {
        return Ok(());
    }
    published.insert("invocation".into(), json!(invocation));
    let mut members = Vec::new();
    let mut deltas = Map::new();
    for member in batch["members"].as_array().ok_or_else(missing)? {
        let issue = member["issue"].as_str().ok_or_else(missing)?;
        let commit = member["publication"]["commit"].as_str().ok_or_else(missing)?;
        // Bind the historical placement of the frozen revision, not today's draft.
        let placement = if let (Some(job), Some(revision)) =
            (batch["request"]["batch_job"].as_str(), batch["request"]["revision"].as_u64())
        {
            let placed: Option<u64> = db.query_row(
                "SELECT revision FROM batch_placements WHERE job=?1 AND issue=?2
                 AND revision<=?3 AND (removed_revision IS NULL OR removed_revision>?3)",
                params![job, issue, revision], |row| row.get(0),
            ).optional().map_err(internal)?;
            placed.map(|revision| json!({"job":job,"revision":revision}))
                .unwrap_or_else(|| member["placement"].clone())
        } else { member["placement"].clone() };
        members.push(json!({"issue":issue, "placement":placement,
            "case_manifest":member["case_manifest"], "publication_receipt":member["publication_receipt"],
            "publication":member["publication"]}));
        let hash = format!("{:x}", Sha256::digest(json!([batch["id"], invocation, issue, commit]).to_string()));
        let delta = format!("delta-{}", &hash[..58]);
        deltas.insert(delta.clone(), json!({"id":delta, "issue":issue, "commit":commit, "status":"unresolved"}));
    }
    let reconciliation = &batch["proof"]["routine_recovery"];
    let operation = if reconciliation.is_object() && reconciliation["request"] == batch["proof"]["recovery_request"] {
        &reconciliation["operation"]
    } else { &receipt["id"] };
    let result = &receipt["result"];
    let disposition = json!({"version":1,"batch":batch["id"],
        "batch_job":batch["request"]["batch_job"],"revision":batch["request"]["revision"],
        "published":published,
        "recovery":{"operation":operation,"resolution":result["resolution"],"selected":result["selected"]},
        "members":members,"deltas":deltas});
    batch["proof"]["source_disposition"] = disposition;
    Ok(())
}

fn set(db: &Connection, batch: &Value, stage: &str, detail: &str) -> Result<(), HttpError> {
    db.execute("UPDATE production_batches SET stage=?,proof=?,detail=? WHERE id=?",
        params![stage, batch["proof"].to_string(), detail, batch["id"].as_str()])
        .map_err(internal)?;
    Ok(())
}

fn inspected(db: &Connection, assignment: &str, report: &Value, required: &str)
    -> Result<bool,HttpError>
{
    db.query_row("SELECT EXISTS(SELECT 1 FROM json_each(?2,'$.evidence') e
        JOIN assignment_calls a ON a.invocation=e.value AND a.assignment=?1
        JOIN calls c ON c.id=a.invocation AND c.tool='receipt.inspect.v1' AND c.state='succeeded'
        WHERE json_extract(c.input,'$.invocation')=?3)",
        params![assignment,report.to_string(),required],|r| r.get(0)).map_err(internal)
}

type MemberAcceptance = (String, Option<String>, Option<String>, Option<String>);

fn member_acceptance(
    db: &Connection, member: &Value, production: &Value,
) -> Result<Option<MemberAcceptance>, HttpError> {
    db.query_row(
        "SELECT a.state,o.report,r.result,a.detail FROM occurrences o JOIN calls a ON a.id=o.id
         LEFT JOIN calls r ON r.id=o.report AND r.state='succeeded'
         WHERE o.id=?1 AND o.issue=?2 AND json_extract(o.request,'$.role')='production-acceptor.flow.v1'
           AND o.dispatcher=?3
           AND json_extract(json_extract(o.request,'$.instructions'),'$.production')=json(?4)",
        params![member["production_occurrence"].as_str(), member["issue"].as_str(),
            member["dispatcher"].as_str(), production.to_string()],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
    ).optional().map_err(internal)
}

fn member_receipts(db: &Connection, batch: &mut Value) -> Result<bool, HttpError> {
    let mut receipts = serde_json::Map::new();
    let mut complete = true;
    for member in batch["members"].as_array().ok_or_else(missing)? {
        let issue = member["issue"].as_str().ok_or_else(missing)?;
        let key = member["production_occurrence"].as_str().ok_or_else(missing)?;
        let (id, report) = match member_acceptance(db, member, &batch["proof"]["production"])? {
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
        let report=if batch["request"]["batch_job"].is_string() && report["outcome"]=="passed"
            && !inspected(db,key,&report,batch["proof"]["production"]["observation"].as_str().ok_or_else(missing)?)?
        {
            json!({"outcome":"blocked","detail":"Test Acceptor must inspect the exact serving observation receipt."})
        } else { report };
        let report = if versioned(batch) && report["outcome"] == "passed" {
            let behavioral = &batch["proof"]["production"]["member_checks"][issue];
            match behavioral["status"].as_str() {
                Some("failed") => json!({"outcome":"failed","detail":behavioral["detail"]}),
                _ if behavioral["passed"] != true => json!({"outcome":"blocked","detail":behavioral["detail"]}),
                _ => report,
            }
        } else {
            report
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
    let retries=batch["proof"]["acceptance_retries"].clone();
    for member in batch["members"].as_array_mut().ok_or_else(missing)? {
        let issue = member["issue"].as_str().ok_or_else(missing)?;
        let digest = format!("{:x}", Sha256::digest(json!([id, issue]).to_string().as_bytes()));
        let retry = &retries[issue];
        let key = retry["occurrence"].as_str().map(str::to_owned)
            .unwrap_or_else(|| format!("occ-batch-{}", &digest[..32]));
        let parent: Option<String> = db.query_row(
            "SELECT o.id FROM occurrences o WHERE o.issue=?1 AND o.id<>?2
             ORDER BY o.rowid DESC LIMIT 1",
            params![issue, key], |r| r.get(0),
        ).optional().map_err(internal)?;
        member["production_occurrence"] = json!(key);
        member["production_parent"] = json!(parent);
        if let Some(decision)=retry["decision"].as_str() {
            member["acceptance_addendum"]=json!(decision);
        }
    }
    Ok(())
}

// A failed combined source suite can open an ordinary independently reviewed
// successor. No existing member or frozen source is replaced by this handoff.
fn disposable_repair_case(db: &Connection, batch: &mut Value, report: &str, finding: &Value)
    -> Result<bool,HttpError>
{
    let failed = &batch["proof"]["disposable_failure"];
    let Some(suite) = finding["suite"].as_str() else { return Ok(false); };
    let Some(members) = finding["members"].as_array() else { return Ok(false); };
    let Some(diagnostics) = finding["diagnostics"].as_str() else { return Ok(false); };
    if finding.as_object().map_or(0,|f|f.len()) != 6 || finding["action"] != "repair"
        || failed["stage"] != "prepare" || finding["operation"] != failed["id"]
        || !matches!(finding["role"].as_str(),Some("Tester"|"Coder"|"Migrator"|"Deployer"))
        || diagnostics.trim().is_empty() || diagnostics.len()>1800 || members.is_empty() || members.len()>16
        || members.iter().any(|issue| !issue.is_string() || !batch["members"].as_array().unwrap().iter()
            .any(|member|member["issue"]==*issue))
    { return Ok(false); }
    let valid:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM calls c JOIN jobs j ON j.id=c.job
        JOIN job_source_commits p ON p.job=j.id AND p.role='coordination-source'
        WHERE c.id=?1 AND c.tool='coordination.check.v1' AND c.state='failed'
          AND j.candidate=?2 AND p.commit_id=?3)",
        params![suite,batch["proof"]["compose"]["id"].as_str(),batch["proof"]["source"].as_str()],
        |row|row.get(0)).map_err(internal)?;
    if !valid { return Ok(false); }
    let parent = members[0].as_str().ok_or_else(missing)?;
    let job:String=db.query_row("SELECT job FROM calls WHERE id=? AND tool='flow.start.v1'",[parent],|r|r.get(0)).map_err(internal)?;
    let child=operation_id(batch["id"].as_str().ok_or_else(missing)?,"disposable-repair",report)
        .replace("batch-op-","batch-repair-case-");
    let mut references=vec![failed["id"].clone(),json!(suite),json!(report),batch["proof"]["compose"]["id"].clone()];
    for member in batch["members"].as_array().ok_or_else(missing)? {
        for field in ["issue","publication_receipt","disposable_acceptance","disposable_verification"] {
            if member[field].is_string() && !references.contains(&member[field]) {
                references.push(member[field].clone());
            }
        }
    }
    let compose=batch["proof"]["compose"]["id"].clone();
    let context=json!({"batch":batch["id"],"revision":batch["request"]["revision"],"source":batch["proof"]["source"],
        "definition":batch["request"]["definition"],"members":members,"specialist":finding["role"],
        "failed_operation":failed["id"],"suite":suite,"report":report,"compose":compose,"references":references});
    let brief=json!({"batch_disposable_repair":context,"request":format!(
        "Repair the failed combined source suite. {}. Inspect the linked failure, suite and specialist report. \
         Reproduce on the exact pinned combined source, preserve every frozen member's acceptance requirements, \
         and use the ordinary Scoper, Tester, Coder and independent Reviewer chain. Any replacement needs \
         fresh individual acceptance, explicit batch placement and approval of the new frozen revision. \
         The rejected attempt remains immutable; do not publish or reuse its approval.",diagnostics)}).to_string();
    if brief.len()>4096 { return Err(conflict("linked repair brief exceeds managed intake limit; narrow the actionable finding")); }
    match store::admit_as(db,&Actor::Operator,&child,"flow.start.v1",Some(&job),&json!({"request":brief})).map_err(internal)? {
        Admission::Accepted(_) => {}, Admission::Draining => return Err(crate::draining()),
        _ => return Err(conflict("the selected member's managed repair intake is unavailable")),
    }
    batch["proof"]["disposable_repair"]=json!({"case":child,"context":context,"finding":finding});
    Ok(true)
}

pub(crate) fn repair_case_context(db:&Connection, issue:&str, instructions:&str)
    -> Result<Option<(String,Vec<String>)>,HttpError>
{
    if !issue.starts_with("batch-repair-case-") { return Ok(None); }
    let context:Value=decode(instructions)?;
    let saved:Option<String>=db.query_row("SELECT json_extract(proof,'$.disposable_repair.context')
        FROM production_batches WHERE stage='rejected' AND json_extract(proof,'$.disposable_repair.case')=?",
        [issue],|row|row.get(0)).optional().map_err(internal)?;
    let saved:Value=decode(&saved.ok_or_else(forbidden)?)?;
    if context["batch_disposable_repair"]!=saved { return Err(forbidden()); }
    let references=saved["references"].as_array().ok_or_else(missing)?.iter()
        .map(|v|v.as_str().map(str::to_owned).ok_or_else(missing)).collect::<Result<Vec<_>,_>>()?;
    let compose=saved["compose"].as_str().ok_or_else(missing)?.to_owned();
    Ok(Some((compose,references)))
}

fn member_cancelled(db: &Connection, stage: &str, args: &Value) -> Result<bool, HttpError> {
    let cancelled: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM json_each(?1) m JOIN calls c ON c.id=json_extract(m.value,'$.issue')
           JOIN cancelled_jobs j ON j.job=c.job)
         OR EXISTS(SELECT 1 FROM cancelled_jobs WHERE job=?2)",
        params![args["members"].to_string(),args["request"]["batch_job"].as_str()], |r| r.get(0),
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

fn reported_artifact(db: &Connection, assignment: &str, report: &Value, limit: i64) -> Result<Option<Value>, HttpError> {
    let mut query = db.prepare("SELECT c.result FROM json_each(?2,'$.evidence') e
        JOIN assignment_calls a ON a.invocation=e.value AND a.assignment=?1
        JOIN calls c ON c.id=a.invocation AND c.tool='artifact.put.v1' AND c.state='succeeded'
        WHERE json_extract(c.result,'$.invocation')=c.id
        AND json_extract(c.result,'$.size') BETWEEN 1 AND ?3 LIMIT 2").map_err(internal)?;
    let results = query.query_map(params![assignment,report.to_string(),limit], |r| r.get::<_,String>(0))
        .map_err(internal)?.collect::<Result<Vec<_>,_>>().map_err(internal)?;
    match results.as_slice() {
        [recipe] => decode(recipe).map(Some),
        _ => Ok(None),
    }
}

fn assignment_source_pin(db: &Connection, assignment: &str) -> Result<Value,HttpError> {
    let mut query = db.prepare("SELECT p.role,p.commit_id FROM job_source_commits p
        JOIN calls a ON a.job=p.job WHERE a.id=? ORDER BY p.role").map_err(internal)?;
    let pins = query.query_map([assignment], |row| Ok((row.get::<_,String>(0)?,row.get::<_,String>(1)?)))
        .map_err(internal)?.collect::<rusqlite::Result<Vec<_>>>().map_err(internal)?;
    Ok(Value::Object(pins.into_iter().map(|(role,commit)| (role,json!(commit))).collect()))
}

fn planning_binding(batch: &Value, stage: &str, source_pin: Value) -> Value {
    json!({"batch":batch["id"],"revision":batch["request"]["revision"],"stage":stage,
        "source_pin":source_pin,"source":if stage == "planning-source" {
            &batch["request"]["expected_main"]
        } else { &batch["proof"]["source"] }})
}

// The report and its evidence pointers remain immutable; only the batch's
// active hold and append-only retry lineage change.
fn planning_hold(db: &Connection, batch: &mut Value, stage: &str, step: &str,
    prior: &str, occurrence: &str, report: &str, outcome: &Value) -> Result<(),HttpError>
{
    let pin = assignment_source_pin(db,occurrence)?;
    batch["proof"]["planning_hold"] = json!({
        "binding":planning_binding(batch,stage,pin),"step":step,"prior":prior,
        "occurrence":occurrence,"report":report,"outcome":outcome,
        "base":planning_base_id(batch,step,prior)
    });
    set(db,batch,stage,"Planning report held for scoped mediation")
}

fn correction_matches(hold: &Value, correction: &Value) -> bool {
    correction.as_object().is_some_and(|fields| fields.len()==4)
        && correction["action"] == "retry-planning"
        && correction["binding"] == hold["binding"]
        && correction["blocked_report"] == hold["report"]
        && correction["correction"].as_str().is_some_and(|s| !s.trim().is_empty() && s.len()<=4096)
}

fn owned_planning_evidence(db: &Connection, hold: &Value) -> Result<Option<Vec<String>>,HttpError> {
    let Some(evidence) = hold["outcome"]["evidence"].as_array() else { return Ok(None); };
    let mut ids = Vec::new();
    for value in evidence {
        let Some(id) = value.as_str() else { return Ok(None); };
        let owned: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM assignment_calls a
            JOIN calls c ON c.id=a.invocation WHERE a.assignment=?1 AND c.id=?2
            AND c.state IN ('succeeded','failed'))",
            params![hold["occurrence"].as_str(),id], |row| row.get(0)).map_err(internal)?;
        if !owned { return Ok(None); }
        ids.push(id.to_owned());
    }
    Ok(Some(ids))
}

fn apply_planning_mediation(db: &Connection, batch: &mut Value, stage: &str, prior: &str,
    occurrence: &str, report: &str, outcome: &Value) -> Result<(),HttpError>
{
    let hold = batch["proof"]["planning_hold"].clone();
    let pin = assignment_source_pin(db,occurrence)?;
    if pin.as_object().is_none_or(|pins| pins.is_empty())
        || hold["binding"] != planning_binding(batch,stage,pin)
        || hold["prior"] != prior
        || hold["base"] != planning_base_id(batch,hold["step"].as_str().ok_or_else(missing)?,prior)
    {
        return set(db,batch,stage,"Planning mediation binding differs from the held stage or source pin");
    }
    let Some(mut required) = owned_planning_evidence(db,&hold)? else {
        return set(db,batch,stage,"Planning mediation cannot validate the held evidence");
    };
    required.extend([prior.to_owned(),hold["report"].as_str().ok_or_else(missing)?.to_owned()]);
    for id in required {
        if !inspected(db,occurrence,outcome,&id)? {
            return set(db,batch,stage,"Planning mediation did not inspect the exact held evidence");
        }
    }
    let owner_decision: Option<String> = db.query_row(
        "SELECT answer FROM continuations WHERE parent=?", [occurrence], |row| row.get(0)
    ).optional().map_err(internal)?;
    let correction = outcome["detail"].as_str().and_then(|s|decode(s).ok());
    let mediator_approved = outcome["outcome"] == "passed"
        && correction.as_ref().is_some_and(|c| correction_matches(&hold,c));
    let (correction, owner) = if mediator_approved {
        (correction.unwrap(),None)
    } else if let Some(answer) = owner_decision {
        let correction = decode(&answer).unwrap_or(Value::Null);
        if !correction_matches(&hold,&correction) {
            return set(db,batch,stage,"Owner correction does not match the held planning binding");
        }
        (correction,Some(answer))
    } else {
        return set(db,batch,stage,"Planning mediation requires an owner decision");
    };
    let step = hold["step"].as_str().ok_or_else(missing)?.to_owned();
    let mediation = json!({"occurrence":occurrence,"report":report,"outcome":outcome,
        "correction":correction,"owner_decision":owner});
    let retry = json!({"base":hold["base"],"hold":hold,"mediation":mediation});
    if !batch["proof"]["planning_history"].is_array() {
        batch["proof"]["planning_history"] = json!([]);
    }
    batch["proof"]["planning_history"].as_array_mut().unwrap().push(retry.clone());
    batch["proof"]["planning_retries"][&step] = retry;
    batch["proof"]["planning_hold"] = Value::Null;
    set(db,batch,stage,"Mediator recorded the scoped planning correction")
}

fn batch_evidence(db: &Connection, batch: &Value) -> Result<Value, HttpError> {
    let mut members = Vec::new();
    for member in batch["members"].as_array().ok_or_else(missing)? {
        let observation = member["disposable_verification"].as_str().ok_or_else(missing)?;
        let verified = settled(db, observation, "maintenance.observe.v1")?;
        let mut evidence = json!({
            "issue":member["issue"],"publication":member["publication_receipt"],
            "acceptance":member["disposable_acceptance"],"verification":observation,
            "regression":member["publication"]["regression"],"review_check":member["publication"]["check"],
            "recipe":verified["installed_checks"]["recipe"],"probe_result":verified["probe_result"],
            "source_regressions":member["source_regressions"],"case_manifest":member["case_manifest"],
        });
        if !member["batch_acceptance"].is_null() {
            evidence["batch_acceptance"] = member["batch_acceptance"].clone();
        }
        members.push(evidence);
    }
    let compose = &batch["proof"]["compose"];
    let source = if batch["stage"] == "planning-repair"
        || (batch["stage"] == "planning-migration-support" && batch["proof"]["migration_hold"]["step"] == "repair")
    {
        Value::Null
    } else {
        compose["id"].clone()
    };
    let mut evidence = json!({"members":members,"compose":source,
        "repairs":batch["proof"]["repairs"],"recipe":batch["proof"]["plan_checks"]["recipe"],
        "migration":batch["proof"]["migrator"]["report"],"migration_source":batch["proof"]["migration-source"]["id"],
        "migration_artifact":batch["proof"]["migrator"]["artifact"]});
    for key in ["migration_hold", "migration_mediation", "composition_recoveries", "owner_test_exceptions",
                "planning_hold"] {
        if batch["proof"][key].is_object() || batch["proof"][key].is_array() {
            evidence[key] = batch["proof"][key].clone();
        }
    }
    if batch["proof"]["source_reconciliation_required"].is_object() {
        evidence["source_reconciliation_required"] = batch["proof"]["source_reconciliation_required"].clone();
        evidence["source_reconciliation_review"] = json!({
            "candidate":batch["proof"]["source"],
            "contract":"Retain each original frozen member with all checks, or independently review a selected, individually accepted compensation member. For compensation the Batch Reviewer must return JSON detail with source_compensations mapping each delta ID to {issue,commit,candidate}; candidate is the exact combined source. Do not defer these checks."
        });
    }
    if let Some((step,_,prior)) = decision_role(batch) {
        if let Some(reference) = batch["proof"][prior]["id"].as_str() {
            if let Some(retry) = active_planning_retry(batch,step,reference) {
                evidence["planning_retry"] = retry.clone();
            }
        }
    }
    if batch["stage"] == "planning-disposable-repair" {
        let mut query=db.prepare("SELECT c.id,c.detail FROM calls c JOIN jobs j ON j.id=c.job
            JOIN job_source_commits p ON p.job=j.id AND p.role='coordination-source'
            WHERE c.tool='coordination.check.v1' AND c.state='failed' AND j.candidate=?1 AND p.commit_id=?2
            ORDER BY c.rowid").map_err(internal)?;
        let rows=query.query_map(params![compose["id"].as_str(),batch["proof"]["source"].as_str()],
            |row|Ok(json!({"id":row.get::<_,String>(0)?,"detail":row.get::<_,Option<String>>(1)?})))
            .map_err(internal)?.collect::<rusqlite::Result<Vec<_>>>().map_err(internal)?;
        evidence["disposable_suite_failures"]=json!(rows);
    }
    if batch["stage"] == "planning-checks" {
        if let Some(id) = batch["proof"]["program_readiness_failure"]["id"].as_str() {
            evidence["program_readiness_failure"] = json!(id);
        }
        if let Some(requests) = batch["proof"]["utility_requests"].as_object() {
            evidence["utility_requests"] = json!(requests.iter().map(|(tool, request)| (
                tool.clone(), json!({"recipe":request["recipe"],"implementation":request["implementation"],
                    "repairs":request["repairs"],"previous_implementation":request["previous_implementation"],
                    "dependencies":request["dependencies"],"binding":request["binding"]})
            )).collect::<Map<_, _>>());
        }
    }
    if batch["stage"] == "combined-accepting" && batch["proof"]["verify"]["result"]["deferred_programs"].is_object() {
        evidence["programs"] = batch["proof"]["verify"]["result"]["deferred_programs"].clone();
        evidence["program_results"] = batch["proof"]["program_results"].clone();
        for capability in ["program_actions", "program_utilities"] {
            if let Some(enrolled) = batch["proof"]["verify"]["result"].get(capability) {
                evidence[capability] = enrolled.clone();
            }
        }
    }
    Ok(evidence)
}

fn required_inspections(batch: &Value, step: &str) -> Vec<String> {
    let mut required = Vec::new();
    let members = batch["members"].as_array().expect("admitted batch members");
    match step {
        "implementer" => {
            for member in members {
                required.extend([&member["publication_receipt"], &member["disposable_acceptance"]]);
            }
        }
        "plan_checks" if batch["proof"]["program_readiness_failure"]["id"].is_string()
            && batch["proof"]["program_readiness_failure"]["id"] == batch["proof"]["check_plan_replan"]["epoch"] =>
        {
            required.push(&batch["proof"]["program_readiness_failure"]["id"]);
        }
        "migration_mediation" if batch["proof"]["planning_hold"].is_object() =>
            required.push(&batch["proof"]["planning_hold"]["report"]),
        "migration_mediation" => required.push(&batch["proof"]["migration_hold"]["report"]),
        "migrator" => required.push(&batch["proof"]["compose"]["id"]),
        "review" => {
            required.extend([&batch["proof"]["compose"]["id"], &batch["proof"]["migrator"]["report"],
                            &batch["proof"]["migration-source"]["id"]]);
            if let Some(deltas) = batch["proof"]["source_reconciliation_required"].as_object() {
                for obligation in deltas.values() {
                    required.extend([&obligation["publication"], &obligation["acceptance"],
                        &obligation["member"]["publication"]["check"]]);
                }
            }
        }
        "accept_combined" => {
            let results = &batch["proof"]["verify"]["result"]["member_results"];
            for member in members {
                if let Some(issue) = member["issue"].as_str() {
                    required.push(&results[issue]["regression"]);
                    if let Some(ledger) = results[issue]["source_regressions"].as_array() {
                        for entry in ledger { required.push(&entry["rerun"]); }
                    }
                }
            }
        }
        _ => {}
    }
    required.into_iter().filter_map(|id| id.as_str().map(str::to_owned)).collect()
}

fn reviewed_regression_ledger(db: &Connection, publication: &Value) -> Result<Value, HttpError> {
    let Some(check) = publication["check"].as_str() else { return Ok(json!([])); };
    let mut query = db.prepare("SELECT c.id,c.result FROM assignment_calls origin
        JOIN occurrences reviewer ON reviewer.id=origin.assignment
        JOIN calls report ON report.id=reviewer.report AND report.state='succeeded'
        JOIN json_each(report.result,'$.evidence') evidence
        JOIN assignment_calls owned ON owned.assignment=reviewer.id AND owned.invocation=evidence.value
        JOIN calls c ON c.id=owned.invocation AND c.tool='case.check.v1' AND c.state='succeeded'
        WHERE origin.invocation=?1 AND json_extract(reviewer.request,'$.role')='reviewer.flow.v1' ORDER BY c.id").map_err(internal)?;
    let rows = query.query_map([check], |r| Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?)))
        .map_err(internal)?.collect::<Result<Vec<_>,_>>().map_err(internal)?;
    let mut expected = Vec::new();
    for (id, raw) in rows {
        let result: Value = decode(&raw)?;
        if result["passed"] == true && result["tree"] == publication["tree"]
            && ((result["patch"] == publication["patch"] && result["base"] == publication["base"])
                || (result["patch"].is_null() && result["base"] == publication["commit"]))
            && hex(&result["regression"]["sha256"], &[64]) {
            expected.push(json!({"check":id,"regression":result["regression"]}));
        }
    }
    Ok(json!(expected))
}

fn source_regressions_match(db: &Connection, member: &Value, check: &Value, source: &Value) -> bool {
    let Some(expected) = member.get("source_regressions") else { return true; };
    let Some(ledger) = expected.as_array() else { return false; };
    let Some(actual) = check["source_regressions"].as_array() else { return false; };
    !ledger.is_empty() && actual.len() == ledger.len() && ledger.iter().zip(actual).all(|(approved, rerun)| {
        approved["check"] == rerun["check"] && approved["regression"] == rerun["regression"]
            && rerun["rerun"].as_str().and_then(|id| settled(db,id,"case.check.v1").ok())
                .is_some_and(|result| result["passed"] == true && result["base"] == *source
                    && result["regression"] == approved["regression"] && result["patch"].is_null())
    })
}

fn checks_cover_members(batch: &Value, results: &Value, expected: impl Fn(&Value) -> bool) -> bool {
    let members = batch["members"].as_array().expect("admitted batch members");
    results.as_object().is_some_and(|checks| checks.len() == members.len() && members.iter().all(|member| {
        member["issue"].as_str().and_then(|issue| checks.get(issue)).is_some_and(&expected)
    }))
}

fn has_batch_acceptance_evidence(member: &Value, check: &Value, selected: &Value, recipe: &Value) -> bool {
    let obligation = &member["batch_acceptance"];
    if obligation.is_null() {
        return true;
    }
    let scenario = &check["batch_acceptance"];
    scenario["binding"] == *obligation
        && scenario["target"] == *selected
        && scenario["recipe"] == *recipe && recipe.is_object()
        && obligation["plan"]["assertions"].as_array().zip(scenario["steps"].as_array())
            .is_some_and(|(assertions, evidence)| !assertions.is_empty()
                && assertions.len() == evidence.len()
                && assertions.iter().zip(evidence).all(|(id, result)| {
                    result["id"] == *id && result["passed"] == true
                        && result["receipts"].as_array().is_some_and(|items| !items.is_empty()
                            && items.iter().all(|item| item["id"].as_str().is_some_and(|id|
                                validate_id(id).is_ok())))
                }))
}

fn requested_program(db: &Connection, batch: &Value, occurrence: &str, outcome: &Value)
    -> Result<Option<(String, Value)>, HttpError>
{
    let Some(request) = outcome["detail"].as_str().and_then(|detail| decode(detail).ok()) else {
        return Ok(None);
    };
    let Some(issue) = request["test_member"].as_str() else { return Ok(None); };
    let approved = &batch["proof"]["verify"]["result"]["deferred_programs"][issue];
    if request.as_object().is_none_or(|fields| fields.len()!=2) || !approved.is_object()
        || batch["proof"]["program_results"][issue]["state"] == "succeeded"
    {
        return Ok(None);
    }
    let reference = &request["recipe"];
    if !reference.is_object() || !hex(&reference["sha256"], &[64])
        || reference["size"].as_u64().is_none_or(|size| size == 0 || size > 65536)
        || reference["invocation"].as_str().is_none_or(|id| validate_id(id).is_err())
        || reference == &batch["proof"]["program_results"][issue]["recipe"]
    {
        return Ok(None);
    }
    if approved["program"] != *reference
        && reported_artifact(db, occurrence, outcome, 65536)?.as_ref() != Some(reference)
    {
        return Ok(None);
    }
    Ok(Some((issue.to_owned(), reference.clone())))
}

// Reviewer readiness distinguishes deferred programs (including late-authored null
// programs) from declarative scenarios. Never let a receiver shrink that frozen set.
fn deferred_programs_match(batch: &Value, result: &Value) -> bool {
    let Some(bindings) = batch["proof"]["disposable-readiness"]["result"]["recipes"]["members"].as_object() else {
        // Saved older batches predate recipe readiness. Preserve declarative cases,
        // but a frozen Tester program still requires its own deferred declaration.
        return batch["members"].as_array().is_none_or(|members| members.iter().all(|member| {
            let program=&member["batch_acceptance"]["program"];
            !program.is_object() || member["issue"].as_str().is_some_and(|issue|
                result["deferred_programs"][issue]["program"] == *program)
        }));
    };
    let members = batch["members"].as_array().expect("admitted batch members");
    if bindings.len() != members.len() || members.iter().any(|member|
        member["issue"].as_str().is_none_or(|issue| !bindings.contains_key(issue))) {
        return false;
    }
    let expected = bindings.iter().filter(|(_, binding)| binding.get("program").is_some()).collect::<Vec<_>>();
    let deferred = &result["deferred_programs"];
    if expected.is_empty() && deferred.is_null() { return true; }
    deferred.as_object().is_some_and(|actual| actual.len() == expected.len()
        && expected.iter().all(|(issue,binding)| actual.get(*issue) == Some(*binding)))
}

fn verified_member_checks(db: &Connection, batch: &Value, result: &Value) -> bool {
    deferred_programs_match(batch,result) && checks_cover_members(batch,&result["member_results"], |_| true)
        && batch["members"].as_array().expect("admitted batch members").iter().all(|member| {
            let issue = member["issue"].as_str().unwrap_or_default();
            let check = &result["member_results"][issue];
            let readiness = &batch["proof"]["disposable-readiness"]["result"];
            let binding = &readiness["recipes"]["members"][issue];
            check["passed"] == true && source_regressions_match(db,member,check,&batch["proof"]["source"])
                && if binding.get("program").is_some() {
                    check["deferred"] == true && result["deferred_programs"][issue] == *binding
                        && binding["batch_acceptance"] == member["batch_acceptance"]
                } else {
                    result["deferred_programs"][issue].is_null() && has_batch_acceptance_evidence(member,check,
                        &batch["proof"]["prepare"]["result"]["selected"],&readiness["combined_recipe"])
                }
        })
}

fn program_evidence(db: &Connection, batch: &Value, occurrence: &str, outcome: &Value)
    -> Result<bool, HttpError>
{
    let verified = &batch["proof"]["verify"];
    if !deferred_programs_match(batch,&verified["result"]) { return Ok(false); }
    // Replayed proof must retain the receiver's original required member set.
    let Some(id) = verified["id"].as_str() else { return Ok(false); };
    let original: Option<String> = db.query_row(
        "SELECT result FROM calls WHERE id=?1 AND tool=?2 AND state='succeeded' AND result IS NOT NULL",
        params![id,VERIFY], |row|row.get(0)).optional().map_err(internal)?;
    let Some(original) = original else { return Ok(false); };
    let original=decode(&original)?;
    if original["deferred_programs"] != verified["result"]["deferred_programs"]
        || original["member_results"] != verified["result"]["member_results"] { return Ok(false); }
    if let Some(programs) = verified["result"]["deferred_programs"].as_object() {
        for issue in programs.keys() {
            let proof = &batch["proof"]["program_results"][issue];
            let Some(id) = proof["id"].as_str() else { return Ok(false); };
            if proof["state"] != "succeeded"
                || (!proof["verification"].is_null() && proof["verification"] != batch["proof"]["verify"]["id"])
                || !inspected(db,occurrence,outcome,id)? {
                return Ok(false);
            }
            // Older saved results omit the verification pointer. The original native
            // invocation still identifies its member, recipe, verification and target.
            let receipt: Option<(String, String)> = db.query_row(
                "SELECT input,result FROM calls WHERE id=?1 AND tool=?2 AND state='succeeded' AND result IS NOT NULL",
                params![id, TEST_PROGRAM], |row| Ok((row.get(0)?, row.get(1)?)),
            ).optional().map_err(internal)?;
            let Some((input, result)) = receipt else { return Ok(false); };
            let input = decode(&input)?;
            let result = decode(&result)?;
            let member = batch["members"].as_array().and_then(|members|
                members.iter().find(|member| member["issue"].as_str() == Some(issue)));
            if input["batch"] != batch["id"] || input["member"].as_str() != Some(issue)
                || input["verification"] != batch["proof"]["verify"]["id"] || input["recipe"] != proof["recipe"]
                || result["member"] != input["member"] || result["verification"] != input["verification"]
                || result["passed"] != true || !member.is_some_and(|member| has_batch_acceptance_evidence(
                    member, &result, &batch["proof"]["prepare"]["result"]["selected"], &proof["recipe"]))
            {
                return Ok(false);
            }
        }
    }
    Ok(true)
}

fn retain_acceptance_return(batch: &mut Value, report: &str) {
    let proof = batch["proof"].as_object_mut().expect("stored batch proof");
    let mut retained = Map::new();
    for key in ["plan_checks", "migration-baselines", "migrator", "disposable-readiness", "review",
        "prepare", "disposable-runtime", "verify", "program_request", "program_results",
        "program_retries", "accept_combined", "disposable_retries"]
    {
        if let Some(value) = proof.remove(key) {
            retained.insert(key.to_owned(), value);
        }
    }
    batch["proof"]["utility_returns"][report] = Value::Object(retained);
    batch["proof"]["utility_acceptance_return"] = json!(report);
}

fn program_failure(db: &Connection, batch: &Value, receipt: &Value)
    -> Result<Option<String>, HttpError>
{
    if receipt["state"] != "failed" {
        return Ok(None);
    }
    db.query_row(
        "SELECT json_extract(outcome,'$.program_failure') FROM receiver_attempts
         WHERE invocation=?1 AND json_extract(outcome,'$.batch')=?2",
        params![receipt["id"].as_str(), batch["id"].as_str()],
        |row| row.get(0),
    ).optional().map(Option::flatten).map_err(internal)
}

fn recover_program_readiness(db: &Connection, batch: &mut Value, receipt: &Value)
    -> Result<bool, HttpError>
{
    if batch["request"]["workflow_version"] != 4 || receipt["state"] != "failed"
        || !batch["proof"]["program_readiness_failure"].is_null()
        || !receipt["detail"].as_str().is_some_and(|detail| detail.starts_with("Program readiness: "))
    {
        return Ok(false);
    }
    let compose = batch["proof"]["compose"]["id"].as_str().ok_or_else(missing)?;
    let parent = decision_id(batch, "plan_checks", compose);
    batch["proof"]["check_plan_replan"] = json!({"epoch":receipt["id"],"parent":parent});
    batch["proof"]["program_readiness_failure"] = receipt.clone();
    set(db, batch, "planning-checks", "Resolve the saved program capability finding before disposable staging")?;
    Ok(true)
}

const PREPARATION_CANCELLED: &str = "selected issue cancelled before production dispatch";

fn cancel_preparation(db: &Connection, batch: &mut Value) -> Result<(), HttpError> {
    let invocation = invocation_for(batch, "prepare")?;
    if let Some(receipt) = store::receipt(db, &invocation).map_err(internal)? {
        // The receipt may have settled between advances. Cancellation must not
        // consume it as successful preparation or assume a failed call had no effect.
        if receipt.tool != PREPARE {
            return Err(conflict("cancelled preparation invocation has a different tool"));
        }
        batch["proof"]["cancelled_preparation"] = json!({
            "held":true,"invocation":invocation,"state_at_cancellation":receipt.state
        });
    }
    set(db, batch, "rejected", PREPARATION_CANCELLED)
}

fn reconcile_cancelled_preparation(db: &Connection, batch: &mut Value) -> Result<(), HttpError> {
    // Preserve the original proof. An older explicitly linked, unconsumed
    // preparation can be adopted without changing its identity or receipt.
    if batch["proof"]["cancelled_preparation"].is_null() {
        let invocation = batch["proof"]["prepare"]["id"].as_str().ok_or_else(missing)?.to_owned();
        batch["proof"]["cancelled_preparation"] = json!({"held":true,"invocation":invocation});
    }
    let invocation = batch["proof"]["cancelled_preparation"]["invocation"]
        .as_str().ok_or_else(missing)?.to_owned();
    let Some(receipt) = store::receipt(db, &invocation).map_err(internal)? else {
        return set(db, batch, "rejected", PREPARATION_CANCELLED);
    };
    if receipt.tool != PREPARE {
        return Err(conflict("cancelled preparation invocation has a different tool"));
    }
    if !matches!(receipt.state.as_str(), "succeeded" | "failed" | "interrupted" | "cancelled" | "expired") {
        return set(db, batch, "rejected", PREPARATION_CANCELLED);
    }
    batch["proof"]["cancelled_preparation"]["operation"] = json!({
        "id":invocation, "state":receipt.state, "result":receipt.result, "detail":receipt.detail
    });
    // Use the already enrolled disposable observation contract. The receiver
    // recognizes the held cancellation and observes/resets that exact target,
    // never runs preparation again. Persist the settled original before dispatch.
    set(db, batch, "rejected", PREPARATION_CANCELLED)?;
    let args = json!({"batch":batch["id"],"source":batch["proof"]["source"]});
    let Some(observation) = call(db, batch, "cancelled-prepare-observation", BASELINES, args)? else {
        return Ok(());
    };
    let result = &observation["result"];
    let reconciled = observation["state"] == "succeeded" && result["batch"] == batch["id"]
        && result["original"] == invocation && result["target"].is_object()
        && match result["resolution"].as_str() {
            Some("installed" | "unchanged") => selected(&result["target"]["selected"]),
            Some("reset") => result["target"]["reset"]["released"] == true
                && result["target"]["reset"]["baseline"] == "empty",
            Some("not-allocated") => result["target"]["allocated"] == false,
            _ => false,
        };
    batch["proof"]["cancelled_preparation"]["observation"] = observation;
    if reconciled {
        batch["proof"]["cancelled_preparation"]["held"] = json!(false);
    }
    set(db, batch, "rejected", PREPARATION_CANCELLED)
}

// Rejected legacy records used the preparation cancellation detail even at
// publish/promote. Older in-flight calls were not copied into proof until
// settlement. Adopt the explicit link if present, otherwise derive the same
// deterministic admission identity. Never replace the original publish proof.
fn legacy_publication(batch: &Value) -> bool {
    batch["stage"] == "rejected" && batch["detail"] == PREPARATION_CANCELLED
        && batch["proof"]["cancelled_publication"].is_null()
        && batch["request"]["expected_main"].is_string()
        && (batch["proof"]["publish"]["id"].is_string()
            || batch["proof"]["accept_combined"]["report"].is_string())
}

fn publication_held(batch: &Value) -> bool {
    batch["stage"] == "cancelled-publication"
        || batch["proof"]["cancelled_publication"]["held"] == true
        || legacy_publication(batch)
}

// Project legacy rejected-but-held rows as nonterminal without rewriting the
// indexed stage (which could conflict with an active post-upgrade batch).
fn expose_publication_hold(batch: &mut Value) -> Result<(), HttpError> {
    if publication_held(batch) {
        if batch["proof"]["cancelled_publication"].is_null() {
            batch["proof"]["cancelled_publication"] = json!({
                "held":true,"invocation":original_publication(batch)?,
                "base":batch["request"]["expected_main"],"candidate":batch["proof"]["source"]
            });
        }
        batch["stage"] = json!("cancelled-publication");
    }
    Ok(())
}

fn original_publication(batch: &Value) -> Result<String, HttpError> {
    if let Some(id) = batch["proof"]["publish"]["id"].as_str() {
        Ok(id.to_owned())
    } else {
        invocation_for(batch, "publish")
    }
}

fn cancel_publication(db: &Connection, batch: &mut Value) -> Result<(), HttpError> {
    let invocation = original_publication(batch)?;
    let receipt = store::receipt(db, &invocation).map_err(internal)?;
    if receipt.is_none() && batch["proof"]["publish"]["id"].is_null()
        && !store::retired(db, &invocation).map_err(internal)?
    {
        batch["proof"]["cancelled_publication"] = json!({
            "held":false,"disposition":"not-admitted","base":batch["request"]["expected_main"],
            "candidate":batch["proof"]["source"]
        });
        return set(db, batch, "rejected", "selected issue cancelled before publication admission");
    }
    if receipt.as_ref().is_some_and(|r| r.tool != PUBLISH) {
        return Err(conflict("cancelled publication invocation has a different tool"));
    }
    batch["proof"]["cancelled_publication"] = json!({
        "held":true,"invocation":invocation,
        "base":batch["request"]["expected_main"],"candidate":batch["proof"]["source"],
        "state_at_cancellation":receipt.map(|r| r.state)
    });
    // Legacy rejected rows can coexist with a later active row. Do not change
    // their indexed stage until reconciliation; the queue prioritizes the hold.
    let stage = if batch["stage"] == "rejected" { "rejected" } else { "cancelled-publication" };
    set(db, batch, stage, PREPARATION_CANCELLED)
}

fn reconcile_cancelled_publication(db: &Connection, batch: &mut Value) -> Result<(), HttpError> {
    if batch["proof"]["cancelled_publication"].is_null() {
        return cancel_publication(db, batch);
    }
    let invocation = batch["proof"]["cancelled_publication"]["invocation"]
        .as_str().ok_or_else(missing)?.to_owned();
    let Some(receipt) = store::receipt(db, &invocation).map_err(internal)? else {
        return Ok(());
    };
    if receipt.tool != PUBLISH {
        return Err(conflict("cancelled publication invocation has a different tool"));
    }
    if !matches!(receipt.state.as_str(), "succeeded" | "failed" | "interrupted" | "cancelled" | "expired") {
        return Ok(());
    }
    let bound: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM calls
        WHERE id=?1 AND job=?2 AND tool=?3
          AND json_extract(input,'$.batch')=?4
          AND json_extract(input,'$.expected_main')=?5
          AND json_extract(input,'$.source')=?6)",
        params![invocation,PRODUCTION_JOB,PUBLISH,batch["id"].as_str(),
            batch["request"]["expected_main"].as_str(),batch["proof"]["source"].as_str()],
        |row| row.get(0)).map_err(internal)?;
    if !bound {
        return Err(conflict("original publisher is not bound to the cancelled batch source"));
    }
    batch["proof"]["cancelled_publication"]["operation"] = json!({
        "id":invocation,"state":receipt.state,"result":receipt.result,"detail":receipt.detail
    });
    let stage = if batch["stage"] == "rejected" { "rejected" } else { "cancelled-publication" };
    set(db, batch, stage, PREPARATION_CANCELLED)?;
    let args = json!({"batch":batch["id"],"phase":"cancelled-publication-observation",
        "expected_main":batch["request"]["expected_main"]});
    let Some(observation) = call(db, batch, "cancelled-publication-observation", GENERATION, args)? else {
        return Ok(());
    };
    let result = &observation["result"];
    let hold = &batch["proof"]["cancelled_publication"];
    let matches = observation["state"] == "succeeded" && result["batch"] == batch["id"]
        && result["original"] == invocation && result["base"] == hold["base"]
        && result["candidate"] == hold["candidate"]
        && hex(&hold["base"], &[40,64]) && hex(&hold["candidate"], &[40,64]);
    let disposition = if matches && result["main"] == hold["candidate"] {
        Some("published")
    } else if matches && result["main"] == hold["base"]
        && hold["operation"]["state"] == "failed" && result["no_effect"] == true {
        Some("unpublished")
    } else { None };
    batch["proof"]["cancelled_publication"]["observation"] = observation;
    if let Some(disposition) = disposition {
        batch["proof"]["cancelled_publication"]["held"] = json!(false);
        batch["proof"]["cancelled_publication"]["disposition"] = json!(disposition);
        return set(db, batch, "rejected", "selected issue cancelled; source publication reconciled");
    }
    set(db, batch, stage, PREPARATION_CANCELLED)
}

fn progress(db: &Connection, state: &std::path::Path, batch: &mut Value) -> Result<(), HttpError> {
    let id = batch["id"].as_str().ok_or_else(missing)?.to_owned();
    let stage = batch["stage"].as_str().ok_or_else(missing)?.to_owned();
    if publication_held(batch) {
        return reconcile_cancelled_publication(db, batch);
    }
    if stage == "rejected" {
        return reconcile_cancelled_preparation(db, batch);
    }
    if stage == "queued" {
        if batch["proof"]["awaiting_utility"].is_null() && member_cancelled(db, &stage, batch)? {
            return set(db, batch, "rejected", "selected issue cancelled before publication admission");
        }
        if crate::owner_test_scope::apply_remembered(db,batch)? { return Ok(()); }
        if let Some(tool) = batch["proof"]["awaiting_utility"].as_str().map(str::to_owned) {
            if member_cancelled(db, &stage, batch)? {
                return set(db, batch, "rejected", "selected issue cancelled while waiting for a utility");
            }
            let Some(approved) = available_utility(db, batch, &tool)? else {
                let dependency = &batch["proof"]["utility_requests"][&tool];
                if let Some(child) = dependency["case"].as_str() {
                    // Observation is a replaceable current row, never a fresh
                    // permanent full-history invocation for an unchanged wait.
                    let current: Option<(String,String)> = db.query_row(
                        "SELECT revision,summary FROM compact_flow_status WHERE issue=?", [child],
                        |row| Ok((row.get(0)?,row.get(1)?))).optional().map_err(internal)?;
                    if let Some((revision, summary)) = current {
                        let result: Value = serde_json::from_str(&summary).map_err(internal)?;
                        if matches!(result["state"].as_str(), Some("blocked" | "rejected" | "failed" | "cancelled" | "accepted")) {
                            batch["proof"]["utility_failure"] = json!({"status":{
                                "kind":"compact-flow-status","issue":child,"revision":revision},"result":result});
                            return set(db, batch, "rejected", "linked utility child stopped. Inspect its retained status and resume through a reviewed batch attempt");
                        }
                    }
                    return set(db, batch, "queued", "Waiting for the exact reviewed utility activation and child status");
                }
                return Ok(());
            };
            let dependency = &mut batch["proof"]["utility_requests"][&tool];
            dependency["implementation"] = approved["implementation"].clone();
            let report = dependency["report"].clone();
            let occurrence = dependency["occurrence"].clone();
            batch["proof"].as_object_mut().expect("stored batch proof").remove("awaiting_utility");
            if occurrence.is_null() {
                return set(db, batch, "planning-checks", "");
            }
            let parent = if batch["proof"]["utility_acceptance_return"] == report {
                let compose = batch["proof"]["compose"]["id"].as_str().ok_or_else(missing)?;
                json!(decision_id(batch, "plan_checks", compose))
            } else {
                occurrence
            };
            batch["proof"]["check_plan_replan"] = json!({"epoch":report,"parent":parent});
            batch["proof"]["utility_replan"] = report;
            batch["proof"]["utility_parent"] = parent;
            return set(db, batch, "planning-checks", "");
        }
        return set(db, batch, "generation", "");
    }
    if matches!(stage.as_str(), "generation" | "planning-source" | "compose" | "planning-repair" | "planning-checks" | "migration-baselines" | "planning-migration" | "planning-migration-support" | "migration-source" | "disposable-readiness" | "planning-review" | "prepare" | "disposable-runtime" | "verify" | "planning-disposable-repair" | "combined-accepting" | "acceptance-testing" | "publication-readiness" | "publish" | "promote")
        && member_cancelled(db, &stage, batch)?
    {
        if stage == "prepare" && batch["request"]["batch_job"].is_string() {
            return cancel_preparation(db, batch);
        }
        if matches!(stage.as_str(), "publish" | "promote") && batch["request"]["batch_job"].is_string() {
            return cancel_publication(db, batch);
        }
        return set(db, batch, "rejected", PREPARATION_CANCELLED);
    }
    if let Some((key,role,prior))=decision_role(batch) {
        let reference=batch["proof"][prior]["id"].as_str().ok_or_else(missing)?.to_owned();
        let occurrence=decision_id(batch,key,&reference);
        let checked: Option<(String, Option<String>, Option<String>)> = db.query_row(
            "SELECT assignment.state,o.report,r.result FROM occurrences o
             JOIN calls assignment ON assignment.id=o.id
             LEFT JOIN calls r ON r.id=o.report AND r.state='succeeded'
             WHERE o.id=? AND o.issue=? AND json_extract(o.request,'$.role')=?",
            params![occurrence,reference,role],
            |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?)),
        ).optional().map_err(internal)?;
        match checked {
            Some((state,Some(report),Some(raw))) if state=="succeeded" => {
                let outcome=decode(&raw)?;
                if key == "migration_mediation" && batch["proof"]["planning_hold"].is_object() {
                    return apply_planning_mediation(db,batch,&stage,&reference,&occurrence,&report,&outcome);
                }
                if key == "migration_mediation" {
                    let owner_decision: Option<String> = db.query_row(
                        "SELECT answer FROM continuations WHERE parent=?", [&occurrence], |row| row.get(0)
                    ).optional().map_err(internal)?;
                    if outcome["outcome"] != "passed" && owner_decision.is_none() {
                        if matches!(outcome["outcome"].as_str(), Some("clarification"|"blocked")) {
                            return set(db,batch,"planning-migration-support","Migration requires an owner decision");
                        }
                        return set(db,batch,"rejected","migration could not be reconciled within the approved batch");
                    }
                    for id in std::iter::once(reference.clone()).chain(required_inspections(batch,key)) {
                        if !inspected(db,&occurrence,&outcome,&id)? {
                            return set(db,batch,"rejected","migration mediation did not inspect the retained evidence");
                        }
                    }
                    batch["proof"]["migration_mediation"] = json!({
                        "occurrence":occurrence,"report":report,"owner_decision":owner_decision
                    });
                    let next = if batch["proof"]["migration_hold"]["step"] == "compose" { "compose" }
                        else if batch["proof"]["migration_hold"]["step"] == "repair" { "planning-repair" }
                        else if batch["proof"]["migration_hold"]["readiness"].is_object() { "migration-baselines" }
                        else { "planning-migration" };
                    return set(db,batch,next,"Mediator recorded the migration correction");
                }
                if role == "batch-migrator.flow.v2" && matches!(outcome["outcome"].as_str(),Some("mediate"|"blocked"))
                    && batch["proof"]["migration_hold"].is_null()
                    && (key == "repair" || batch["proof"]["migration-baselines"]["result"]["migration_review"].is_object())
                {
                    batch["proof"]["migration_hold"] = json!({"occurrence":occurrence,"report":report,"step":key,"prior":reference});
                    return set(db,batch,"planning-migration-support","Migrator requires a decision about the retained path");
                }
                let mut passed=outcome["outcome"]=="passed" && inspected(db,&occurrence,&outcome,&reference)?;
                if let Some(retry) = active_planning_retry(batch,key,&reference) {
                    if let Some(correction_report) = retry["mediation"]["report"].as_str() {
                        passed &= inspected(db,&occurrence,&outcome,correction_report)?;
                    }
                }
                if key == "accept_combined" && role == "batch-test-acceptor.flow.v2" {
                    if outcome["outcome"] == "blocked" && inspected(db,&occurrence,&outcome,&reference)? {
                        if let Some((member, recipe)) = requested_program(db,batch,&occurrence,&outcome)? {
                            batch["proof"]["program_request"] = json!({"member":member,"recipe":recipe,
                                "report":report,"parent":occurrence});
                            return set(db,batch,"acceptance-testing","Batch Test Acceptor requested a disposable program");
                        }
                    }
                    passed &= program_evidence(db,batch,&occurrence,&outcome)?;
                }
                let mut decision = json!({"report":report,"outcome":outcome});
                if matches!(key, "plan_checks" | "accept_combined") && outcome["outcome"] == "blocked"
                    && inspected(db, &occurrence, &outcome, &reference)?
                {
                    if let Some(utility) = requested_utility(batch, &outcome) {
                        let recipe = reported_artifact(db, &occurrence, &outcome, 8192)?;
                        if key == "accept_combined" {
                            retain_acceptance_return(batch, &report);
                        }
                        return request_utility(db, batch, Some(&occurrence), &report, utility, recipe);
                    }
                }
                if passed && versioned(batch) {
                    for required in required_inspections(batch, key) {
                        passed &= inspected(db, &occurrence, &outcome, &required)?;
                    }
                    if matches!(key,"plan_checks" | "repair") {
                        let limit = if key == "repair" { crate::git::BATCH_REPAIR_ARTIFACT_BYTES as i64 } else { 8192 };
                        let artifact = reported_artifact(db, &occurrence, &outcome, limit)?;
                        passed &= artifact.is_some();
                        if let Some(artifact) = artifact {
                            if key == "plan_checks" {
                                decision["recipe"] = artifact;
                            } else {
                                let checkpoint = batch["proof"]["repair_conflict"]["result"]["checkpoint"].clone();
                                let repairs = &mut batch["proof"]["repairs"];
                                if repairs.is_null() {
                                    *repairs = json!([]);
                                }
                                repairs.as_array_mut().expect("initialized repairs").push(json!({
                                    "checkpoint":checkpoint,
                                    "conflict":reference,"artifact":artifact,"report":report
                                }));
                            }
                        }
                    }
                }
                if passed && key == "migrator" && batch["request"]["workflow_version"] == 4 {
                    let plan = outcome["detail"].as_str().and_then(|detail| decode(detail).ok());
                    if plan.as_ref().is_some_and(|plan| plan["migration_package"].is_object()) {
                        // Returning for a new acceptance utility keeps the frozen source.
                        passed &= batch["proof"]["utility_acceptance_return"].is_null();
                        let artifact = reported_artifact(db,&occurrence,&outcome,64*1024)?;
                        passed &= artifact.is_some();
                        decision["artifact"] = artifact.unwrap_or(Value::Null);
                    }
                }
                batch["proof"][key] = decision;
                if stage == "planning-disposable-repair" {
                    let failed_stage = batch["proof"]["disposable_failure"]["stage"].as_str().ok_or_else(missing)?.to_owned();
                    let retry = outcome["detail"].as_str().and_then(|detail| decode(detail).ok());
                    if passed && batch["proof"]["disposable_retries"][&failed_stage].is_null()
                        && retry.as_ref().is_some_and(|retry|
                            retry.as_object().is_some_and(|fields| fields.len()==3)
                            && retry["action"] == "retry" && retry["operation"] == reference
                            && retry["reason"].as_str().is_some_and(|reason| !reason.trim().is_empty()))
                    {
                        batch["proof"]["disposable_retries"][&failed_stage] = json!(report);
                        return set(db,batch,&failed_stage,"Test Deployer approved reconciliation of the same disposable plan");
                    }
                    if inspected(db,&occurrence,&outcome,&reference)? {
                        if let Some(finding)=retry.as_ref() {
                            if finding["suite"].as_str().is_some_and(|suite|
                                inspected(db,&occurrence,&outcome,suite).unwrap_or(false))
                                && disposable_repair_case(db,batch,&report,finding)? {
                                return set(db,batch,"rejected","Failed combined suite routed to the linked independently reviewed repair case; a new batch approval is required");
                            }
                        }
                    }
                    return set(db,batch,"rejected","disposable repair requires the saved specialist finding");
                }
                if stage=="planning-recovery" {
                    let plan = outcome["detail"].as_str().and_then(|detail| decode(detail).ok());
                    if versioned(batch) && passed && batch["proof"]["routine_recovery"].is_null()
                        && plan.as_ref().is_some_and(|plan| {
                            plan.as_object().is_some_and(|fields| fields.len() == 5)
                            && plan["action"] == "retry-recovery" && plan["operation"] == reference
                            && plan["previous_generation"] == batch["proof"]["previous"]["generation"]
                            && plan["preserve_writes"] == true
                            && plan["reason"].as_str().is_some_and(|reason| !reason.trim().is_empty())
                        })
                    {
                        batch["proof"]["routine_recovery"] = json!({"request":report,
                            "operation":reference,"plan":plan});
                        batch["proof"]["recovery_request"] = json!(report);
                        batch["proof"]["recovery_error"] = json!(false);
                        return set(db,batch,"recover","Installer authorized reconciliation of the original recovery");
                    }
                    batch["proof"]["recovery_error"]=json!(true);
                    return set(db,batch,"recover","Installer recorded a recovery hold for owner review");
                }

                if key == "repair" && !passed && batch["proof"]["migration_hold"].is_null() {
                    batch["proof"]["migration_hold"] = json!({"composition":true,"occurrence":occurrence,"report":report,"step":"repair","prior":reference});
                    return set(db,batch,"planning-migration-support","Composition repair is unresolved or a required read/artifact is missing; Mediator must inspect the exact report and checkpoint");
                }
                if passed {
                    let next=match stage.as_str() {
                        "planning-source" | "planning-repair" => "compose",
                        "planning-checks" if batch["proof"]["program_readiness_failure"]["id"].is_string()
                            && batch["proof"]["program_readiness_failure"]["id"] == batch["proof"]["check_plan_replan"]["epoch"]
                            => "disposable-readiness",
                        "planning-checks" => "migration-baselines",
                        "planning-migration" if batch["proof"]["migrator"]["artifact"].is_object() => "migration-source",
                        "planning-migration" if versioned(batch) => "disposable-readiness",
                        "planning-migration" | "planning-review" => "prepare",
                        "combined-accepting" if versioned(batch) => "publication-readiness",
                        _ => "publish",
                    };
                    return set(db,batch,next,"");
                }
                if planning_prior(&stage).is_none() || !planning_blocked(&outcome) {
                    return set(db,batch,"rejected","batch role did not approve this revision; inspect the saved decision");
                }
                return planning_hold(db,batch,&stage,key,&reference,&occurrence,&report,&outcome);
            }
            Some((state,_,_)) if !matches!(state.as_str(),"queued"|"running"|"allowance-paused") => {
                if key == "migration_mediation" && batch["proof"]["planning_hold"].is_object() {
                    return set(db,batch,&stage,"Planning Mediator did not settle; retained planning hold requires reconciliation");
                }
                if key == "repair" && batch["proof"]["migration_hold"].is_null() {
                    batch["proof"]["migration_hold"] = json!({"composition":true,"occurrence":occurrence,"step":"repair","prior":reference,
                        "diagnostic":format!("repair assignment settled as {state} without a resolution report")});
                    return set(db,batch,"planning-migration-support","Composition worker did not retain a resolution; Mediator must reconcile replacement against the exact checkpoint");
                }
                if stage=="planning-recovery" {
                    batch["proof"]["recovery_error"]=json!(true);
                    return set(db,batch,"recover","Installer did not settle; recovery requires owner review");
                }
                return set(db,batch,"rejected","batch assignment did not settle with a report");
            }
            _ => return Ok(()),
        }
    }
    if stage == "accepting" {
        member_work(db, batch)?;
        let complete = member_receipts(db, batch)?;
        if member_cancelled(db, &stage, batch)? {
            return set(db, batch, "recover", "selected issue cancelled during production acceptance");
        }
        if complete {
            let reports=batch["proof"]["acceptances"].as_object().ok_or_else(missing)?;
            if reports.values().all(|r| r["report"]["outcome"]=="passed") {
                let next=if batch["request"]["batch_job"].is_string() { "cleanup" } else { "accepted" };
                return set(db,batch,next,"");
            }
            if batch["request"]["batch_job"].is_string() && reports.values().all(|r| {
                matches!(r["report"]["outcome"].as_str(),Some("passed"|"blocked"|"clarification"|"mediate"))
            }) {
                return set(db,batch,"accepting","production acceptance is held for a member decision");
            }
            return set(db,batch,"recover","member acceptance did not pass");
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
    let tracked = batch["request"]["batch_job"].is_string();
    let (tool, mut args) = match stage.as_str() {
        "generation" | "observe" | "publication-readiness" =>
            (GENERATION, json!({"batch":id,"phase":stage})) ,
        "compose" => (if versioned(batch) { COMPOSE_V2 } else { COMPOSE }, json!({"batch":id,"main":batch["request"]["expected_main"],
            "previous":previous,"membership_sha256":manifest,"members":batch["members"]})),
        "migration-baselines" => (BASELINES, json!({"batch":id,"source":source})),
        "migration-source" => (MIGRATION_SOURCE, json!({"batch":id,"source":source})),
        "disposable-readiness" | "prepare" => (
            if stage == "prepare" { PREPARE } else { READINESS },
            json!({"batch":id,"source":source,"membership_sha256":manifest,"members":batch["members"]})),
        "disposable-runtime" => (RUNTIME,json!({"batch":id,"side":"disposable","selection":prepared["result"]["selected"],
            "component":prepared["result"]["component"]})),
        "production-runtime" => (RUNTIME,json!({"batch":id,"side":"production","selection":promotion["result"]["selected"],
            "component":prepared["result"]["component"]})),
        "verify" => (VERIFY, json!({"batch":id,"source":source,"deployment":prepared["id"],
            "artifact_sha256":prepared["result"]["artifact_sha256"],"membership_sha256":manifest,"members":batch["members"]})),
        "acceptance-testing" => (TEST_PROGRAM, json!({"batch":id,"member":batch["proof"]["program_request"]["member"],
            "verification":verified["id"],"recipe":batch["proof"]["program_request"]["recipe"]})),
        "publish" => (PUBLISH, json!({"batch":id,"source":source,
            "expected_main":batch["request"]["expected_main"],"artifact_sha256":artifact,
            "disposable_verification":verified["id"],"release":verified["result"]["release"],
            "combined_acceptance":batch["proof"]["accept_combined"]["report"]})),
        "promote" => (PROMOTE, json!({"batch":id,"source":source,"expected_generation":expected,
            "previous":previous,"artifact_sha256":artifact,"disposable_verification":verified["id"]})),
        "cleanup" => (CLEAN, json!({"batch":id,"artifact_sha256":artifact,"source":source})),
        "recover" => (RECOVER, json!({"batch":id,"previous":previous,"promotion":promotion["id"],
            "artifact_sha256":artifact})),
        _ => return Err(internal("unknown production batch stage")),
    };
    if tracked {
        if stage == "compose" && versioned(batch) {
            args["repairs"] = batch["proof"]["repairs"].as_array().cloned().map(Value::Array).unwrap_or(json!([]));
        }
        if matches!(stage.as_str(), "generation" | "publication-readiness") {
            args["expected_main"]=batch["request"]["expected_main"].clone();
        }
        if stage=="promote" {
            args["git_publication"]=batch["proof"]["publish"]["id"].clone();
        }
    }
    if stage == "publish" && store::receipt(db, &invocation_for(batch, &stage)?).map_err(internal)?.is_none() {
        let pending = source_obligations(&source_history_in(db)?)?;
        match reconcile_source_before_publish(db,batch,&pending) {
            Ok(reconciliation) if reconciliation.is_object() => {
                batch["proof"]["source_reconciliation"] = reconciliation;
                // Persist authorization atomically with admission of the publisher.
                set(db,batch,"publish","")?;
            }
            Ok(_) => {}
            Err((StatusCode::CONFLICT, detail)) => return set(db,batch,"rejected",&detail),
            Err(error) => return Err(error),
        }
    }
    let Some(receipt) = call(db, batch, &stage, tool, args)? else {
        return Ok(());
    };
    let result = &receipt["result"];
    let success = receipt["state"] == "succeeded" && result["batch"] == id;
    if stage=="cleanup" {
        let request=batch["proof"]["cleanup_request"].as_str().unwrap_or("initial").to_owned();
        batch["proof"]["cleanups"][request]=receipt.clone();
        batch["proof"]["cleanup"]=receipt;
        let detail=if success { "" } else { "production accepted; retained build cleanup needs a retry" };
        return set(db,batch,"accepted",detail);
    }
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
            retain_source_disposition(db, batch, &receipt)?;
            let detail = if batch["proof"]["source_disposition"].is_object() {
                "installed recovery confirmed; published source disposition retained"
            } else { "production recovery confirmed by receiver" };
            return set(db, batch, "recovered", detail);
        }
        if tracked {
            batch["proof"]["recovery_failure"]=receipt;
            return set(db,batch,"planning-recovery","production effects require Installer reconciliation");
        }
        batch["proof"]["recovery_error"] = json!(true);
        return set(db, batch, "recover", "recovery remains unresolved; explicit recovery retry required");
    }
    if stage == "disposable-readiness" && recover_program_readiness(db, batch, &receipt)? {
        return Ok(());
    }
    batch["proof"][stage.as_str()] = receipt.clone();
    match stage.as_str() {
        "generation" if success && selected(&result["selected"]) => {
            let selection = &result["selected"];
            if selection["generation"] != expected
                || batch["request"]["expected_release"].is_string()
                   && selection["release"] != batch["request"]["expected_release"]
            {
                return set(db, batch, "rejected", "production baseline changed; approve the current release");
            }
            batch["proof"]["previous"] = selection.clone();
            let pending = source_obligations(&source_history_in(db)?)?;
            if !pending.is_empty() {
                batch["proof"]["source_reconciliation_required"] = json!(pending);
                if batch["request"]["workflow_version"] != 4 {
                    return set(db,batch,"rejected","recovered published source requires the current reviewed batch workflow");
                }
            }
            let members = batch["members"].as_array().ok_or_else(missing)?.iter().map(|m| {
                Ok((m["publication"]["base"].as_str().ok_or_else(missing)?.to_owned(),
                    m["publication"]["commit"].as_str().ok_or_else(missing)?.to_owned()))
            }).collect::<Result<Vec<_>, HttpError>>()?;
            let repo: String = db.query_row("SELECT path FROM workspace", [], |row| row.get(0)).map_err(internal)?;
            let repo = std::path::Path::new(&repo);
            if tracked {
                if result["main"] != batch["request"]["expected_main"] {
                    return set(db,batch,"rejected","canonical main changed; recompose on the observed head");
                }
                return set(db,batch,"planning-source","");
            }
            let base=selection["commit"].as_str().ok_or_else(missing)?;
            match crate::git::compose(
                repo,
                &state.join("checkouts").join(format!("batch-{id}.index")),
                base, &members,
            ) {
                Ok(commit) => {
                    batch["proof"]["source"] = json!(commit);
                    set(db, batch, "prepare", "")
                }
                Err(error) => set(db, batch, "rejected", &format!("could not combine reviewed inputs: {error}")),
            }
        }
        "compose" if success && result["main"]==batch["request"]["expected_main"]
            && result["membership_sha256"]==manifest && hex(&result["commit"],&[40,64])
            && (result["kind"].is_null() || result["kind"] == "complete") && result["checkpoint"].is_null() => {
            retain_composition_recovery(batch);
            batch["proof"]["source"]=result["commit"].clone();
            let next = if versioned(batch) { "planning-checks" } else { "planning-migration" };
            set(db,batch,next,"")
        }
        "migration-baselines" if success && result["commit"] == source
            && result["production"] == previous && selected(&result["disposable"]) =>
            set(db,batch,"planning-migration",""),
        "migration-source" if success && result["base"] == source && hex(&result["commit"], &[40,64])
            && result["artifact"] == batch["proof"]["migrator"]["artifact"] =>
        {
            batch["proof"]["source"] = result["commit"].clone();
            set(db,batch,"disposable-readiness","")
        }
        "disposable-readiness" if success && result["commit"] == source
            && result["membership_sha256"] == manifest
            && result["combined_recipe"] == batch["proof"]["plan_checks"]["recipe"] =>
            set(db,batch,"planning-review",""),
        "publication-readiness" if success && result["selected"] == previous
            && result["main"] == batch["request"]["expected_main"]
            && result["disposable_verification"] == verified["id"]
            && result["artifact_sha256"] == *artifact
            && checks_cover_members(batch, &result["member_checks"], |check| check["passed"] == true) =>
            set(db,batch,"publish",""),
        "compose" if versioned(batch) && success && result["main"] == batch["request"]["expected_main"]
            && result["membership_sha256"] == manifest && hex(&result["checkpoint"], &[40,64])
            && hex(&result["delta"], &[40,64]) && result["commit"].is_null() && (result["kind"].is_null() || result["kind"] == "conflict")
            && result["paths"].as_array().is_some_and(|paths| !paths.is_empty() && paths.len() <= 8)
            && batch["proof"]["repairs"].as_array().map_or(0, Vec::len) < 4 =>
        {
            if result["checkpoint"] != batch["proof"]["repair_conflict"]["result"]["checkpoint"] {
                retain_composition_recovery(batch);
            }
            batch["proof"]["repair_conflict"] = receipt;
            set(db,batch,"planning-repair","")
        }
        "compose" if versioned(batch) && batch["proof"]["migration_hold"].is_null() => {
            batch["proof"]["repair_conflict"] = receipt.clone();
            batch["proof"]["migration_hold"] = json!({"composition":true,"step":"compose","prior":receipt["id"],
                "diagnostic":receipt["detail"],"required_decision":"Inspect retained member sources and the exact failed composition receipt; resolve resource/read policy within the frozen member set or ask the owner"});
            set(db,batch,"planning-migration-support","Composition cannot progress; retained failure and resource diagnostics require Mediator recovery")
        }
        "compose" => set(db,batch,"rejected","combined source remains unresolved after Mediator recovery; inspect retained composition evidence"),
        "prepare" if success && result["commit"] == source && result["membership_sha256"] == manifest
            && hex(&result["artifact_sha256"], &[64])
            && (!batch["proof"]["disposable-readiness"]["result"]["migration_package"].is_object()
                || (result["migration"]["package"] == batch["proof"]["disposable-readiness"]["result"]["migration_package"]
                    && result["migration"]["rehearsals"]["disposable"].is_string()
                    && result["migration"]["rehearsals"]["production"].is_string())) =>
        {
            let next = if result["component"].is_object() && batch["request"]["workflow_version"] == 4 {
                "disposable-runtime"
            } else { "verify" };
            set(db, batch, next, "")
        }
        "disposable-runtime" if success && result["component"] == prepared["result"]["component"]
            && result["selection"] == prepared["result"]["selected"] => set(db,batch,"verify",""),
        "production-runtime" if success && result["component"] == prepared["result"]["component"]
            && result["selection"] == promotion["result"]["selected"] => set(db,batch,"observe",""),
        "acceptance-testing" => {
            let request = batch["proof"]["program_request"].clone();
            let member = request["member"].as_str().ok_or_else(missing)?;
            let binding = batch["members"].as_array().ok_or_else(missing)?
                .iter().find(|candidate| candidate["issue"] == member).ok_or_else(missing)?;
            let valid = success && result["member"] == member && result["verification"] == verified["id"]
                && result["passed"] == true && has_batch_acceptance_evidence(binding,result,
                    &prepared["result"]["selected"],&request["recipe"]);
            let failure = program_failure(db, batch, &receipt)?;
            if batch["proof"]["program_retries"][member].is_null()
                && failure.as_deref() == Some("disposable-read")
            {
                batch["proof"]["program_retries"][member] = json!({
                    "id":receipt["id"],"recipe":request["recipe"],"verification":verified["id"]
                });
                return set(db,batch,"acceptance-testing","Retrying the same disposable program after a temporary read failure");
            }
            batch["proof"]["program_results"][member] = json!({
                "id":receipt["id"],"recipe":request["recipe"],"verification":verified["id"],
                "state":if valid {"succeeded"} else {"failed"}});
            if failure.as_deref() == Some("uncertain-write") {
                return set(db,batch,"rejected","Disposable write needs reconciliation before any program can retry");
            }
            set(db,batch,"combined-accepting",if valid {""} else {"Disposable program did not pass; inspect its receipt"})
        }
        "verify" if success && result["commit"] == source && result["verified"] == true
            && result["membership_sha256"] == manifest
            && result["artifact_sha256"] == prepared["result"]["artifact_sha256"]
            && result["deployment"] == prepared["id"]
            && batch_disposable_target(&prepared["result"]["selected"], &result["install_proof"],
                                       &batch["proof"]["compose"]["id"], &manifest)
            && result["install_proof"]["migration"] == prepared["result"]["migration"] =>
        {
            if tracked {
                let release=&result["release"];
                let job=batch["request"]["batch_job"].as_str().ok_or_else(missing)?;
                let revision=batch["request"]["revision"].to_string();
                let id=release["release_id"].as_str().ok_or_else(|| conflict("verified batch release is missing"))?;
                let publication=crate::release::lookup(db,id).map_err(internal)?.ok_or_else(missing)?;
                if publication["manifest"]["source"]["commit"]!=source
                    || publication["manifest"]["artifact_sha256"]!=result["artifact_sha256"]
                    || result["install_proof"]["artifact_sha256"]!=result["artifact_sha256"]
                    || publication["manifest"]["components"]["flow"].is_object() && (
                        result["flow_runtime"]["passed"] != true
                        || result["flow_runtime"]["component"] != publication["manifest"]["components"]["flow"]["sha256"]
                        || result["flow_runtime"]["source"] != source)
                    || !verified_member_checks(db,batch,result)
                {
                    return set(db,batch,"rejected","combined release and member checks must match the accepted artifact");
                }
                crate::batch_jobs::pin_manifest(db,job,&revision,release)?;
                set(db,batch,"combined-accepting","")
            } else {
                set(db, batch, "promote", "")
            }
        }
        "disposable-readiness" | "prepare" if batch["proof"]["migration_hold"].is_null()
            && batch["proof"]["migration-baselines"]["result"]["migration_review"].is_object()
            && receipt["detail"].as_str().is_some_and(|detail| detail.starts_with("Migration planning: ")) =>
        {
            let baseline = &batch["proof"]["migration-baselines"]["id"];
            let migration = decision_id(batch,"migrator",baseline.as_str().ok_or_else(missing)?);
            let report = batch["proof"]["migrator"]["report"].clone();
            batch["proof"]["migration_hold"] = json!({"occurrence":migration,"report":report,
                "step":"migrator","readiness":receipt});
            set(db,batch,"planning-migration-support","Reconcile the migration paths before disposable preparation")
        }
        "prepare" | "verify" if matches!(batch["request"]["workflow_version"].as_u64(),Some(3 | 4)) => {
            let detail = receipt["detail"].as_str().unwrap_or("disposable operation did not match the reviewed batch");
            batch["proof"]["disposable_failures"][receipt["id"].as_str().ok_or_else(missing)?] = receipt.clone();
            batch["proof"]["disposable_failure"] = json!({"stage":stage,"id":receipt["id"],"detail":detail});
            set(db,batch,"planning-disposable-repair",detail)
        }
        "publish" if success && result["old"]==batch["request"]["expected_main"]
            && result["new"]==source && result["artifact_sha256"]==*artifact
            && result["release"]==verified["result"]["release"]
            && result["disposable_verification"]==verified["id"]
            && result["combined_acceptance"]==batch["proof"]["accept_combined"]["report"] =>
                set(db,batch,"promote",""),
        "publish" => set(db,batch,"rejected","guarded Git publication failed; recompose and test a fresh batch"),

        "promote" if success && selected(&result["selected"])
            && result["selected"]["generation"].as_u64() == expected.as_u64().map(|n| n + 1)
            && result["selected"]["commit"] == source && &result["selected"]["artifact_sha256"] == artifact
            && result["selected"]["deployment"] == receipt["id"] =>
        {
            let next = if prepared["result"]["component"].is_object() && batch["request"]["workflow_version"] == 4 {
                "production-runtime"
            } else { "observe" };
            set(db, batch, next, "")
        }
        "observe" if success && result["selected"] == promotion["result"]["selected"]
            && (!versioned(batch) || checks_cover_members(batch,&result["member_checks"], |check| {
                check["passed"] == true && check["observations"].as_array().is_some_and(|items| !items.is_empty())
                || check["passed"] == false && matches!(check["status"].as_str(),Some("failed"|"blocked"))
            })) => {
            batch["proof"]["production"] = json!({"batch":id,"observation":receipt["id"],
                "generation":result["selected"]["generation"],"commit":source,"artifact_sha256":artifact,
                "deployment":promotion["id"]});
            if tracked {
                batch["proof"]["production"]["release"]=result["selected"]["release"].clone();
                batch["proof"]["production"]["dataset_id"]=result["selected"]["dataset_id"].clone();
                batch["proof"]["production"]["migration"]=result["migration"].clone();
                if versioned(batch) {
                    batch["proof"]["production"]["member_checks"] = result["member_checks"].clone();
                }
            }
            set(db, batch, "accepting", "")
        }
        "promote" | "production-runtime" | "observe" => set(db, batch, "recover", "production effects require reconciliation"),
        "migration-baselines" | "disposable-readiness" | "publication-readiness" => set(db,batch,"rejected",
            receipt["detail"].as_str().unwrap_or("required target readiness evidence did not match")),
        _ => set(db, batch, "rejected", "required generation or disposable verification evidence did not match"),
    }
}

fn next(db: &Connection) -> Result<Option<String>, HttpError> {
    // Rejected batches normally leave the queue. A preparation cancellation
    // with an unreconciled target takes priority over all new batches.
    let held: Option<String> = db.query_row(
        "SELECT id FROM production_batches WHERE stage='rejected'
         AND json_type(request,'$.batch_job')='text' AND (
            json_extract(proof,'$.cancelled_publication.held')=1
            OR (json_type(proof,'$.cancelled_publication') IS NULL AND detail='selected issue cancelled before production dispatch'
                AND json_type(request,'$.expected_main')='text'
                AND (json_type(proof,'$.publish.id')='text'
                    OR json_type(proof,'$.accept_combined.report')='text'))
            OR json_extract(proof,'$.cancelled_preparation.held')=1
            OR (json_type(proof,'$.cancelled_preparation') IS NULL
                AND detail='selected issue cancelled before production dispatch'
                AND json_type(proof,'$.prepare.id')='text'
                AND json_type(proof,'$.prepare.state') IS NULL))
         ORDER BY rowid LIMIT 1", [], |row| row.get(0)).optional().map_err(internal)?;
    if held.is_some() {
        return Ok(held);
    }
    let mut statement = db.prepare(&format!(
        "SELECT id,json_extract(proof,'$.awaiting_utility'),EXISTS(
            SELECT 1 FROM json_each(members) m JOIN calls c ON c.id=json_extract(m.value,'$.issue')
            JOIN cancelled_jobs j ON j.job=c.job)
            OR EXISTS(SELECT 1 FROM cancelled_jobs WHERE job=json_extract(request,'$.batch_job')) FROM production_batches
         WHERE stage NOT IN ({TERMINAL}) ORDER BY stage='queued',rowid")).map_err(internal)?;
    let rows = statement.query_map([], |row| Ok((row.get::<_, String>(0)?,
        row.get::<_, Option<String>>(1)?, row.get::<_, bool>(2)?))).map_err(internal)?;

    for row in rows {
        let (id, waiting, cancelled) = row.map_err(internal)?;
        let Some(waiting) = waiting else { return Ok(Some(id)); };
        if cancelled { return Ok(Some(id)); }
        let batch = get_in(db, &id)?.ok_or_else(missing)?;
        if available_utility(db, &batch, &waiting)?.is_some()
            || batch["proof"]["utility_requests"][&waiting]["case"].is_string() {
            return Ok(Some(id));
        }
    }
    Ok(None)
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
    let mediation = if hub.settings.mediator_decision_logging {
        decision_role(&batch).filter(|(key, _, _)| *key == "migration_mediation")
            .and_then(|(key, _, prior)| batch["proof"][prior]["id"].as_str()
                .map(|reference| decision_id(&batch, key, reference)))
    } else { None };
    progress(&tx, &hub.state, &mut batch)?;
    let mut updated = get_in(&tx, &id)?.ok_or_else(missing)?;
    if let Some(assignment) = mediation {
        crate::mediator_log::batch_progress(&tx, &assignment, &updated);
    }
    if dispatch_member_utility(&tx, &mut updated)? {
        updated = get_in(&tx, &id)?.ok_or_else(missing)?;
    }
    if let Some((key,_,prior))=decision_role(&updated) {
        let reference=updated["proof"][prior]["id"].as_str().ok_or_else(missing)?.to_owned();
        updated["decision"]=json!({"step":key,"prior":updated["proof"][prior],
            "occurrence":decision_id(&updated,key,&reference)});
        if key == "migration_mediation" && updated["proof"]["planning_hold"].is_object() {
            updated["decision"]["parent"] = updated["proof"]["planning_hold"]["occurrence"].clone();
            updated["decision"]["planning"] = updated["proof"]["planning_hold"].clone();
        } else if key == "migration_mediation" && updated["proof"]["migration_hold"]["occurrence"].is_string() {
            updated["decision"]["parent"] = updated["proof"]["migration_hold"]["occurrence"].clone();
        }
        if matches!(key,"migrator"|"repair") && updated["proof"]["migration_mediation"].is_object()
            && updated["proof"]["migration_hold"]["readiness"].is_null()
            && updated["proof"]["migration_hold"]["step"] == key
            && updated["proof"]["migration_hold"]["prior"] == reference
        {
            updated["decision"]["parent"] = updated["proof"]["migration_mediation"]["occurrence"].clone();
        }
        if key == "plan_checks" && check_plan_parent(&updated).is_string() {
            updated["decision"]["parent"] = check_plan_parent(&updated).clone();
        }
        if let Some(retry) = active_planning_retry(&updated,key,&reference).cloned() {
            updated["decision"]["parent"] = retry["mediation"]["occurrence"].clone();
            updated["decision"]["planning"] = retry;
        }
        if key == "accept_combined" && updated["proof"]["verify"]["result"]["deferred_programs"].is_object() {
            updated["decision"]["programs"] = true.into();
            if updated["proof"]["program_request"]["parent"].is_string() {
                updated["decision"]["parent"] = updated["proof"]["program_request"]["parent"].clone();
            }
        }
        if versioned(&updated) {
            updated["decision"]["evidence"] = batch_evidence(&tx, &updated)?;
        }
    }
    if updated["stage"] == "accepting" {
        member_work(&tx, &mut updated)?;
    }
    if matches!(updated["stage"].as_str(), Some("accepted" | "recovered" | "rejected"))
        && updated["proof"]["cancelled_preparation"]["held"] != true
        && !publication_held(&updated)
    {
        if let Some(case) = updated["request"]["batch_job"].as_str() {
            crate::provision_wake::settled(&tx, case, Some(&id));
        }
    }
    expose_publication_hold(&mut updated)?;
    tx.commit().map_err(internal)?;
    Ok(Json(updated))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourceDeltaResolution {
    decision: String,
}

fn resolve_source_delta_in(
    db: &Connection, id: &str, delta: &str, request: &str, decision: &str,
) -> Result<Value, HttpError> {
    validate_id(id)?;
    validate_id(delta)?;
    validate_id(request)?;
    if decision.trim().is_empty() || decision.len() > 4096 {
        return Err(conflict("source delta resolution requires a bounded explicit decision"));
    }
    let resolution = json!({"request":request,"decision":decision});
    let changed = db.execute(include_str!("source_delta_resolution.sql"),
        params![id, delta, resolution.to_string()]).map_err(internal)?;
    let batch = get_in(db, id)?.ok_or_else(missing)?;
    let retained = &batch["proof"]["source_disposition"]["deltas"][delta];
    if changed == 1 || (batch["stage"] == "recovered" && retained["id"] == delta
        && retained["status"] == "resolved" && retained["resolution"] == resolution)
    {
        return Ok(batch);
    }
    Err(conflict("unknown or already resolved source delta; only an exact decision replay is allowed"))
}

/// Records an operator's disposition of one published delta; it neither changes
/// Git nor authorizes deployment. Later releases must independently verify code.
pub async fn resolve_source_delta(
    State(hub): State<Hub>,
    Extension(actor): Extension<Actor>,
    Path((id, delta, request)): Path<(String, String, String)>,
    Json(input): Json<SourceDeltaResolution>,
) -> Result<Json<Value>, HttpError> {
    operator(&actor)?;
    let mut db = hub.db.lock().unwrap();
    let tx = db.transaction().map_err(internal)?;
    writable(&tx)?;
    let batch = resolve_source_delta_in(&tx, &id, &delta, &request, &input.decision)?;
    tx.commit().map_err(internal)?;
    Ok(Json(batch))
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

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AcceptanceRetry {
    parent: String,
    decision: Option<String>,
}

pub async fn retry_acceptance(
    State(hub): State<Hub>,
    Extension(actor): Extension<Actor>,
    Path((id,issue,request)): Path<(String,String,String)>,
    Json(input): Json<AcceptanceRetry>,
) -> Result<Json<Value>,HttpError> {
    validate_id(&request)?;
    let mut connection=hub.db.lock().unwrap();
    let db=connection.transaction().map_err(internal)?;
    writable(&db)?;
    if !matches!(actor,Actor::Operator) {
        flow(&db,&actor)?;
    }
    let mut batch=get_in(&db,&id)?.ok_or_else(missing)?;
    let last=&batch["proof"]["acceptance_retries"][issue.as_str()];
    if last["request"]==request && last["parent"]==input.parent {
        return Ok(Json(batch));
    }
    if batch["stage"]!="accepting" || !batch["request"]["batch_job"].is_string() {
        return Err(conflict("batch does not have a held production acceptance"));
    }
    let held=&batch["proof"]["acceptances"][issue.as_str()];
    if !matches!(held["report"]["outcome"].as_str(),Some("blocked"|"clarification"|"mediate")) {
        return Err(conflict("member has no held acceptance"));
    }
    let previous=held["occurrence"].as_str().ok_or_else(missing)?.to_owned();
    let decision=if matches!(actor,Actor::Operator) {
        input.decision.filter(|s| !s.trim().is_empty() && s.len()<=4096)
            .ok_or_else(|| conflict("an owner retry requires a bounded decision"))?
    } else {
        if !last.is_null() || input.decision.is_some() {
            return Err(conflict("repeated acceptance blocker requires an owner decision"));
        }
        db.query_row("SELECT json_extract(r.result,'$.detail') FROM occurrences m
            JOIN calls r ON r.id=m.report AND r.state='succeeded'
            WHERE m.id=? AND m.issue=? AND m.parent=?
              AND json_extract(m.request,'$.role')='mediator.flow.v1'
              AND json_extract(r.result,'$.outcome')='passed'",
            params![input.parent,issue,previous],|r|r.get::<_,String>(0),
        ).optional().map_err(internal)?.ok_or_else(|| conflict("Mediator has not approved this retry"))?
    };
    let parent: Option<String>=db.query_row("SELECT o.id FROM occurrences o JOIN calls c ON c.id=o.id
        WHERE o.id=? AND o.issue=? AND c.state='succeeded'
          AND NOT EXISTS(SELECT 1 FROM occurrences later WHERE later.parent=o.id)",
        params![input.parent,issue],|r|r.get(0)).optional().map_err(internal)?;
    if parent.as_deref()!=Some(&input.parent) {
        return Err(conflict("production acceptance retry has a stale predecessor"));
    }
    let entry=held.clone();
    batch["proof"]["acceptance_history"][issue.as_str()][previous.as_str()]=entry;
    batch["proof"]["acceptance_retries"][issue.as_str()]=json!({
        "request":request,"parent":input.parent,"decision":decision,
        "occurrence":operation_id(&id,"acceptance-retry",&format!("{issue}:{request}"))
    });
    set(&db,&batch,"accepting","production acceptance retry admitted")?;
    if hub.settings.mediator_decision_logging {
        crate::mediator_log::member_retry(&db, &input.parent, &batch, &issue, &request);
    }
    let updated = get_in(&db,&id)?.map(Json).ok_or_else(missing)?;
    db.commit().map_err(internal)?;
    Ok(updated)
}

pub async fn retry_cleanup(
    State(hub): State<Hub>,
    Extension(actor): Extension<Actor>,
    Path((id,request)): Path<(String,String)>,
) -> Result<Json<Value>,HttpError> {
    operator(&actor)?;
    validate_id(&request)?;
    let db=hub.db.lock().unwrap();
    writable(&db)?;
    let mut batch=get_in(&db,&id)?.ok_or_else(missing)?;
    if batch["proof"]["cleanup_request"]==request || !batch["proof"]["cleanups"][request.as_str()].is_null() {
        return Ok(Json(batch));
    }
    if batch["stage"]!="accepted" || request=="initial" || batch["proof"]["cleanup"]["state"].as_str().is_none_or(|v|v=="succeeded") {
        return Err(conflict("no failed cleanup to retry"));
    }
    if next(&db)?.is_some() {
        return Err(conflict("another batch holds the target"));
    }
    batch["proof"]["cleanup_request"]=json!(request);
    set(&db,&batch,"cleanup","cleanup retry admitted")?;
    get_in(&db,&id)?.map(Json).ok_or_else(missing)
}

pub(crate) fn validate_planning_parent(db: &Connection, context: &Value, issue: &str,
    parent: Option<&str>) -> Result<(),HttpError>
{
    let id = context["batch"].as_str().ok_or_else(forbidden)?;
    let batch = get_in(db,id)?.ok_or_else(forbidden)?;
    let (step,_,_) = decision_role(&batch).ok_or_else(forbidden)?;
    let expected = if step == "migration_mediation" && batch["proof"]["planning_hold"].is_object() {
        batch["proof"]["planning_hold"]["occurrence"].as_str()
    } else {
        active_planning_retry(&batch,step,issue).and_then(|retry| retry["mediation"]["occurrence"].as_str())
    };
    if expected.is_some() && parent != expected { return Err(forbidden()); }
    Ok(())
}

pub(crate) fn decision_context(
    db: &Connection,
    occurrence: &str,
    issue: &str,
    role: &str,
    definition:&str,
    instructions: &str,
    overflow: Option<&Value>,
    minimal: Option<&Value>,
) -> Result<Option<String>,HttpError> {
    let inline: Value=decode(instructions)?;
    let context = minimal.unwrap_or(&inline);
    let id=context["batch"].as_str().ok_or_else(forbidden)?;
    let batch=get_in(db,id)?.ok_or_else(forbidden)?;
    let (key,expected,prior)=decision_role(&batch).ok_or_else(forbidden)?;
    if role!=expected || definition!=batch["request"]["definition"]
        || occurrence!=decision_id(&batch,key,issue) || batch["proof"][prior]["id"]!=issue
        || context["revision"]!=batch["request"]["revision"]
        || (minimal.is_some() && context["stage"] != key)
        || if versioned(&batch) { context["prior"] != json!({"id":issue}) }
           else { context["prior"]!=batch["proof"][prior] }
    {
        return Err(forbidden());
    }
    // The summary is also used by the selective view. Check it against the
    // frozen membership rather than allowing a caller-provided list to drift.
    if minimal.is_some() {
        let members = context["members"].as_array().ok_or_else(forbidden)?;
        let expected: Vec<Value> = batch["members"].as_array().ok_or_else(missing)?.iter()
            .map(|member| json!({"issue":member["issue"],"publication":member["publication_receipt"],
                "disposable_acceptance":member["disposable_acceptance"]})).collect();
        if members != &expected { return Err(forbidden()); }
    }
    // Only the active held report and its own settled references are handed
    // to this Mediator/retry. Never resolve additional IDs from correction text.
    let planning = if key == "migration_mediation" && batch["proof"]["planning_hold"].is_object() {
        Some((&batch["proof"]["planning_hold"], None))
    } else {
        active_planning_retry(&batch,key,issue).map(|retry| (&retry["hold"],Some(&retry["mediation"])))
    };
    if let Some((hold,mediation)) = planning {
        let mut references = owned_planning_evidence(db,hold)?.unwrap_or_default();
        if let Some(report) = hold["report"].as_str() { references.push(report.to_owned()); }
        if let Some(report) = mediation.and_then(|m|m["report"].as_str()) { references.push(report.to_owned()); }
        for id in references {
            db.execute("INSERT OR IGNORE INTO occurrence_handoffs SELECT ?2,id FROM calls
                WHERE id=?1 AND state IN ('succeeded','failed')",params![id,occurrence]).map_err(internal)?;
        }
    }
    if !versioned(&batch) {
        return Ok(None);
    }
    let evidence = batch_evidence(db, &batch)?;
    let evidence_in_handoff = overflow.filter(|_| context["handoff_overflow"] == occurrence)
        .unwrap_or(context);
    if evidence_in_handoff["batch_evidence"] != evidence {
        return Err(forbidden());
    }
    crate::batch_case_records::bind_validated(db,occurrence,&batch).map_err(internal)?;
    let mut references = required_inspections(&batch, key);
    for member in evidence["members"].as_array().ok_or_else(missing)? {
        for reference in [ &member["publication"], &member["acceptance"], &member["verification"],
            &member["regression"]["invocation"], &member["recipe"]["invocation"],
            &member["probe_result"]["invocation"], &member["review_check"],
            &member["batch_acceptance"]["tester"]["report"], &member["batch_acceptance"]["mediator"]["report"],
            &member["batch_acceptance"]["program"]["invocation"] ] {
            if let Some(id) = reference.as_str() {
                references.push(id.to_owned());
            }
        }
    }
    for member in evidence["members"].as_array().ok_or_else(missing)? {
        if let Some(ledger) = member["source_regressions"].as_array() {
            for entry in ledger {
                for field in [&entry["check"], &entry["regression"]["invocation"]] {
                    if let Some(id) = field.as_str() { references.push(id.to_owned()); }
                }
            }
        }
    }
    for reference in [&evidence["compose"], &evidence["recipe"]["invocation"], &evidence["migration"],
        &evidence["migration_source"], &evidence["migration_artifact"]["invocation"],
        &evidence["migration_hold"]["readiness"]["id"],
        &evidence["migration_hold"]["report"], &evidence["migration_mediation"]["report"]] {
        if let Some(id) = reference.as_str() {
            references.push(id.to_owned());
        }
    }
    if let Some(suites)=evidence["disposable_suite_failures"].as_array() {
        for suite in suites {
            if let Some(id)=suite["id"].as_str() { references.push(id.to_owned()); }
        }
    }
    if let Some(repairs) = evidence["repairs"].as_array() {
        for repair in repairs {
            for field in [&repair["conflict"],&repair["artifact"]["invocation"],&repair["report"]] {
                if let Some(id) = field.as_str() {
                    references.push(id.to_owned());
                }
            }
        }
    }
    if let Some(requests) = evidence["utility_requests"].as_object() {
        for request in requests.values() {
            if let Some(receipt) = request["recipe"]["invocation"].as_str() {
                references.push(receipt.to_owned());
            }
        }
    }
    if let Some(programs) = evidence["program_results"].as_object() {
        for program in programs.values() {
            for reference in [&program["id"], &program["recipe"]["invocation"]] {
                if let Some(id) = reference.as_str() {
                    references.push(id.to_owned());
                }
            }
        }
    }
    if let Some(id) = evidence["program_readiness_failure"].as_str() {
        references.push(id.to_owned());
    }
    if let Some(recoveries) = evidence["composition_recoveries"].as_array() {
        for recovery in recoveries {
            for id in [&recovery["hold"]["prior"], &recovery["hold"]["report"], &recovery["mediation"]["report"]] {
                if let Some(id) = id.as_str() { references.push(id.to_owned()); }
            }
        }
    }
    for id in references {
        db.execute("INSERT OR IGNORE INTO occurrence_handoffs SELECT ?2,id FROM calls WHERE id=?1 AND state IN ('succeeded','failed')",
            params![id,occurrence]).map_err(internal)?;
    }
    let source = if prior == "repair_conflict" { Some(issue) } else { evidence["compose"].as_str() };
    Ok(source.map(str::to_owned))
}

// Return only the live planner or planning Mediator binding. Historical
// occurrences cannot create a new owner gate or authorize a different batch.
pub(crate) fn planning_gate(db: &Connection, occurrence: &Value) -> Result<Option<Value>,HttpError> {
    let role = occurrence["role"].as_str().unwrap_or("");
    if !matches!(role,MIGRATION_MEDIATOR|"batch-implementer.flow.v1"|"batch-implementer.flow.v2")
        || occurrence["state"] != "succeeded" || occurrence["report"].is_null()
    { return Ok(None); }
    let mut query = db.prepare("SELECT id FROM production_batches WHERE
        (stage='planning-source' AND json_extract(proof,'$.generation.id')=?1)
        OR (stage='planning-checks' AND json_extract(proof,'$.compose.id')=?1)").map_err(internal)?;
    let ids = query.query_map([occurrence["issue"].as_str()], |row| row.get::<_,String>(0))
        .map_err(internal)?.collect::<rusqlite::Result<Vec<_>>>().map_err(internal)?;
    for id in ids {
        let batch = get_in(db,&id)?.ok_or_else(missing)?;
        let hold = &batch["proof"]["planning_hold"];
        let stage = batch["stage"].as_str().ok_or_else(missing)?;
        let prior = planning_prior(stage).ok_or_else(missing)?;
        let reference = batch["proof"][prior]["id"].as_str().ok_or_else(missing)?;
        if role == MIGRATION_MEDIATOR && hold.is_object()
            && occurrence["id"] == decision_id(&batch,"migration_mediation",reference)
        {
            let correction = occurrence["report"]["detail"].as_str().and_then(|s|decode(s).ok());
            let valid = occurrence["report"]["outcome"] == "passed"
                && correction.as_ref().is_some_and(|c|correction_matches(hold,c));
            let mut verified = false;
            if let Some(mut required) = owned_planning_evidence(db,hold)? {
                required.extend([reference.to_owned(),hold["report"].as_str().ok_or_else(missing)?.to_owned()]);
                let assignment = occurrence["id"].as_str().ok_or_else(missing)?;
                verified = hold["binding"] == planning_binding(&batch,stage,assignment_source_pin(db,assignment)?);
                for id in required {
                    verified &= inspected(db,assignment,&occurrence["report"],&id)?;
                }
            }
            return Ok(Some(json!({"mediator":true,"owner":!valid && verified,"binding":hold["binding"],
                "blocked_report":hold["report"]})));
        }
        let step = if stage == "planning-source" { "implementer" } else { "plan_checks" };
        // Keep the existing utility request path ahead of general mediation.
        if role != MIGRATION_MEDIATOR && hold.is_null() && step == "plan_checks"
            && occurrence["report"]["outcome"] == "blocked"
            && requested_utility(&batch,&occurrence["report"]).is_some()
            && inspected(db,occurrence["id"].as_str().ok_or_else(missing)?,&occurrence["report"],reference)?
        { continue; }
        if role != MIGRATION_MEDIATOR && planning_blocked(&occurrence["report"])
            && (hold["occurrence"] == occurrence["id"] || (hold.is_null()
                && occurrence["id"] == decision_id(&batch,step,reference)))
        {
            return Ok(Some(json!({"mediator":false,"owner":false})));
        }
    }
    Ok(None)
}

pub(crate) fn authorized_planning_answer(gate: &Value, answer: &str) -> bool {
    gate["mediator"] == true && gate["owner"] == true
        && decode(answer).ok().is_some_and(|correction|
            correction_matches(&json!({"binding":gate["binding"],"report":gate["blocked_report"]}),&correction))
}

pub(crate) fn authorized_utility_replan(db: &Connection, occurrence: &str, issue: &str,
    role: &str, parent: &str, instructions: &str) -> Result<bool, HttpError>
{
    // A clarification/blocked planner may have been admitted under a legacy
    // owner-gate policy. Only the exact held planner may dispatch its Mediator.
    if role == MIGRATION_MEDIATOR {
        let context: Value = decode(instructions)?;
        let Some(id) = context["batch"].as_str() else { return Ok(false); };
        let Some(batch) = get_in(db,id)? else { return Ok(false); };
        if let Some((key,expected,prior)) = decision_role(&batch) {
            return Ok(key=="migration_mediation" && expected==role
                && batch["proof"]["planning_hold"]["occurrence"] == parent
                && batch["proof"][prior]["id"] == issue
                && decision_id(&batch,key,issue)==occurrence);
        }
        return Ok(false);
    }
    if !matches!(role,"batch-implementer.flow.v2"|"batch-test-acceptor.flow.v2") {
        return Ok(false);
    }
    let context: Value = decode(instructions)?;
    let Some(id) = context["batch"].as_str() else { return Ok(false); };
    let Some(batch) = get_in(db, id)? else { return Ok(false); };
    if role == "batch-test-acceptor.flow.v2" {
        return Ok(batch["stage"] == "combined-accepting" && batch["proof"]["program_request"]["parent"] == parent
            && batch["proof"]["verify"]["id"] == issue && decision_id(&batch,"accept_combined",issue) == occurrence);
    }
    Ok(batch["stage"] == "planning-checks" && check_plan_parent(&batch) == parent
        && batch["proof"]["compose"]["id"] == issue && decision_id(&batch, "plan_checks", issue) == occurrence)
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

    #[test]
    fn source_delta_resolution_preserves_frozen_provenance_and_replays_exactly() {
        let db = Connection::open_in_memory().unwrap();
        db.execute_batch(include_str!("production_batch.sql")).unwrap();
        db.execute_batch("CREATE TABLE batch_placements(job TEXT, issue TEXT, revision INTEGER, removed_revision INTEGER);
            INSERT INTO batch_placements VALUES('draft','one',1,4),('draft','two',2,NULL),('draft','one',5,NULL);").unwrap();
        let mut batch = json!({"id":"attempt","stage":"recovered","request":{"batch_job":"draft","revision":2},
            "members":[{"issue":"one","publication":{"commit":"3".repeat(40)},"case_manifest":{"sha256":"e".repeat(64)}},
                       {"issue":"two","publication":{"commit":"4".repeat(40)},"case_manifest":{"sha256":"f".repeat(64)}}],
            "proof":{"publish":{"id":"publish","state":"succeeded","result":{"old":"1".repeat(40),
                "new":"2".repeat(40),"artifact_sha256":"a".repeat(64)}}}});
        let receipt = json!({"id":"recovery","result":{"resolution":"restored","selected":{
            "release":"prior","commit":"1".repeat(40),"artifact_sha256":"b".repeat(64),"generation":9}}});
        retain_source_disposition(&db, &mut batch, &receipt).unwrap();
        let initial = batch["proof"]["source_disposition"].clone();
        assert_eq!(initial["members"][0]["placement"], json!({"job":"draft","revision":1}));
        assert_eq!(initial["members"][1]["placement"], json!({"job":"draft","revision":2}));
        let delta = initial["deltas"].as_object().unwrap().iter().find(|(_, d)| d["issue"] == "one")
            .unwrap().0.clone();
        assert_eq!(initial["deltas"].as_object().unwrap().len(), 2);
        assert_eq!(delta, format!("delta-{}", &format!("{:x}", Sha256::digest(
            json!(["attempt","publish","one","3".repeat(40)]).to_string()))[..58]));
        db.execute("INSERT INTO production_batches(id,request,members,disposable_revision,production_revision,stage,proof)
            VALUES(?1,?2,?3,1,1,'recovered',?4)",
            params!["attempt",batch["request"].to_string(),batch["members"].to_string(),batch["proof"].to_string()]).unwrap();

        let resolved = resolve_source_delta_in(&db,"attempt",&delta,"decision","reviewed disposition").unwrap();
        let mut expected = initial.clone();
        expected["deltas"][delta.as_str()]["status"] = json!("resolved");
        expected["deltas"][delta.as_str()]["resolution"] = json!({"request":"decision","decision":"reviewed disposition"});
        assert_eq!(resolved["proof"]["source_disposition"], expected);
        assert_eq!(resolved["members"], batch["members"]);
        assert_eq!(resolved["proof"]["publish"], batch["proof"]["publish"]);
        assert_eq!(resolve_source_delta_in(&db,"attempt",&delta,"decision","reviewed disposition").unwrap(),resolved);
        assert!(resolve_source_delta_in(&db,"attempt",&delta,"decision","different decision").is_err());
        assert!(resolve_source_delta_in(&db,"attempt",&delta,"another","reviewed disposition").is_err());
        assert!(resolve_source_delta_in(&db,"attempt","delta-unknown","decision","reviewed disposition").is_err());
        let mut replay = get_in(&db,"attempt").unwrap().unwrap();
        retain_source_disposition(&db,&mut replay,&receipt).unwrap();
        assert_eq!(replay,resolved);
    }

    #[test]
    fn reconciliation_history_retires_only_exact_accepted_delta() {
        let db = Connection::open_in_memory().unwrap();
        db.execute_batch(include_str!("production_batch.sql")).unwrap();
        let commit = "a".repeat(40);
        let artifact = "b".repeat(64);
        let members = json!([
            {"issue":"first","publication":{"commit":"c".repeat(40)},"batch_acceptance":{"plan":{"assertions":["one"]}}},
            {"issue":"second","publication":{"commit":"d".repeat(40)}}]);
        let recovered = json!({"publish":{"id":"publish-old","state":"succeeded",
            "result":{"new":commit,"artifact_sha256":artifact}}});
        db.execute("INSERT INTO production_batches(id,request,members,disposable_revision,production_revision,stage,proof)
            VALUES('old','{}',?1,1,1,'recovered',?2)",
            params![members.to_string(),recovered.to_string()]).unwrap();
        let history = source_history_in(&db).unwrap();
        assert_eq!(history[0]["proof"]["source_disposition"]["derived"], true);
        let required = source_obligations(&history).unwrap();
        assert_eq!(required.len(), 2);
        let first = required.iter().find(|(_, obligation)| obligation["delta"]["issue"] == "first").unwrap().0;
        let second = required.iter().find(|(_, obligation)| obligation["delta"]["issue"] == "second").unwrap().0;
        let original = &required[first]["member"];
        assert!(retained_source_member(original,original));
        let mut changed = original.clone();
        changed["batch_acceptance"]["plan"]["assertions"] = json!([]);
        assert!(!retained_source_member(original,&changed));

        let mut old = history[0].clone();
        old["proof"]["source_disposition"]["deltas"][first.as_str()]["status"] = json!("resolved");
        let mut later = json!({"id":"later","stage":"recovered","proof":{
            "publish":{"result":{"new":commit,"artifact_sha256":artifact,
                "disposable_verification":"verify","combined_acceptance":"combined"}},
            "production":{"commit":commit,"artifact_sha256":artifact,"generation":12},
            "source_reconciliation":{"commit":commit,"artifact_sha256":artifact,
                "verification":"verify","combined_acceptance":"combined",
                "deltas":{(first):{"issue":"compensation","mode":"compensate"}}},
            "acceptances":{"compensation":{"artifact_sha256":artifact,"generation":12,
                "report":{"outcome":"failed"}}}}});
        // Neither a historical operator note nor a failing member closes an obligation.
        later["stage"] = json!("accepted");
        assert_eq!(source_obligations(&[old.clone(),later.clone()]).unwrap().len(),2);
        later["proof"]["acceptances"]["compensation"]["report"]["outcome"] = json!("passed");
        later["proof"]["production"]["commit"] = json!("e".repeat(40));
        assert_eq!(source_obligations(&[old.clone(),later.clone()]).unwrap().len(),2);
        later["proof"]["production"]["commit"] = json!(commit);
        let pending = source_obligations(&[old.clone(),later]).unwrap();
        assert_eq!(pending.len(),1);
        assert!(pending.contains_key(second));
        // The historical row and its pre-B05 proof are never updated by reads.
        let stored: String = db.query_row("SELECT proof FROM production_batches WHERE id='old'",[],|r|r.get(0)).unwrap();
        assert_eq!(decode(&stored).unwrap(),recovered);
    }

    #[test]
    fn batch_verification_requires_the_original_guest_identity() {
        let composition = json!("composed");
        let membership = "a".repeat(64);
        let prepared = json!({"fresh_target":"case-lease","target_hub":"scoped-dataset",
            "disposable_vm":{"image_sha256":"b".repeat(64),"instance":"original"},
            "composition":composition,"membership_sha256":membership,"deployment":"prepare",
            "commit":"c".repeat(40),"artifact_sha256":"d".repeat(64),"generation":1});
        let mut verified = prepared.clone();
        verified["combined_observations"] = json!([]);
        assert!(batch_disposable_target(&prepared,&verified,&composition,&membership));
        verified["disposable_vm"]["instance"] = json!("replacement");
        assert!(!batch_disposable_target(&prepared,&verified,&composition,&membership));
        assert!(!batch_disposable_target(&prepared,&json!({}),&composition,&membership));
        assert!(!batch_disposable_target(&prepared,&prepared,&json!("other"),&membership));
        assert!(!batch_disposable_target(&prepared,&prepared,&composition,"changed"));
        assert!(batch_disposable_target(&json!({}),&json!({}),&composition,&membership));
    }

    #[test]
    fn source_regression_gate_rejects_missing_or_mismatched_modern_proof() {
        let db = Connection::open_in_memory().unwrap();
        let member = json!({"source_regressions":[{"check":"approved","regression":{"sha256":"digest"}}]});
        assert!(source_regressions_match(&db,&json!({}),&json!({}),&json!("source")));
        assert!(!source_regressions_match(&db,&member,&json!({}),&json!("source")));
        assert!(!source_regressions_match(&db,&member,&json!({"source_regressions":[]}),&json!("source")));
        let check = json!({"source_regressions":[{"check":"other","regression":{"sha256":"digest"},"rerun":"check"}]});
        assert!(!source_regressions_match(&db,&member,&check,&json!("source")));
        let batch = json!({"members":[{"issue":"member"}],"proof":{"verify":{"result":{"member_results":{
            "member":{"regression":"original","source_regressions":[{"rerun":"supplemental"}]}}}}}});
        assert_eq!(required_inspections(&batch,"accept_combined"),vec!["original","supplemental"]);
    }

    #[test]
    fn planning_hold_keeps_stage_and_retries_only_the_bound_epoch() {
        for (stage,step,prior) in [("planning-source","implementer","generation"),
            ("planning-checks","plan_checks","compose")] {
            let mut batch = json!({"id":"batch","stage":stage,
                "request":{"workflow_version":4,"revision":7,"expected_main":"main"},
                "proof":{"source":"combined","generation":{"id":"prior"},"compose":{"id":"prior"},
                    "migration_hold":{"report":"migration-history"}}});
            let initial = decision_id(&batch,step,"prior");
            let binding = planning_binding(&batch,stage,json!({"coordination-source":"pin"}));
            let hold = json!({"binding":binding,"report":"blocked-report","occurrence":initial,
                "step":step,"base":initial,"prior":"prior","outcome":{"outcome":"blocked","evidence":["proof"]}});
            batch["proof"]["planning_hold"] = hold.clone();
            assert_eq!(batch["stage"],stage);
            assert_eq!(decision_role(&batch),Some(("migration_mediation",MIGRATION_MEDIATOR,prior)));
            let mediator = decision_id(&batch,"migration_mediation","prior");
            assert_ne!(mediator,initial);
            assert_eq!(mediator,decision_id(&batch,"migration_mediation","prior"));
            let correction = json!({"action":"retry-planning","binding":binding,
                "blocked_report":"blocked-report","correction":"read retained receipt"});
            assert!(correction_matches(&hold,&correction));
            for (key,value) in [("revision",json!(8)),("stage",json!("compose")),
                ("source_pin",json!({"coordination-source":"other"})),("batch",json!("other"))] {
                let mut wrong=correction.clone();
                wrong["binding"][key]=value;
                assert!(!correction_matches(&hold,&wrong));
            }
            batch["proof"]["planning_hold"]=Value::Null;
            batch["proof"]["planning_retries"][step] = json!({"base":initial,"hold":hold,
                "mediation":{"report":"correction","occurrence":mediator,"correction":correction}});
            assert_eq!(decision_role(&batch).unwrap().0,step);
            let retry=decision_id(&batch,step,"prior");
            assert_ne!(retry,initial);
            assert_eq!(retry,decision_id(&batch,step,"prior"));
            assert_eq!(batch["proof"]["planning_retries"][step]["hold"]["outcome"]["evidence"][0],"proof");
            assert_eq!(batch["proof"]["migration_hold"]["report"],"migration-history");
            if stage=="planning-checks" {
                batch["proof"]["check_plan_replan"] = json!({"epoch":"utility"});
                assert!(active_planning_retry(&batch,step,"prior").is_none());
                assert_ne!(retry,decision_id(&batch,step,"prior"));
            }
        }
        for outcome in ["blocked","clarification","mediate"] {
            assert!(planning_blocked(&json!({"outcome":outcome})));
        }
        assert!(planning_blocked(&json!({"outcome":"failed","detail":
            "{\"blocker\":{\"operation\":\"read\",\"prerequisite\":\"receipt\",\"recovery\":\"inspect\"}}"})));
        assert!(!planning_blocked(&json!({"outcome":"failed","detail":"negative result"})));
    }

    #[test]
    fn planning_correction_preserves_hold_until_exact_evidence_and_binding() {
        let db = test_db();
        db.execute_batch("ALTER TABLE calls ADD COLUMN tool TEXT; ALTER TABLE calls ADD COLUMN input TEXT;
            CREATE TABLE job_source_commits(job TEXT, role TEXT, commit_id TEXT);
            CREATE TABLE assignment_calls(assignment TEXT, invocation TEXT);
            CREATE TABLE continuations(parent TEXT, answer TEXT);
            INSERT INTO calls(id,job,state) VALUES ('planner','planner-job','succeeded'),
                ('mediator','mediator-job','succeeded'),('old-evidence','planner-job','succeeded');
            INSERT INTO job_source_commits VALUES ('planner-job','coordination-source','pin'),
                ('mediator-job','coordination-source','pin');
            INSERT INTO assignment_calls VALUES ('planner','old-evidence');").unwrap();
        let request=json!({"workflow_version":4,"revision":7});
        let proof=json!({"compose":{"id":"compose"},"source":"source","migration_hold":{"report":"old-migration"}});
        db.execute("INSERT INTO production_batches VALUES('batch',?1,'[]',1,1,'planning-checks',?2,'')",
            params![request.to_string(),proof.to_string()]).unwrap();
        let mut batch=get_in(&db,"batch").unwrap().unwrap();
        let outcome=json!({"outcome":"clarification","detail":"interpretation","evidence":["old-evidence"]});
        planning_hold(&db,&mut batch,"planning-checks","plan_checks","compose","planner","blocked-report",&outcome).unwrap();
        let mut batch=get_in(&db,"batch").unwrap().unwrap();
        let hold=batch["proof"]["planning_hold"].clone();
        assert_eq!(batch["stage"],"planning-checks");
        assert_eq!(hold["outcome"],outcome);
        let correction=json!({"action":"retry-planning","binding":hold["binding"],"blocked_report":"blocked-report",
            "correction":"Use the retained interpretation"});
        let mut report=json!({"outcome":"passed","detail":correction.to_string(),"evidence":[]});
        apply_planning_mediation(&db,&mut batch,"planning-checks","compose","mediator","decision",&report).unwrap();
        assert_eq!(get_in(&db,"batch").unwrap().unwrap()["proof"]["planning_hold"],hold);
        for (id,target) in [("read-prior","compose"),("read-report","blocked-report"),("read-evidence","old-evidence")] {
            db.execute("INSERT INTO calls(id,job,state,tool,input) VALUES(?1,'mediator-job','succeeded','receipt.inspect.v1',?2)",
                params![id,json!({"invocation":target}).to_string()]).unwrap();
            db.execute("INSERT INTO assignment_calls VALUES('mediator',?1)",[id]).unwrap();
            report["evidence"].as_array_mut().unwrap().push(json!(id));
        }
        let mut wrong=correction.clone();
        wrong["binding"]["revision"]=json!(8);
        report["detail"]=json!(wrong.to_string());
        apply_planning_mediation(&db,&mut batch,"planning-checks","compose","mediator","decision",&report).unwrap();
        assert_eq!(get_in(&db,"batch").unwrap().unwrap()["proof"]["planning_hold"],hold);
        report["detail"]=json!(correction.to_string());
        apply_planning_mediation(&db,&mut batch,"planning-checks","compose","mediator","decision",&report).unwrap();
        let resumed=get_in(&db,"batch").unwrap().unwrap();
        assert_eq!(resumed["stage"],"planning-checks");
        assert!(resumed["proof"]["planning_hold"].is_null());
        assert_eq!(resumed["proof"]["planning_history"][0]["hold"],hold);
        assert_eq!(resumed["proof"]["planning_history"][0]["mediation"]["report"],"decision");
        assert_eq!(resumed["proof"]["migration_hold"]["report"],"old-migration");
        assert_eq!(decision_role(&resumed).unwrap().0,"plan_checks");
        assert_ne!(decision_id(&resumed,"plan_checks","compose"),planning_base_id(&resumed,"plan_checks","compose"));
    }

    #[test]
    fn migration_collision_uses_migrator_and_a_distinct_mediated_retry() {
        let mut batch = json!({"id":"batch","stage":"planning-repair","request":{"workflow_version":4},
            "proof":{"repair_conflict":{"id":"conflict","result":{"migration_collision":{"collisions":{}}}}}});
        assert_eq!(decision_role(&batch), Some(("repair","batch-migrator.flow.v2","repair_conflict")));
        let initial = decision_id(&batch,"repair","conflict");
        batch["stage"] = json!("planning-migration-support");
        batch["proof"]["migration_hold"] = json!({"step":"repair","report":"halt"});
        assert_eq!(decision_role(&batch), Some(("migration_mediation",MIGRATION_MEDIATOR,"repair_conflict")));
        batch["stage"] = json!("planning-repair");
        batch["proof"]["migration_mediation"] = json!({"report":"decision"});
        assert_ne!(decision_id(&batch,"repair","conflict"),initial);
        assert_eq!(decision_role(&batch), Some(("repair","batch-migrator.flow.v2","repair_conflict")));
    }

    #[test]
    fn composition_mediation_retries_once_per_decision_and_retains_history() {
        let mut batch = json!({"id":"batch","stage":"planning-migration-support",
            "request":{"workflow_version":4},"proof":{"migration_hold":{"composition":true,
                "step":"compose","prior":"failed-compose"},"repair_conflict":{"id":"failed-compose"}}});
        assert_eq!(decision_role(&batch), Some(("migration_mediation",MIGRATION_MEDIATOR,"repair_conflict")));
        let initial = utility_operation_id(&batch,"batch","compose","");
        batch["proof"]["migration_mediation"] = json!({"occurrence":"mediator","report":"decision"});
        let retry = utility_operation_id(&batch,"batch","compose","");
        assert_ne!(initial, retry);
        assert_eq!(retry, utility_operation_id(&batch,"batch","compose",""));
        retain_composition_recovery(&mut batch);
        assert!(batch["proof"]["migration_hold"].is_null());
        assert!(batch["proof"]["migration_mediation"].is_null());
        assert_eq!(batch["proof"]["composition_recoveries"][0]["hold"]["prior"], "failed-compose");
        assert_eq!(batch["proof"]["composition_recoveries"][0]["mediation"]["report"], "decision");
        retain_composition_recovery(&mut batch);
        assert_eq!(batch["proof"]["composition_recoveries"].as_array().unwrap().len(), 1);
    }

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
             CREATE TABLE batch_drafts(job TEXT PRIMARY KEY, revision INTEGER, attempt TEXT);
             CREATE TABLE batch_member_manifests(job TEXT,placement_revision INTEGER,issue TEXT,manifest TEXT);
             CREATE TABLE batch_placements(issue TEXT,job TEXT,revision INTEGER,removed_revision INTEGER);
             CREATE TABLE batch_units(parent TEXT,issue TEXT,scope TEXT,dependencies TEXT);
             INSERT INTO jobs VALUES ('flow-deployment','disposable'),
                 ('flow-production-batch-deployment','isolated');
             INSERT INTO connector_receivers VALUES ('disposable',1),('isolated',2);
             INSERT INTO connector_bindings VALUES ('disposable',1,'connector',0),('isolated',2,'connector',0);
             INSERT INTO receiver_credentials VALUES ('disposable'),('isolated');",
        ).unwrap();
        db.execute_batch(include_str!("production_batch.sql")).unwrap();
        db
    }

    #[test]
    fn cancelled_preparation_holds_queue_and_disposable_until_reconciled() {
        let db = test_db();
        let proof = json!({"prepare":{"id":"original"},"cancelled_preparation":{
            "held":true,"invocation":"original"}});
        db.execute("INSERT INTO production_batches VALUES
            ('first','{\"batch_job\":\"draft-one\"}','[]',1,2,'rejected',?1,?2),
            ('second','{\"batch_job\":\"draft-two\"}','[]',1,2,'queued','{}','')",
            params![proof.to_string(),PREPARATION_CANCELLED]).unwrap();
        assert!(disposable_reserved(&db).unwrap());
        assert_eq!(next(&db).unwrap().as_deref(), Some("first"));
        let mut batch = get_in(&db,"first").unwrap().unwrap();
        batch["proof"]["cancelled_preparation"]["operation"] = json!({"id":"original","state":"failed"});
        set(&db,&batch,"rejected",PREPARATION_CANCELLED).unwrap();
        assert!(disposable_reserved(&db).unwrap());
        assert_eq!(next(&db).unwrap().as_deref(), Some("first"));
        batch["proof"]["cancelled_preparation"]["held"] = json!(false);
        set(&db,&batch,"rejected",PREPARATION_CANCELLED).unwrap();
        assert!(!disposable_reserved(&db).unwrap());
        assert_eq!(next(&db).unwrap().as_deref(), Some("second"));
        assert_eq!(get_in(&db,"first").unwrap().unwrap()["proof"]["prepare"]["id"],"original");
    }

    #[test]
    fn legacy_cancelled_publication_retains_frozen_proof_and_reservation() {
        let db = test_db();
        let proof = json!({"source":"c".repeat(40),"prepare":{"id":"prepared","state":"succeeded"},
            "publish":{"id":"original","state":"remote-running"}});
        let request = json!({"batch_job":"draft-one","expected_main":"b".repeat(40)});
        let members = json!([{"issue":"alpha","publication_receipt":"member-publication"}]);
        db.execute("INSERT INTO production_batches VALUES
            ('first',?1,?2,1,2,'rejected',?3,?4),
            ('second','{\"batch_job\":\"draft-two\"}','[]',1,2,'queued','{}','')",
            params![request.to_string(),members.to_string(),proof.to_string(),PREPARATION_CANCELLED]).unwrap();
        assert!(disposable_reserved(&db).unwrap());
        assert_eq!(next(&db).unwrap().as_deref(), Some("first"));
        let mut batch = get_in(&db,"first").unwrap().unwrap();
        assert!(publication_held(&batch));
        assert_eq!(original_publication(&batch).unwrap(),"original");
        batch["proof"]["cancelled_publication"] = json!({"held":false,"invocation":"original",
            "disposition":"published","operation":{"id":"original","state":"succeeded"}});
        set(&db,&batch,"rejected","selected issue cancelled; source publication reconciled").unwrap();
        assert!(!disposable_reserved(&db).unwrap());
        assert_eq!(next(&db).unwrap().as_deref(), Some("second"));
        let after = get_in(&db,"first").unwrap().unwrap();
        assert_eq!(after["request"],request);
        assert_eq!(after["members"],members);
        assert_eq!(after["proof"]["publish"],proof["publish"]);
        assert_eq!(after["proof"]["source"],proof["source"]);
    }

    #[test]
    fn canceling_delivery_stops_the_parent_without_canceling_accepted_members() {
        let db=test_db();
        db.execute("INSERT INTO cancelled_jobs VALUES('delivery-job')",[]).unwrap();
        let batch=json!({"id":"delivery","request":{"batch_job":"delivery-job"},
            "members":[{"issue":"accepted-member"}]});
        assert!(member_cancelled(&db,"queued",&batch).unwrap());
        assert_eq!(db.query_row("SELECT count(*) FROM cancelled_jobs",[],|row|row.get::<_,i64>(0)).unwrap(),1);
        let another=json!({"request":{"batch_job":"other-delivery"},"members":[]});
        assert!(!member_cancelled(&db,"queued",&another).unwrap());
    }

    #[test]
    fn preparation_cancellation_uses_exact_retry_and_epoch_identity() {
        let batch = json!({"id":"batch","proof":{"disposable_retries":{"prepare":"retry"},
            "utility_acceptance_return":"epoch","migration_mediation":{"report":"prior"}}});
        assert_eq!(invocation_for(&batch,"prepare").unwrap(),
            utility_operation_id(&batch,"batch","prepare","retry"));
        assert_ne!(invocation_for(&batch,"prepare").unwrap(),operation_id("batch","prepare",""));
    }

    #[test]
    fn acceptance_utility_return_refreshes_disposable_receipts_and_preserves_source() {
        let before = json!({"proof":{}});
        let returned = json!({"proof":{"utility_acceptance_return":"missing-comparison"}});
        for stage in ["migration-baselines", "disposable-readiness", "prepare", "disposable-runtime", "verify", "acceptance-testing"] {
            let prior = utility_operation_id(&before, "batch", stage, "attempt-one");
            let resumed = utility_operation_id(&returned, "batch", stage, "attempt-one");
            assert_ne!(resumed, prior);
            assert_ne!(resumed, utility_operation_id(&returned, "batch", stage, "attempt-two"));
            assert_eq!(resumed, utility_operation_id(&returned, "batch", stage, "attempt-one"));
        }
        for stage in ["compose", "migration-source"] {
            assert_eq!(utility_operation_id(&before,"batch",stage,""),
                utility_operation_id(&returned,"batch",stage,""));
        }
    }

    #[test]
    fn utility_repairs_follow_the_enrolled_source_directory_across_versions() {
        let db = Connection::open_in_memory().unwrap();
        db.execute_batch("CREATE TABLE tools(id TEXT PRIMARY KEY, definition TEXT NOT NULL)").unwrap();
        let definition = json!({"args":["worker", "utilities/utility.compare.v1/entry.py"]});
        db.execute("INSERT INTO tools VALUES('utility.compare.v2',?)", [definition.to_string()]).unwrap();
        assert_eq!(enrolled_utility_directory(&db,"utility.compare.v2").unwrap(),
            "utilities/utility.compare.v1/");
        for path in ["utilities/../entry.py", "utilities/utility.compare.v1/../entry.py", "src/entry.py"] {
            db.execute("UPDATE tools SET definition=?", [json!({"args":["worker",path]}).to_string()]).unwrap();
            assert!(enrolled_utility_directory(&db,"utility.compare.v2").is_err());
        }
    }

    #[test]
    fn utility_repair_request_requires_a_distinct_version_and_approved_assertion() {
        let batch = json!({"members":[{"issue":"case",
            "batch_acceptance":{"plan":{"assertions":["compare"]}}}]});
        let mut request = json!({"utility":"utility.compare.v2", "repairs":"utility.compare.v1",
            "issue":"case", "assertion":"compare", "purpose":"Repair comparison of missing fields"});
        let outcome = |request: &Value| json!({"detail":request.to_string()});
        let parsed = requested_utility(&batch, &outcome(&request)).unwrap();
        assert_eq!(parsed.repairs.as_deref(), Some("utility.compare.v1"));
        request["repairs"] = request["utility"].clone();
        assert!(requested_utility(&batch, &outcome(&request)).is_none());
        request["repairs"] = json!("outside/path");
        assert!(requested_utility(&batch, &outcome(&request)).is_none());
        request["repairs"] = json!("utility.compare.v1");
        request["assertion"] = json!("unapproved");
        assert!(requested_utility(&batch, &outcome(&request)).is_none());
    }

    #[test]
    fn shared_utility_selects_only_explicit_frozen_member_assertions() {
        let batch=json!({"members":[
            {"issue":"one","batch_acceptance":{"plan":{"assertions":["a","b"]}}},
            {"issue":"two","batch_acceptance":{"plan":{"assertions":["c"]}}}]});
        let request=json!({"utility":"utility.shared.v1","issue":"one","assertion":"a","purpose":"Shared fixture",
            "dependencies":[{"issue":"one","assertions":["a","b"]},{"issue":"two","assertions":["c"]}]});
        assert!(parse_utility_request(&batch,&request).is_ok());
        for selected in [json!(null),json!([]),json!([{"issue":"two","assertions":["c"]}]),
            json!([{"issue":"one","assertions":["a","a"]}]),
            json!([{"issue":"one","assertions":["a"]},{"issue":"one","assertions":["b"]}]),
            json!([{"issue":"one","assertions":["a"]},{"issue":"two","assertions":["unapproved"]}]),
            json!([{"issue":"one","assertions":["a"]},{"issue":"unrelated","assertions":["c"]}])] {
            let mut invalid=request.clone();invalid["dependencies"]=selected;
            assert!(parse_utility_request(&batch,&invalid).is_err(),"{invalid}");
        }
        let mut prose=request; prose.as_object_mut().unwrap().remove("dependencies");
        prose["purpose"]=json!("Also read every other member");
        let legacy=parse_utility_request(&batch,&prose).unwrap().selections(batch["members"].as_array().unwrap()).unwrap();
        assert_eq!(json!(legacy),json!([{"issue":"one","assertions":["a"]}]));
    }

    #[test]
    fn waiting_utility_context_upgrade_is_additive_and_exact_after_reopen() {
        let path=std::env::temp_dir().join(format!("ascin-utility-context-{}.sqlite",std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos()));
        let mut db=Connection::open(&path).unwrap();store::initialize(&mut db,"/workspace").unwrap();
        db.execute_batch("PRAGMA foreign_keys=OFF").unwrap();
        for id in ["child","one","two"] {
            db.execute("INSERT INTO calls(id,tool,state,job,input) VALUES(?,'flow.start.v1','succeeded','intake','{}')",[id]).unwrap();
        }
        let artifact=json!({"invocation":"member-evidence","sha256":"b".repeat(64),"size":42});
        db.execute("INSERT INTO calls(id,tool,state,job,input,result,artifact_sha256) VALUES('member-evidence','artifact.put.v1','succeeded','private-member','{}',?,?)",params![artifact.to_string(),"b".repeat(64)]).unwrap();
        let members=json!([
            {"issue":"one","batch_acceptance":{"plan":{"assertions":["a","b"]}}},
            {"issue":"two","batch_acceptance":{"plan":{"assertions":["c"],"criterion":"Retain second requirement"}},
                "case_manifest":{"case":"two","revision":2,"sha256":"f".repeat(64),"entries":[{"purpose":"fixture","reference":artifact}]}}]);
        let dependency=json!({"issue":"one","assertion":"a","case":"child","report":"request-report","recipe":null});
        let proof=json!({"source":"a".repeat(40),"awaiting_utility":"utility.shared.v1","utility_requests":{"utility.shared.v1":dependency}});
        db.execute("INSERT INTO production_batches VALUES('batch',?, ?,1,1,'queued',?,'')",params![json!({"revision":5}).to_string(),members.to_string(),proof.to_string()]).unwrap();
        retain_utility_parent(&db,"child").unwrap();
        let legacy_section=format!("reviewed/utility-dependency-{:x}",Sha256::digest(b"batch"));
        let original=crate::case_records::read(&db,"child",&legacy_section,Some(1)).unwrap().unwrap();
        let old_catalog=crate::case_manifest::refresh(&db,"child","child").unwrap();
        let input:UtilityDependencyUpdate=serde_json::from_value(json!({"request":"add-two","child":"child","revision":5,
            "source":"a".repeat(40),"expected_sha256":format!("{:x}",Sha256::digest(dependency.to_string().as_bytes())),
            "dependencies":[{"issue":"one","assertions":["a","b"]},{"issue":"two","assertions":["c"]}]})).unwrap();
        db.execute_batch("INSERT INTO calls(id,tool,state,job,input) VALUES('old-worker','agent.provision.v1','succeeded','old-job','{}'),('old-effect','artifact.read.v1','running','old-job','{}');
            INSERT INTO occurrences(id,issue,definition,dispatcher,worker,request) VALUES('old-worker','child','fixture','flow','reader','{}');
            INSERT INTO assignment_calls VALUES('old-effect','old-worker');").unwrap();
        assert!(update_utility_dependencies_in(&db,"batch","utility.shared.v1",&input).unwrap_err().1.contains("unsettled tool effect"));
        db.execute("UPDATE calls SET state='succeeded' WHERE id='old-effect'",[]).unwrap();
        let updated=update_utility_dependencies_in(&db,"batch","utility.shared.v1",&input).unwrap();
        // A closed old worker never acquires the additive artifact authority.
        db.execute_batch("INSERT INTO calls(id,tool,state,job,input) VALUES('old-read','artifact.read.v1','running','old-job','{}');
            INSERT INTO assignment_calls VALUES('old-read','old-worker');").unwrap();
        assert!(!crate::case_records::artifact_readable(&db,"old-read",&artifact).unwrap());
        assert_eq!(updated["members"],members);
        assert_eq!(updated["proof"]["utility_requests"]["utility.shared.v1"]["dependency_updates"]["add-two"]["previous"],dependency);
        assert_eq!(crate::case_records::read(&db,"child",&legacy_section,Some(1)).unwrap().unwrap(),original);
        let old=crate::case_manifest::catalog(&db,"child",Some(old_catalog["revision"].as_u64().unwrap()),None,0,64).unwrap();
        assert!(!old.to_string().contains("utility-dependency-v2"));
        let fresh=crate::case_manifest::refresh(&db,"child","child").unwrap();
        let fresh=crate::case_manifest::catalog(&db,"child",Some(fresh["revision"].as_u64().unwrap()),None,0,64).unwrap();
        assert!(fresh.to_string().contains("utility-dependency-v2"));
        drop(db);let db=Connection::open(&path).unwrap();
        assert_eq!(update_utility_dependencies_in(&db,"batch","utility.shared.v1",&input).unwrap(),updated);
        retain_utility_parent(&db,"child").unwrap();
        let raw:String=db.query_row("SELECT content FROM case_record_revisions WHERE section LIKE 'reviewed/utility-dependency-v2-%/member-1'",[],|r|r.get(0)).unwrap();
        assert_eq!(serde_json::from_str::<Value>(&raw).unwrap()["approved_plan"]["criterion"],"Retain second requirement");
        db.execute("UPDATE production_batches SET request='{\"revision\":6}'",[]).unwrap();
        assert!(retain_utility_parent(&db,"child").is_err());
        assert!(update_utility_dependencies_in(&db,"batch","utility.shared.v1",&input).is_err());
        db.execute("UPDATE production_batches SET request='{\"revision\":5}',proof=json_set(proof,'$.source',?1)",["c".repeat(40)]).unwrap();
        assert!(retain_utility_parent(&db,"child").is_err());
        drop(db);std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn planner_utility_request_survives_batched_diagnostic_details() {
        let batch = json!({"members":[{
            "issue":"status",
            "batch_acceptance":{"plan":{"assertions":["receipt-comparison"]}}
        }]});
        let request = json!({"utility":"utility.compare-status.v1","issue":"status",
            "assertion":"receipt-comparison","purpose":"Compare observed receipt IDs."});
        let blocked = |detail: Value| json!({"outcome":"blocked","detail":detail.to_string()});
        assert!(requested_utility(&batch,&blocked(request.clone())).is_some());
        let diagnostic = json!({"decision":"Need a reusable comparison.",
            "utility_requests":[request.clone()],"open_assertions":["receipt-comparison"]});
        assert!(requested_utility(&batch,&blocked(diagnostic.clone())).is_some());
        let mut invalid = diagnostic;
        invalid["utility_requests"] = json!([request.clone(), request.clone()]);
        assert!(requested_utility(&batch,&blocked(invalid.clone())).is_none());
        invalid["utility_requests"] = json!([request]);
        invalid["utility_requests"][0]["assertion"] = json!("not-approved");
        assert!(requested_utility(&batch,&blocked(invalid)).is_none());
    }

    #[test]
    fn oversized_utility_request_can_be_corrected_on_the_same_assignment() {
        let mut db = Connection::open_in_memory().unwrap();
        store::initialize(&mut db, "/workspace").unwrap();
        // The fixture begins at the report gate of an already dispatched assignment.
        db.execute_batch("PRAGMA foreign_keys=OFF").unwrap();
        let member = json!({"issue":"case","batch_acceptance":{"plan":{"assertions":["compare"]}}});
        let compose = "compose-receipt";
        db.execute("INSERT INTO production_batches(id,request,members,disposable_revision,production_revision,stage,proof)
                    VALUES('batch','{}',?1,1,1,'planning-checks',?2)",
            params![json!([member]).to_string(), json!({"compose":{"id":compose}}).to_string()]).unwrap();
        let batch = get_in(&db, "batch").unwrap().unwrap();
        let assignment = decision_id(&batch, "plan_checks", compose);
        db.execute("INSERT INTO occurrences(id,issue,definition,dispatcher,worker,request)
            VALUES(?1,?2,'fixture','flow','planner',?3)",params![assignment,compose,
            json!({"role":"batch-implementer.flow.v2","instructions":"{\"batch\":\"batch\"}"}).to_string()]).unwrap();
        for id in ["oversized","corrected","inspect"] {
            let (tool,state) = if id == "inspect" { ("receipt.inspect.v1","succeeded") } else { ("case.report.v1","running") };
            db.execute("INSERT INTO calls(id,tool,state,job,input) VALUES(?1,?2,?3,'batch-job',?4)",
                params![id,tool,state,json!({"invocation":compose}).to_string()]).unwrap();
            db.execute("INSERT INTO assignment_calls(assignment,invocation) VALUES(?1,?2)",params![assignment,id]).unwrap();
        }
        let db = std::sync::Mutex::new(db);
        let report = |id:&str, purpose:&str| {
            let detail = json!({"utility":"utility.compare.v1","issue":"case","assertion":"compare","purpose":purpose});
            let work = store::Work { participant:true, id:id.into(),
                tool:serde_json::from_value(json!({"id":"case.report.v1","description":"","program":"","args":[]})).unwrap(),
                source:Default::default(), commit:None,
                input:json!({"outcome":"blocked","detail":detail.to_string(),"evidence":["inspect"]}) };
            crate::occurrences::report(&db,&work)
        };
        let settled = || db.lock().unwrap().query_row("SELECT report FROM occurrences WHERE id=?",
            [&assignment],|row| row.get::<_,Option<String>>(0)).unwrap();
        let error = report("oversized",&"é".repeat(1179)).unwrap_err().to_string();
        assert!(error.contains("2358 UTF-8 bytes") && error.contains("1024"));
        assert_eq!(settled(),None);
        report("corrected","Compare the two scoped observations.").unwrap();
        assert_eq!(settled().as_deref(),Some("corrected"));
        let db = db.lock().unwrap();
        let outcome = db.query_row("SELECT result FROM calls WHERE id='corrected'",[],|r|r.get::<_,String>(0)).unwrap();
        assert_eq!(requested_utility(&batch,&serde_json::from_str(&outcome).unwrap()).unwrap().assertion,"compare");
    }

    fn eligible_issue(db: &Connection, issue: &str, publication: &str) {
        let member = json!({"issue":issue,"dispatcher":"flow-route","publication_receipt":publication});
        db.execute("INSERT INTO calls(id,job) VALUES (?1,?1)", [issue]).unwrap();
        db.execute("INSERT INTO production_eligibility VALUES (?,?)",
            params![issue, member.to_string()]).unwrap();
    }

    fn trigger(issues: &[&str], generation: u64) -> Trigger {
        Trigger { issues: issues.iter().map(|s| (*s).into()).collect(), expected_generation: generation,
            batch_job:None, revision:None, expected_main:None, expected_release:None, definition:None }
    }

    #[test]
    fn batch_test_acceptor_context_hands_off_only_its_frozen_program_evidence() {
        let mut db=Connection::open_in_memory().unwrap();
        let repository=std::env::var("CARGO_MANIFEST_DIR").unwrap();
        store::initialize(&mut db,&repository).unwrap();
        for tool in ["maintenance.observe.v1",TEST_PROGRAM] {
            db.execute("INSERT INTO tools VALUES(?1,?2)",params![tool,
                json!({"id":tool,"description":"isolated custody fixture","program":"fixture",
                    "args":[],"protocol":"fixture.v1"}).to_string()]).unwrap();
        }
        db.execute_batch("INSERT INTO participants VALUES('scoped-batch-acceptor','scoped-reader-token','tester.v1','ascin.coordination'),
            ('custody-flow','custody-flow-token','tester.v1','ascin.coordination');
            INSERT INTO jobs(id,receiver,job_type,source_set) VALUES('custody-origin','ascin.coordination','ascin.case.v1','ascin.build-sources.v3');
            INSERT INTO jobs(id,receiver,job_type,source_set,owner) VALUES('custody-worker','ascin.coordination','ascin.case.v1','ascin.build-sources.v3','scoped-batch-acceptor');
            INSERT INTO calls(id,tool,state,job,input,result) VALUES
                ('custody-compose','coordination.check.v1','succeeded','custody-origin','{}','{}'),
                ('custody-verify','coordination.check.v1','succeeded','custody-origin','{}','{}'),
                ('custody-tester-artifact','artifact.put.v1','succeeded','custody-origin','{}','{}'),
                ('other-member-artifact','artifact.put.v1','succeeded','custody-origin','{}','{}'),
                ('other-batch-program','coordination.check.v1','succeeded','custody-origin','{}','{}');").unwrap();
        db.execute("INSERT INTO calls(id,tool,state,job,input,result) VALUES('custody-observe','maintenance.observe.v1','succeeded','custody-origin','{}',?1)",
            [json!({"installed_checks":{"recipe":null}}).to_string()]).unwrap();
        db.execute("INSERT INTO calls(id,tool,state,job,input,result) VALUES('custody-program',?1,'succeeded','custody-origin','{}','{}')",[TEST_PROGRAM]).unwrap();
        let recipe=json!({"invocation":"custody-tester-artifact","sha256":"a".repeat(64),"size":123});
        let batch=json!({"id":"custody-batch","request":{"workflow_version":2,"revision":8,"definition":"frozen-route"},
            "members":[{"issue":"custody-member","disposable_verification":"custody-observe",
                "batch_acceptance":{"plan":{"assertions":["notice-preserves-case"]},"program":recipe}}],
            "proof":{"compose":{"id":"custody-compose"},
                "verify":{"id":"custody-verify","result":{"deferred_programs":{"custody-member":{"program":recipe}}}},
                "program_results":{"custody-member":{"id":"custody-program","state":"succeeded","recipe":recipe}}}});
        db.execute("INSERT INTO production_batches(id,request,members,disposable_revision,production_revision,stage,proof)
            VALUES('custody-batch',?1,?2,1,1,'combined-accepting',?3)",
            params![batch["request"].to_string(),batch["members"].to_string(),batch["proof"].to_string()]).unwrap();
        let batch=get_in(&db,"custody-batch").unwrap().unwrap();
        let occurrence=decision_id(&batch,"accept_combined","custody-verify");
        db.execute("INSERT INTO calls(id,tool,state,job,input,result) VALUES(?1,'agent.provision.v1','running','custody-worker','{}','{}')",[&occurrence]).unwrap();
        db.execute("INSERT INTO assignments(invocation,settings) VALUES(?1,'{}')",[&occurrence]).unwrap();
        db.execute("INSERT INTO occurrences(id,issue,parent,definition,dispatcher,worker,request)
            VALUES(?1,'custody-verify',NULL,'frozen-route','custody-flow','scoped-batch-acceptor',?2)",
            params![occurrence,json!({"role":"batch-test-acceptor.flow.v2"}).to_string()]).unwrap();
        for id in ["custody-verify","custody-program","custody-tester-artifact","other-member-artifact","other-batch-program"] {
            assert!(!crate::capabilities::accessible(&db,"custody-worker",id).unwrap(),"premature access: {id}");
        }
        let instructions=json!({"batch":"custody-batch","revision":8,"prior":{"id":"custody-verify"},
            "batch_evidence":batch_evidence(&db,&batch).unwrap()}).to_string();
        assert_eq!(decision_context(&db,&occurrence,"custody-verify","batch-test-acceptor.flow.v2",
            "frozen-route",&instructions,None,None).unwrap(),Some("custody-compose".into()));
        let mut minimal: Value = decode(&instructions).unwrap();
        minimal["stage"] = json!("accept_combined");
        minimal["members"] = json!([{"issue":"custody-member","publication":null,
            "disposable_acceptance":null}]);
        let initial = json!({"job":format!("work-{occurrence}"),"task":"Accept the batch",
            "context":{"section":format!("reviewed/assignment-{occurrence}/catalog"),"revision":1}}).to_string();
        assert_eq!(decision_context(&db,&occurrence,"custody-verify","batch-test-acceptor.flow.v2",
            "frozen-route",&initial,None,Some(&minimal)).unwrap(),Some("custody-compose".into()));
        let mut changed = minimal.clone();
        changed["members"][0]["issue"] = json!("other-member");
        assert!(decision_context(&db,&occurrence,"custody-verify","batch-test-acceptor.flow.v2",
            "frozen-route",&initial,None,Some(&changed)).is_err());
        changed = minimal.clone();
        changed["batch_evidence"]["programs"]["custody-member"]["program"] = json!("altered");
        assert!(decision_context(&db,&occurrence,"custody-verify","batch-test-acceptor.flow.v2",
            "frozen-route",&initial,None,Some(&changed)).is_err());
        // occurrences::dispatch immediately adds this exact prior-receipt handoff
        // after decision_context; this is the ordinary role custody rule, not a grant.
        db.execute("INSERT OR IGNORE INTO occurrence_handoffs VALUES(?1,'custody-verify')",[&occurrence]).unwrap();
        for id in ["custody-verify","custody-program","custody-tester-artifact"] {
            assert!(crate::capabilities::accessible(&db,"custody-worker",id).unwrap(),"missing scoped handoff: {id}");
        }
        for id in ["other-member-artifact","other-batch-program"] {
            assert!(!crate::capabilities::accessible(&db,"custody-worker",id).unwrap(),"unrelated receipt leaked: {id}");
        }
        let count:i64=db.query_row("SELECT count(*) FROM occurrence_handoffs WHERE assignment=?1",[&occurrence],|r|r.get(0)).unwrap();
        decision_context(&db,&occurrence,"custody-verify","batch-test-acceptor.flow.v2","frozen-route",&instructions,None,None).unwrap();
        assert_eq!(db.query_row("SELECT count(*) FROM occurrence_handoffs WHERE assignment=?1",[&occurrence],|r|r.get::<_,i64>(0)).unwrap(),count);
        for id in ["other-member-artifact","other-batch-program"] {
            assert!(!crate::capabilities::accessible(&db,"custody-worker",id).unwrap());
        }
        // A different frozen route cannot obtain the same custody through context replay.
        assert!(decision_context(&db,&occurrence,"custody-verify","batch-test-acceptor.flow.v2","another-route",&instructions,None,None).is_err());
    }

    #[test]
    fn failed_combined_suite_opens_one_pinned_reviewed_successor_on_replay() {
        let mut db=Connection::open_in_memory().unwrap();
        let repository = std::env::temp_dir().join(format!("ascin-repair-source-{}-{}",
            std::process::id(), std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos()));
        std::fs::create_dir(&repository).unwrap();
        for arguments in [
            &["init", "-q", "-b", "main"][..],
            &["-c", "user.name=Fixture", "-c", "user.email=fixture@localhost", "-c",
              "core.hooksPath=/dev/null", "-c", "commit.gpgsign=false", "commit", "-qm", "Fixture", "--allow-empty"][..],
        ] {
            let output = std::process::Command::new("git").arg("-C").arg(&repository)
                .args(arguments).output().unwrap();
            assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
        }
        let pin = crate::git::retain(&repository, "refs/heads/main").unwrap();
        store::initialize(&mut db, repository.to_str().unwrap()).unwrap();
        db.execute("INSERT INTO tools VALUES('flow.start.v1',?1)",
            [json!({"id":"flow.start.v1","description":"fixture managed intake","program":"fixture",
                "args":[],"protocol":"fixture.v1"}).to_string()]).unwrap();
        db.execute_batch("INSERT INTO job_actions VALUES('ascin.maintenance.v1','flow.start.v1','coordination-source','read');
            INSERT INTO jobs(id,receiver,job_type,source_set) VALUES('intake','ascin.coordination','ascin.maintenance.v1','ascin.build-sources.v3');
            INSERT INTO calls(id,tool,state,job,input) VALUES('member','flow.start.v1','succeeded','intake','{}'),
                ('compose','coordination.check.v1','succeeded','intake','{}'),
                ('failed-prepare','coordination.check.v1','failed','intake','{}'),
                ('finding','coordination.check.v1','succeeded','intake','{}');
            INSERT INTO jobs(id,receiver,job_type,source_set,candidate) VALUES('suite-job','ascin.coordination','ascin.maintenance.v1','ascin.build-sources.v3','compose');
            INSERT INTO job_source_commits VALUES('suite-job','coordination-source','aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa');
            INSERT INTO calls(id,tool,state,job,input,detail) VALUES('failed-suite','coordination.check.v1','failed','suite-job','{}','independent combined release suite failed');").unwrap();
        db.execute("UPDATE job_source_commits SET commit_id=? WHERE job='suite-job'",[&pin]).unwrap();
        let mut batch=json!({"id":"failed-batch","request":{"revision":8,"definition":"frozen-route","batch_job":"intake"},
            "members":[{"issue":"member"}],"proof":{"source":pin,
            "compose":{"id":"compose"},"disposable_failure":{"id":"failed-prepare","stage":"prepare"}}});
        db.execute("INSERT INTO production_batches(id,request,members,disposable_revision,production_revision,proof)
            VALUES('failed-batch',?1,?2,1,1,?3)",params![batch["request"].to_string(),batch["members"].to_string(),batch["proof"].to_string()]).unwrap();
        let finding=json!({"action":"repair","operation":"failed-prepare","suite":"failed-suite",
            "role":"Coder","members":["member"],"diagnostics":"Preserve both members; repair the combined regression."});
        assert!(disposable_repair_case(&db,&mut batch,"finding",&finding).unwrap());
        let retained=batch["proof"]["disposable_repair"].clone();
        set(&db,&batch,"rejected","linked repair requires fresh approval").unwrap();
        assert!(disposable_repair_case(&db,&mut batch,"finding",&finding).unwrap());
        assert_eq!(batch["proof"]["disposable_repair"],retained);
        let child=retained["case"].as_str().unwrap();
        assert_eq!(db.query_row("SELECT count(*) FROM calls WHERE id LIKE 'batch-repair-case-%'",[],|r|r.get::<_,i64>(0)).unwrap(),1);
        let instructions=json!({"batch_disposable_repair":retained["context"]}).to_string();
        let (source,refs)=repair_case_context(&db,child,&instructions).unwrap().unwrap();
        assert_eq!(source,"compose");
        assert_eq!(refs,vec!["failed-prepare","failed-suite","finding","compose","member"]);
        assert!(repair_case_context(&db,child,"{}").is_err());
        let crate::jobs::Opening::Open(job)=crate::jobs::open_with_batch_source(&db,"repair-worker",
            &crate::jobs::OpenJob{receiver:"ascin.coordination".into(),job_type:"ascin.case.v1".into(),candidate:Some(source)},None,true).unwrap()
            else {panic!("repair worker source was not admitted")};
        assert_eq!(job.source_commits["coordination-source"],pin);
        db.execute_batch("INSERT INTO participants VALUES('repair-coder','repair-coder-token','tester.v1','ascin.coordination'),
            ('flow-route','repair-dispatch-token','tester.v1','ascin.coordination');
            UPDATE jobs SET owner='repair-coder' WHERE id='repair-worker';
            INSERT INTO calls(id,tool,state,job,input) VALUES('repair-occ','agent.provision.v1','running','repair-worker','{}');
            INSERT INTO assignments(invocation,settings) VALUES('repair-occ','{}');").unwrap();
        db.execute("INSERT INTO occurrences(id,issue,parent,definition,dispatcher,worker,request)
            VALUES('repair-occ',?1,NULL,'child-route','flow-route','repair-coder','{}')",[child]).unwrap();
        assert!(!crate::capabilities::accessible(&db,"repair-worker","failed-suite").unwrap());
        for reference in refs {
            db.execute("INSERT INTO occurrence_handoffs VALUES('repair-occ',?)",[reference]).unwrap();
        }
        for reference in ["failed-prepare","failed-suite","finding","compose","member"] {
            assert!(crate::capabilities::accessible(&db,"repair-worker",reference).unwrap());
        }
        let mut wrong=finding.clone(); wrong["operation"]=json!("uncertain-write");
        assert!(!disposable_repair_case(&db,&mut batch,"finding",&wrong).unwrap());
        wrong=finding.clone(); wrong["members"]=json!(["unrelated-member"]);
        assert!(!disposable_repair_case(&db,&mut batch,"finding",&wrong).unwrap());
        wrong=finding; wrong["suite"]=json!("compose");
        assert!(!disposable_repair_case(&db,&mut batch,"finding",&wrong).unwrap());
        std::fs::remove_dir_all(repository).unwrap();
    }

    #[test]
    fn utility_child_unchanged_wait_does_not_admit_status_calls() {
        let mut db=Connection::open_in_memory().unwrap();
        store::initialize(&mut db,"/workspace").unwrap();
        db.execute_batch("INSERT INTO jobs(id,receiver,job_type,source_set)
            VALUES('utility-job','ascin.coordination','ascin.maintenance.v1','ascin.build-sources.v3');
            INSERT INTO calls(id,tool,state,job,input) VALUES('utility-child','coordination.check.v1','succeeded','utility-job','{}');
            INSERT INTO compact_flow_status VALUES('utility-child','utility-job','waiting','{\"state\":\"waiting\"}',1);").unwrap();
        let tool="utility.not-available.v1";
        let proof=json!({"awaiting_utility":tool,"utility_requests":{(tool):{"case":"utility-child"}}});
        db.execute("INSERT INTO production_batches(id,request,members,disposable_revision,production_revision,proof)
            VALUES('waiting-batch','{}','[]',1,1,?)",[proof.to_string()]).unwrap();
        let before:i64=db.query_row("SELECT count(*) FROM calls",[],|r|r.get(0)).unwrap();
        let mut batch=get_in(&db,"waiting-batch").unwrap().unwrap();
        for _ in 0..100 { progress(&db,std::path::Path::new("."),&mut batch).unwrap(); }
        assert_eq!(get_in(&db,"waiting-batch").unwrap().unwrap()["stage"],"queued");
        assert_eq!(db.query_row("SELECT count(*) FROM calls",[],|r|r.get::<_,i64>(0)).unwrap(),before);
        db.execute("UPDATE compact_flow_status SET revision='blocked',summary='{\"state\":\"blocked\"}'",[]).unwrap();
        progress(&db,std::path::Path::new("."),&mut batch).unwrap();
        let failed=get_in(&db,"waiting-batch").unwrap().unwrap();
        assert_eq!(failed["stage"],"rejected");
        assert_eq!(failed["proof"]["utility_failure"]["status"]["revision"],"blocked");
        assert_eq!(failed["proof"]["utility_failure"]["result"]["state"],"blocked");
        assert_eq!(db.query_row("SELECT count(*) FROM calls",[],|r|r.get::<_,i64>(0)).unwrap(),before);
    }

    #[test]
    fn missing_utility_waits_without_reserving_the_batch_lane() {
        let mut db = Connection::open_in_memory().unwrap();
        store::initialize(&mut db, "/workspace").unwrap();
        let tool = "utility.match-observation.v1";
        let compose = "retained-composition";
        let report = "missing-utility-report";
        let members = json!([{"issue":"callback","batch_acceptance":{"plan":{"assertions":["notice"]}}}]);
        let proof = json!({"compose":{"id":compose},"source":"frozen-tree","awaiting_utility":tool,
            "utility_requests":{(tool):{"report":report,"occurrence":"first-plan","recipe":{"invocation":"partial"}}}});
        db.execute("INSERT INTO production_batches(id,request,members,disposable_revision,production_revision,proof)
                    VALUES('callback-batch','{\"revision\":8}',?1,1,1,?2)",
            params![members.to_string(),proof.to_string()]).unwrap();
        db.execute("INSERT INTO production_batches(id,request,members,disposable_revision,production_revision)
                    VALUES('next-batch','{}','[]',1,1)", []).unwrap();
        assert_eq!(next(&db).unwrap().as_deref(), Some("next-batch"));
        assert!(requested_utility(&json!({"members":members}), &json!({"detail":json!({
            "utility":tool,"issue":"callback","assertion":"notice","purpose":"Compare the saved notice."
        }).to_string()})).is_some());
        assert!(requested_utility(&json!({"members":members}), &json!({"detail":json!({
            "utility":tool,"issue":"callback","assertion":"undeclared","purpose":"Compare the saved notice."
        }).to_string()})).is_none());

        let manifest: Value = serde_json::from_str(include_str!(
            "../utilities/utility.match-observation.v1/definition.json")).unwrap();
        let mut definition = manifest["definition"].clone();
        definition["args"] = json!(["-I",definition["entry"]]);
        definition["protocol"] = json!(crate::revisions::EXECUTION);
        db.execute("INSERT INTO tools VALUES(?1,?2)", params![tool,definition.to_string()]).unwrap();
        db.execute("INSERT INTO calls(id,tool,state) VALUES('utility-publication','tool.publish.v1','succeeded'),
                   ('utility-activation','tool.activate.v1','succeeded')", []).unwrap();
        db.execute("INSERT INTO tool_revisions VALUES('utility-publication',?1,'/workspace','tool-commit','utility-publication')",
            [tool]).unwrap();
        db.execute("INSERT INTO tool_bindings VALUES('ascin.coordination',?1,'utility-publication',1,'utility-activation')",
            [tool]).unwrap();
        assert_eq!(next(&db).unwrap().as_deref(), Some("next-batch"));
        crate::capabilities::register_role(&db, tool.into(), serde_json::from_value(json!({
            "tool":tool,"receiver":"ascin.coordination","purpose":"Check whether observed text matches."
        })).unwrap()).unwrap();
        assert_eq!(next(&db).unwrap().as_deref(), Some("callback-batch"));
        let mut batch = get_in(&db,"callback-batch").unwrap().unwrap();
        progress(&db,std::path::Path::new("."),&mut batch).unwrap();
        let resumed = get_in(&db,"callback-batch").unwrap().unwrap();
        assert_eq!(resumed["stage"],"planning-checks");
        assert_eq!(resumed["request"]["revision"],8);
        assert_eq!(resumed["proof"]["source"],"frozen-tree");
        assert_eq!(resumed["proof"]["utility_requests"][tool]["recipe"]["invocation"],"partial");
        let occurrence = decision_id(&resumed,"plan_checks",compose);
        assert_ne!(occurrence,operation_id("callback-batch","plan_checks",compose));
        let instructions = json!({"batch":"callback-batch"}).to_string();
        assert!(authorized_utility_replan(&db,&occurrence,compose,
            "batch-implementer.flow.v2","first-plan",&instructions).unwrap());
        assert!(!authorized_utility_replan(&db,&occurrence,compose,
            "batch-implementer.flow.v2","other-plan",&instructions).unwrap());
    }

    #[test]
    fn deferred_checks_require_the_reviewed_scenario_and_installed_target() {
        let obligation = json!({"plan":{"assertions":["notice","resume"]},"mediator":{"report":"scope"}});
        let member = json!({"issue":"alpha","batch_acceptance":obligation});
        let target = json!({"commit":"source","generation":12,"artifact_sha256":"installed"});
        let recipe = json!({"invocation":"recipe"});
        let mut check = json!({"passed":true,"batch_acceptance":{"binding":obligation,"target":target,
            "recipe":recipe,"steps":[
                {"id":"notice","passed":true,"receipts":[{"id":"notice-receipt"}]},
                {"id":"resume","passed":true,"receipts":[{"id":"resume-receipt"}]}]}});
        assert!(!has_batch_acceptance_evidence(&member,&json!({"passed":true}),&target,&recipe));
        assert!(has_batch_acceptance_evidence(&member,&check,&target,&recipe));
        assert!(!has_batch_acceptance_evidence(&member,&check,&target,&json!({"invocation":"other"})));
        check["batch_acceptance"]["target"]["generation"] = json!(11);
        assert!(!has_batch_acceptance_evidence(&member,&check,&target,&recipe));
        check["batch_acceptance"]["target"] = target.clone();
        check["batch_acceptance"]["steps"][1]["receipts"] = json!([]);
        assert!(!has_batch_acceptance_evidence(&member,&check,&target,&recipe));
    }

    #[test]
    fn acceptance_return_retires_program_receipts_without_changing_the_candidate() {
        let mut batch = json!({"id":"fixture","proof":{
            "source":"combined","compose":{"id":"compose"},"verify":{"id":"verify-old"},
            "prepare":{"id":"deploy-old"},"program_request":{"member":"alpha"},
            "program_results":{"alpha":{"id":"prior","state":"succeeded"}},
            "program_retries":{"alpha":{"id":"temporary-read-failure"}},
            "utility_returns":{"earlier":{"verify":{"id":"verify-earlier"}}},
        }});
        retain_acceptance_return(&mut batch,"request");
        assert_eq!(batch["proof"]["source"],"combined");
        assert_eq!(batch["proof"]["compose"]["id"],"compose");
        assert!(batch["proof"]["verify"].is_null());
        assert!(batch["proof"]["program_request"].is_null());
        assert!(batch["proof"]["program_results"].is_null());
        assert_eq!(batch["proof"]["utility_returns"]["request"]["program_results"]["alpha"]["id"],"prior");
        assert!(batch["proof"]["utility_returns"]["request"]["utility_returns"].is_null());
        assert_eq!(batch["proof"]["utility_returns"]["earlier"]["verify"]["id"],"verify-earlier");
    }

    #[test]
    fn unavailable_program_capability_replans_once_before_disposable_effects() {
        let db = test_db();
        db.execute("INSERT INTO production_batches(id,request,members,disposable_revision,production_revision)
                    VALUES('fixture','{}','[]',1,2)", []).unwrap();
        let mut batch = get_in(&db,"fixture").unwrap().unwrap();
        batch["request"]["workflow_version"] = json!(4);
        batch["proof"]["source"] = json!("reviewed-source");
        batch["proof"]["compose"]["id"] = json!("composed");
        let first = decision_id(&batch, "plan_checks", "composed");
        let original_readiness = utility_operation_id(&batch, "fixture", "disposable-readiness", "");
        let invalid = json!({"id":"other","state":"failed","detail":"The migration policy changed."});
        assert!(!recover_program_readiness(&db,&mut batch,&invalid).unwrap());

        let receipt = json!({"id":"failed-readiness","state":"failed",
                            "detail":"Program readiness: the required observation is unavailable."});
        assert!(recover_program_readiness(&db,&mut batch,&receipt).unwrap());
        assert_eq!(get_in(&db,"fixture").unwrap().unwrap()["stage"],"planning-checks");
        assert_eq!(batch["proof"]["source"],"reviewed-source");
        assert_eq!(check_plan_parent(&batch), &json!(first));
        assert_ne!(decision_id(&batch, "plan_checks", "composed"), first);
        assert_ne!(utility_operation_id(&batch, "fixture", "disposable-readiness", ""), original_readiness);
        assert!(!recover_program_readiness(&db,&mut batch,&receipt).unwrap());
    }

    #[test]
    fn same_program_retry_requires_a_failed_receiver_classification_for_this_batch() {
        let db = Connection::open_in_memory().unwrap();
        db.execute_batch(r#"CREATE TABLE receiver_attempts(invocation TEXT PRIMARY KEY,outcome TEXT);
            INSERT INTO receiver_attempts VALUES('program', '{"batch":"fixture","program_failure":"disposable-read"}');"#
        ).unwrap();
        let batch = json!({"id":"fixture"});
        let receipt = json!({"id":"program","state":"failed"});
        assert_eq!(program_failure(&db,&batch,&receipt).unwrap().as_deref(),Some("disposable-read"));
        assert!(program_failure(&db,&json!({"id":"other"}),&receipt).unwrap().is_none());
        assert!(program_failure(&db,&batch,&json!({"id":"program","state":"succeeded"})).unwrap().is_none());
        assert!(program_failure(&db,&batch,&json!({"id":"other","state":"failed"})).unwrap().is_none());
    }

    #[test]
    fn deferred_program_uses_reviewed_tester_input_and_holds_until_receipts() {
        let db = Connection::open_in_memory().unwrap();
        let recipe = json!({"invocation":"tester-program","sha256":"a".repeat(64),"size":105});
        let request = json!({"outcome":"blocked","detail":json!({"test_member":"callback","recipe":recipe}).to_string()});
        let batch = json!({"proof":{"verify":{"result":{"deferred_programs":{"callback":{"program":recipe}}}}}});
        assert_eq!(requested_program(&db,&batch,"acceptor",&request).unwrap(),
            Some(("callback".into(),recipe.clone())));
        assert!(!program_evidence(&db,&batch,"acceptor",&request).unwrap());
        let unapproved = json!({"outcome":"blocked",
            "detail":json!({"test_member":"other-case","recipe":recipe}).to_string()});
        assert!(requested_program(&db,&batch,"acceptor",&unapproved).unwrap().is_none());
    }

    #[test]
    fn combined_acceptor_needs_an_inspected_program_receipt_for_this_member_and_build() {
        let db = Connection::open_in_memory().unwrap();
        db.execute_batch("CREATE TABLE calls(id TEXT PRIMARY KEY, tool TEXT, state TEXT, input TEXT, result TEXT);
            CREATE TABLE assignment_calls(assignment TEXT, invocation TEXT);
            INSERT INTO assignment_calls VALUES('acceptor','inspection');
            INSERT INTO calls VALUES('inspection','receipt.inspect.v1','succeeded','{\"invocation\":\"ran\"}',NULL);")
            .unwrap();
        let binding = json!({"plan":{"assertions":["notice"]}});
        let recipe = json!({"invocation":"tester-program","sha256":"a".repeat(64),"size":105});
        let selected = json!({"release":"combined","generation":3,"artifact_sha256":"b".repeat(64)});
        let batch = json!({"id":"batch","request":{"workflow_version":2},"members":[{"issue":"member","batch_acceptance":binding}],"proof":{
            "prepare":{"result":{"selected":selected}}, "verify":{"id":"verified","result":{
                "deferred_programs":{"member":{"program":recipe}}}},
            "program_results":{"member":{"id":"ran","state":"succeeded","recipe":recipe}}}});
        db.execute("INSERT INTO calls VALUES('verified',?1,'succeeded','{}',?2)",
            params![VERIFY,batch["proof"]["verify"]["result"].to_string()]).unwrap();
        let original = json!({"batch":"batch","member":"member","verification":"verified","recipe":recipe});
        let result = json!({"member":"member","verification":"verified","passed":true,"batch_acceptance":{
            "binding":binding,"recipe":recipe,"target":selected,"steps":[{"id":"notice","passed":true,
                "receipts":[{"id":"inbox-operation"},{"id":"utility-operation"}]}]}});
        let report = json!({"evidence":["inspection"]});
        let accepted = || program_evidence(&db,&batch,"acceptor",&report).unwrap();
        assert!(!accepted());
        let save = |input: &Value, evidence: &Value| {
            db.execute("INSERT OR REPLACE INTO calls VALUES('ran',?,'succeeded',?,?)",
                params![TEST_PROGRAM,input.to_string(),evidence.to_string()]).unwrap();
        };
        save(&original,&result);
        assert!(accepted());
        // A saved program result may omit its optional verification pointer, but
        // losing/replacing the actual original native Verify receipt must hold.
        db.execute("DELETE FROM calls WHERE id='verified'",[]).unwrap();
        assert!(!accepted());
        db.execute("INSERT INTO calls VALUES('verified',?1,'succeeded','{}',?2)",
            params![VERIFY,batch["proof"]["verify"]["result"].to_string()]).unwrap();
        for (tool,state) in [("case.check.v1","succeeded"),(VERIFY,"failed")] {
            db.execute("UPDATE calls SET tool=?1,state=?2 WHERE id='verified'",params![tool,state]).unwrap();
            assert!(!accepted());
        }
        db.execute("UPDATE calls SET tool=?1,state='succeeded' WHERE id='verified'",[VERIFY]).unwrap();
        assert!(accepted());
        assert!(!program_evidence(&db,&batch,"other-acceptor",&report).unwrap());
        for (field, value) in [("batch","other-batch"),("member","other-case"),("verification","old-verify")] {
            let mut other = original.clone();
            other[field] = json!(value);
            save(&other,&result);
            assert!(!accepted());
        }
        let mut stale = result.clone();
        stale["batch_acceptance"]["target"]["generation"] = json!(2);
        save(&original,&stale);
        assert!(!accepted());
        let mut missing = result.clone();
        missing["batch_acceptance"]["steps"][0]["receipts"] = json!([{}]);
        save(&original,&missing);
        assert!(!accepted());
    }

    #[test]
    fn two_member_programs_require_each_frozen_recipe_and_receipt_at_verify_and_final_gate() {
        let mut db=Connection::open_in_memory().unwrap();
        store::initialize(&mut db,&std::env::var("CARGO_MANIFEST_DIR").unwrap()).unwrap();
        for tool in [VERIFY,TEST_PROGRAM] {
            db.execute("INSERT OR IGNORE INTO tools VALUES(?1,?2)",params![tool,json!({"id":tool,
                "description":"isolated multi-member fixture","program":"fixture","args":[],"protocol":"fixture.v1"}).to_string()]).unwrap();
        }
        db.execute_batch("INSERT INTO jobs(id,receiver,job_type,source_set) VALUES('multi-job','ascin.coordination','ascin.case.v1','ascin.build-sources.v3');
            INSERT INTO calls(id,tool,state,job,input,result) VALUES
              ('multi-assignment','agent.provision.v1','succeeded','multi-job','{}','{}'),
              ('multi-report','case.report.v1','succeeded','multi-job','{}','{}');
            INSERT INTO assignments(invocation,settings) VALUES('multi-assignment','{}');
            INSERT INTO participants VALUES('multi-fixture-worker','multi-worker-token','tester.v1','ascin.coordination'),('multi-fixture-flow','multi-flow-token','tester.v1','ascin.coordination');").unwrap();
        let selected=json!({"release":"same-candidate","generation":5});
        let mut members=Vec::new();
        let mut bindings=Map::new(); let mut checks=Map::new(); let mut results=Map::new();
        let mut recipes=Map::new(); let mut native=Map::new();
        for issue in ["alpha","beta"] {
            let recipe=json!({"invocation":format!("{issue}-tester-program"),"sha256":if issue=="alpha" {"a".repeat(64)}else{"b".repeat(64)},"size":100});
            let obligation=json!({"program":recipe,"plan":{"assertions":["same-label"]}});
            let binding=json!({"program":recipe,"batch_acceptance":obligation,"program_requirements":[]});
            members.push(json!({"issue":issue,"batch_acceptance":obligation}));
            bindings.insert(issue.into(),binding);
            checks.insert(issue.into(),json!({"passed":true,"deferred":true}));
            results.insert(issue.into(),json!({"id":format!("{issue}-ran"),"state":"succeeded","verification":"multi-verify","recipe":recipe}));
            recipes.insert(issue.into(),recipe.clone());
            native.insert(issue.into(),json!({"batch":"multi","member":issue,"verification":"multi-verify","passed":true,
                "batch_acceptance":{"binding":obligation,"target":selected,"recipe":recipe,
                    "steps":[{"id":"same-label","passed":true,"receipts":[{"id":format!("{issue}-scoped-observation")}]}]}}));
            let inspect=format!("{issue}-inspection");
            db.execute("INSERT INTO calls(id,tool,state,job,input,result) VALUES(?1,'receipt.inspect.v1','succeeded','multi-job',?2,'{}')",
                params![inspect,json!({"invocation":format!("{issue}-ran")}).to_string()]).unwrap();
            db.execute("INSERT INTO assignment_calls(invocation,assignment) VALUES(?1,'multi-assignment')",[inspect]).unwrap();
        }
        let verified=json!({"member_results":checks,"deferred_programs":bindings});
        let batch=json!({"id":"multi","request":{"workflow_version":2},"members":members,"stage":"combined-accepting",
            "proof":{"source":"candidate","prepare":{"result":{"selected":selected}},
                "disposable-readiness":{"result":{"recipes":{"members":bindings}}},
                "verify":{"id":"multi-verify","result":verified},"program_results":results}});
        assert!(verified_member_checks(&db,&batch,&verified));
        for mode in ["missing-deferred","wrong-deferred","extra-deferred","missing-check","wrong-check"] {
            let mut changed=verified.clone();
            match mode {
                "missing-deferred"=>{changed["deferred_programs"].as_object_mut().unwrap().remove("beta");},
                "wrong-deferred"=>changed["deferred_programs"]["beta"]=bindings["alpha"].clone(),
                "extra-deferred"=>changed["deferred_programs"]["other"]=bindings["alpha"].clone(),
                "missing-check"=>{changed["member_results"].as_object_mut().unwrap().remove("beta");},
                _=>changed["member_results"]["beta"]["deferred"]=json!(false),
            }
            assert!(!verified_member_checks(&db,&batch,&changed),"Verify accepted {mode}");
        }
        db.execute("INSERT INTO calls(id,tool,state,job,input,result) VALUES('multi-verify',?1,'succeeded','multi-job','{}',?2)",
            params![VERIFY,verified.to_string()]).unwrap();
        db.execute_batch("INSERT INTO calls(id,tool,state,job,input,result) VALUES('verify-inspection','receipt.inspect.v1','succeeded','multi-job','{\"invocation\":\"multi-verify\"}','{}');
            INSERT INTO assignment_calls VALUES('verify-inspection','multi-assignment');").unwrap();
        let occurrence=decision_id(&batch,"accept_combined","multi-verify");
        // The real progress gate resolves this exact decision, with fixture-provided role completion.
        db.execute("INSERT INTO calls(id,tool,state,job,input,result) VALUES(?1,'agent.provision.v1','succeeded','multi-job','{}','{}')",[&occurrence]).unwrap();
        db.execute("INSERT INTO assignments(invocation,settings) VALUES(?1,'{}')",[&occurrence]).unwrap();
        db.execute("UPDATE assignment_calls SET assignment=?1 WHERE assignment='multi-assignment'",[&occurrence]).unwrap();
        db.execute("INSERT INTO occurrences(id,issue,parent,definition,dispatcher,worker,request,report)
            VALUES(?1,'multi-verify',NULL,'fixture','multi-fixture-flow','multi-fixture-worker',?2,'multi-report')",
            params![occurrence,json!({"role":"batch-test-acceptor.flow.v2"}).to_string()]).unwrap();
        let report=json!({"outcome":"passed","detail":"Both independently scoped programs passed.",
            "evidence":["verify-inspection","alpha-inspection","beta-inspection"]});
        db.execute("UPDATE calls SET result=?1 WHERE id='multi-report'",[report.to_string()]).unwrap();
        db.execute("INSERT INTO production_batches(id,request,members,disposable_revision,production_revision,stage,proof)
            VALUES('multi',?1,?2,1,1,'combined-accepting',?3)",
            params![batch["request"].to_string(),batch["members"].to_string(),batch["proof"].to_string()]).unwrap();
        for mode in ["missing-deferred","all-deferred-missing","wrong-deferred","missing-receipt","swapped-receipt","swapped-recipe","missing-native-result","wrong-native-target","changed-on-replay","missing-original-reference","wrong-original-verify-tool","failed-original-verify","complete","complete-replay"] {
            let mut changed=batch.clone();
            // Reset fixture-only completion notifications before restoring a terminal
            // receipt for another independent corruption case; production never rewrites it.
            db.execute("DELETE FROM packets WHERE job='multi-job'",[]).unwrap();
            db.execute("UPDATE calls SET tool=?1,state='succeeded',result=?2 WHERE id='multi-verify'",
                params![VERIFY,verified.to_string()]).unwrap();
            for issue in ["alpha","beta"] {
                db.execute("INSERT OR REPLACE INTO calls(id,tool,state,job,input,result) VALUES(?1,?2,'succeeded','multi-job',?3,?4)",
                    params![format!("{issue}-ran"),TEST_PROGRAM,json!({"batch":"multi","member":issue,
                        "verification":"multi-verify","recipe":recipes[issue]}).to_string(),native[issue].to_string()]).unwrap();
            }
            match mode {
                "missing-deferred"=>{changed["proof"]["verify"]["result"]["deferred_programs"].as_object_mut().unwrap().remove("beta");},
                "all-deferred-missing"=>{changed["proof"]["verify"]["result"].as_object_mut().unwrap().remove("deferred_programs");},
                "wrong-deferred"=>changed["proof"]["verify"]["result"]["deferred_programs"]["beta"]=bindings["alpha"].clone(),
                "missing-receipt"=>{changed["proof"]["program_results"].as_object_mut().unwrap().remove("beta");},
                "swapped-receipt"=>changed["proof"]["program_results"]["beta"]["id"]=json!("alpha-ran"),
                "swapped-recipe"=>changed["proof"]["program_results"]["beta"]["recipe"]=recipes["alpha"].clone(),
                "missing-native-result"=>{db.execute("UPDATE calls SET result=NULL WHERE id='beta-ran'",[]).unwrap();},
                "wrong-native-target"=>{let mut wrong=native["beta"].clone();wrong["batch_acceptance"]["target"]["generation"]=json!(4);
                    db.execute("UPDATE calls SET result=?1 WHERE id='beta-ran'",[wrong.to_string()]).unwrap();},
                "missing-original-reference"=>{changed["proof"]["verify"]["id"]=json!("deleted-original-receipt");},
                "wrong-original-verify-tool"=>{db.execute("UPDATE calls SET tool='case.check.v1' WHERE id='multi-verify'",[]).unwrap();},
                "failed-original-verify"=>{db.execute("UPDATE calls SET state='failed' WHERE id='multi-verify'",[]).unwrap();},
                "changed-on-replay"=>{let wrong=json!({"batch":"another-batch","member":"beta","verification":"multi-verify","recipe":recipes["beta"]});
                    db.execute("UPDATE calls SET input=?1 WHERE id='beta-ran'",[wrong.to_string()]).unwrap();},
                _=>{},
            }
            set(&db,&changed,"combined-accepting","").unwrap();
            let mut current=get_in(&db,"multi").unwrap().unwrap();
            progress(&db,std::path::Path::new("/unused-isolated-fixture"),&mut current).unwrap();
            let advanced=get_in(&db,"multi").unwrap().unwrap();
            assert_eq!(advanced["stage"],if mode.starts_with("complete") {"publication-readiness"}
                else if mode=="missing-original-reference" {"combined-accepting"}else{"rejected"},"combined gate accepted {mode}");
        }
    }

    #[test]
    fn deferred_coverage_preserves_declarative_late_authored_and_legacy_paths() {
        let obligation=json!({"plan":{"assertions":["notice"]},"program":{"invocation":"optional-tester-program"}});
        let scenario=json!({"scenario":[{"operation":"observe"}],"batch_acceptance":obligation});
        let late=json!({"program":null,"batch_acceptance":obligation,"program_requirements":[]});
        let mut batch=json!({"members":[{"issue":"case","batch_acceptance":obligation}],"proof":{
            "disposable-readiness":{"result":{"recipes":{"members":{"case":scenario}}}}}});
        assert!(deferred_programs_match(&batch,&json!({})));
        assert!(!requires_program_acceptance(&batch));
        batch["proof"]["disposable-readiness"]["result"]["recipes"]["members"]["case"]=late.clone();
        assert!(deferred_programs_match(&batch,&json!({"deferred_programs":{"case":late}})));
        assert!(!deferred_programs_match(&batch,&json!({})));
        assert!(requires_program_acceptance(&batch));
        let legacy_program=json!({"members":[{"issue":"case","batch_acceptance":obligation}]});
        assert!(!deferred_programs_match(&legacy_program,&json!({})));
        assert!(deferred_programs_match(&legacy_program,&json!({"deferred_programs":{"case":{"program":obligation["program"]}}})));
        assert!(deferred_programs_match(&json!({"members":[]}),&json!({})));
        assert!(!requires_program_acceptance(&json!({"members":[]})));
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
    fn tracked_trigger_requires_the_frozen_placement_and_its_dependencies() {
        let db=test_db();
        eligible_issue(&db,"alpha","alpha-review");
        eligible_issue(&db,"beta","beta-review");
        db.execute_batch("INSERT INTO batch_drafts VALUES('draft',2,NULL);
            INSERT INTO batch_placements VALUES('alpha','draft',1,NULL),('beta','draft',2,NULL);
            INSERT INTO batch_member_manifests VALUES('draft',1,'alpha','{\"revision\":1}'),('draft',2,'beta','{\"revision\":1}');
            INSERT INTO batch_units VALUES('parent','beta','second structural change','[\"alpha\"]');").unwrap();
        let request=|issues:&[&str], revision| Trigger { batch_job:Some("draft".into()),
            expected_main:Some("a".repeat(40)),definition:Some("b".repeat(64)),revision:Some(revision),..trigger(issues,7) };
        assert!(admit_in(&db,&Actor::Operator,"attempt",request(&["alpha","beta"],1)).is_err());
        assert!(admit_in(&db,&Actor::Operator,"attempt",request(&["beta","alpha"],2)).is_err());
        let accepted=admit_in(&db,&Actor::Operator,"attempt",request(&["alpha","beta"],2)).unwrap();
        assert_eq!(accepted["request"]["batch_job"],"draft");
        assert_eq!(accepted["request"]["expected_main"],"a".repeat(40));
        assert_eq!(admit_in(&db,&Actor::Operator,"attempt",request(&["alpha","beta"],2)).unwrap(),accepted);
        assert!(admit_in(&db,&Actor::Operator,"another",request(&["alpha","beta"],2)).is_err());
    }

    #[test]
    fn flow_batch_status_uses_caller_access_and_frozen_membership() {
        let db = test_db();
        db.execute(
            "INSERT INTO batch_drafts VALUES ('private-batch',7,'delivery'),('empty-batch',5,NULL)",
            [],
        ).unwrap();
        db.execute(
            "INSERT INTO production_batches(id,request,members,disposable_revision,production_revision,stage,proof,detail)
             VALUES ('delivery',?1,?2,1,2,'accepting',?3,'waiting for acceptance')",
            params![
                json!({"batch_job":"private-batch","revision":7}).to_string(),
                json!([{"issue":"frozen-member","dispatcher":"flow-route"}]).to_string(),
                json!({"production":{"observation":"serving-proof","release":"release-seven",
                    "generation":12}}).to_string(),
            ],
        ).unwrap();
        db.execute_batch(
            "CREATE TABLE assignment_context(assignment TEXT, job TEXT);
             CREATE TABLE retired_call_identities(id TEXT PRIMARY KEY,caller TEXT);
             ALTER TABLE calls ADD COLUMN tool TEXT;
             ALTER TABLE calls ADD COLUMN input TEXT;
             INSERT INTO calls(id,job,state) VALUES ('outside','unrelated-job','running');
             INSERT INTO calls(id,job,state,tool,input,result) VALUES
                ('batch-status','unrelated-job','succeeded','flow.status.v1',
                 '{\"issue\":\"private-batch\"}','{\"kind\":\"batch\"}'),
                ('case-status','unrelated-job','succeeded','flow.status.v1',
                 '{\"issue\":\"case-one\"}','{\"id\":\"case-one\"}');",
        ).unwrap();
        let outside = Actor::Assignment("outside".into());
        assert!(!outside.receipt(&db, "batch-status").unwrap());
        assert!(outside.receipt(&db, "case-status").unwrap());
        let lookup = |job, caller| crate::batch_jobs::flow_status(&db, Some(job), Some(caller)).unwrap();
        assert_eq!(lookup("private-batch", "assignment:outside"), Value::Null);
        assert_eq!(lookup("unknown-batch", "assignment:outside"), Value::Null);
        assert_eq!(lookup("empty-batch", "operator")["draft"]["issues"], json!([]));

        let before = get_in(&db, "delivery").unwrap();
        let status = lookup("private-batch", "operator");
        assert_eq!(status["draft"]["revision"], 7);
        assert_eq!(status["batch"]["members"][0]["issue"], "frozen-member");
        assert_eq!(status["batch"]["detail"], "waiting for acceptance");
        assert_eq!(status["receipts"]["serving-proof"]["state"], "succeeded");
        assert_eq!(status, lookup("private-batch", "operator"));
        assert_eq!(before, get_in(&db, "delivery").unwrap());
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
