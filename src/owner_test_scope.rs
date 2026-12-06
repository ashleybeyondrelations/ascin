//! Authenticated owner responsibility for an unsupported frozen batch criterion.
//! Original member snapshots stay immutable. Decisions are receipts and versioned case records.
use crate::{
    internal,
    participants::{forbidden, Actor},
    store, HttpError, Hub,
};
use axum::http::StatusCode;
use axum::{
    extract::{Path, State},
    Extension, Json,
};
use rusqlite::{params, Connection, OptionalExtension};
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

const POLICY: &str = "restricted/owner-test-policy/";
pub const VIEW: &str = "reviewed/owner-test-exceptions";
fn conflict(s: impl Into<String>) -> HttpError {
    (StatusCode::CONFLICT, s.into())
}
fn hash(v: &Value) -> String {
    format!("{:x}", Sha256::digest(v.to_string().as_bytes()))
}
fn origin_optional(
    db: &Connection,
    issue: &str,
) -> rusqlite::Result<Option<(String, String, String)>> {
    db.query_row("SELECT j.owner,j.source_set,j.id FROM calls c JOIN jobs j ON j.id=c.job WHERE c.id=? AND j.owner IS NOT NULL",
        [issue],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()
}
fn origin(db: &Connection, issue: &str) -> Result<(String, String, String), HttpError> {
    origin_optional(db, issue)
        .map_err(internal)?
        .ok_or_else(|| conflict("case has no authenticated owner binding"))
}

fn raw(db: &Connection, id: &str) -> Result<Value, HttpError> {
    let (request, members, proof, stage): (String, String, String, String) = db
        .query_row(
            "SELECT request,members,proof,stage FROM production_batches WHERE id=?",
            [id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .optional()
        .map_err(internal)?
        .ok_or_else(|| conflict("unknown batch"))?;
    Ok(
        json!({"id":id,"request":serde_json::from_str::<Value>(&request).map_err(internal)?,
        "members":serde_json::from_str::<Value>(&members).map_err(internal)?,
        "proof":serde_json::from_str::<Value>(&proof).map_err(internal)?,"stage":stage}),
    )
}
fn member<'a>(batch: &'a Value, issue: &str) -> Result<&'a Value, HttpError> {
    batch["members"]
        .as_array()
        .and_then(|m| m.iter().find(|m| m["issue"] == issue))
        .ok_or_else(|| conflict("test member is not in frozen batch"))
}
fn owner(
    db: &Connection,
    actor: &Actor,
    issue: &str,
) -> Result<(String, String, String), HttpError> {
    let info = origin(db, issue)?;
    if !matches!(actor,Actor::Participant(id) if *id==info.0) {
        return Err(forbidden());
    }
    if !actor.job(db, &info.2).map_err(internal)? {
        return Err(forbidden());
    }
    Ok(info)
}
fn proposal(
    db: &Connection,
    batch: &Value,
    issue: &str,
    criterion: &str,
) -> Result<Value, HttpError> {
    let m = member(batch, issue)?;
    let assertions = m["batch_acceptance"]["plan"]["assertions"]
        .as_array()
        .ok_or_else(|| conflict("member has no approved test plan"))?;
    if !assertions.iter().any(|v| v == criterion) {
        return Err(conflict("unknown approved criterion"));
    }
    if !matches!(batch["stage"].as_str(), Some("queued" | "planning-checks")) {
        return Err(conflict(
            "scope adjustment requires a quiescent utility/planning hold before staging",
        ));
    }
    if batch["proof"]["prepare"].is_object()
        || batch["proof"]["utility_returns"]
            .as_object()
            .is_some_and(|returns| returns.values().any(|prior| prior["prepare"].is_object()))
    {
        return Err(conflict("test scope change requires pre-staging planning; reconcile an already prepared target before narrowing"));
    }
    let tool = batch["proof"]["awaiting_utility"]
        .as_str()
        .ok_or_else(|| conflict("no unsupported-capability utility hold"))?;
    let dep = &batch["proof"]["utility_requests"][tool];
    if dep["issue"] != issue || dep["assertion"] != criterion {
        return Err(conflict("criterion differs from missing capability"));
    }
    let source = batch["proof"]["source"]
        .as_str()
        .ok_or_else(|| conflict("batch has no frozen composition"))?;
    let (principal, set, _) = origin(db, issue)?;
    let body = json!({"schema":1,"batch":batch["id"],"revision":batch["request"]["revision"],
        "source":source,"member":issue,"criterion":criterion,"owner":principal,"source_set":set,
        "meaning":m["batch_acceptance"]["plan"]["criterion"],
        "meaning_sha256":hash(&json!([criterion,m["batch_acceptance"]["plan"]["criterion"]])),
        "member_sha256":hash(m),"capability":tool,"diagnostic":dep,
        "responsibility":"Owner accepts responsibility for this specific unproven test; it is outside this delivery's system-tested scope."});
    Ok(json!({"proposal":body,"proposal_sha256":hash(&body),"remember_default":false}))
}
#[derive(Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct Approval {
    issue: String,
    criterion: String,
    proposal_sha256: String,
    accept_responsibility: bool,
    reason: String,
    #[serde(default)]
    remember: bool,
}
pub async fn inspect(
    State(h): State<Hub>,
    Extension(actor): Extension<Actor>,
    Path((id, issue, criterion)): Path<(String, String, String)>,
) -> Result<Json<Value>, HttpError> {
    let db = h.db.lock().unwrap();
    let b = raw(&db, &id)?;
    if !matches!(actor, Actor::Operator) {
        owner(&db, &actor, &issue)?;
    }
    proposal(&db, &b, &issue, &criterion).map(Json)
}
// Read current authenticated project policy, never arbitrary file contents.
pub fn policies(db: &Connection, case: &str) -> crate::store::Result<Value> {
    let batch: Option<String> = db
        .query_row(
            "SELECT members FROM production_batches WHERE json_extract(proof,'$.generation.id')=?",
            [case],
            |r| r.get(0),
        )
        .optional()?;
    if let Some(raw) = batch {
        let members: Value = serde_json::from_str(&raw)?;
        let mut views = Vec::new();
        for member in members.as_array().ok_or("invalid frozen batch members")? {
            let issue = member["issue"].as_str().ok_or("missing member case")?;
            views.push(json!({"member":issue,"policy":policies(db,issue)?}));
        }
        return Ok(json!({"section":VIEW,"members":views,"revision_sha256":hash(&json!(views))}));
    }
    let Some((principal, set, _)) = origin_optional(db, case)? else {
        return Ok(
            json!({"section":VIEW,"entries":[],"authority_unavailable":true,
            "reason":"Legacy case has no authenticated owner binding; no remembered exception applies."}),
        );
    };
    let mut q=db.prepare("SELECT content FROM case_record_revisions WHERE section LIKE 'restricted/owner-test-policy/%' AND writer=? ORDER BY rowid")?;
    let mut entries = serde_json::Map::new();
    for item in q.query_map([format!("participant:{principal}")], |r| {
        r.get::<_, String>(0)
    })? {
        let value: Value = serde_json::from_str(&item?)?;
        if value["source_set"] == set {
            entries.insert(
                value["id"].as_str().ok_or("policy has no ID")?.into(),
                value,
            );
        }
    }
    let values = Value::Array(entries.into_values().collect());
    Ok(json!({"source_set":set,"section":VIEW,"revision_sha256":hash(&values),"entries":values}))
}
fn export(db: &Connection, state: &std::path::Path, case: &str) -> crate::store::Result<()> {
    let view = policies(db, case)?;
    let set = view["source_set"].as_str().ok_or("missing source set")?;
    if !crate::capabilities::valid_name(set) {
        return Err("invalid policy source set".into());
    }
    let root = std::env::var_os("ASCIN_HOST_ROOT")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| state.to_path_buf());
    let owner = view["entries"]
        .as_array()
        .and_then(|e| e.first())
        .and_then(|e| e["owner"].as_str())
        .ok_or("empty policy export")?;
    let folder = root
        .join("project-sources")
        .join(set)
        .join(&hash(&json!(owner))[..24]);
    std::fs::create_dir_all(&folder)?;
    let file = folder.join("owner-test-exceptions.json");
    let temp = folder.join(format!(".owner-test-exceptions-{}.tmp", std::process::id()));
    {
        use std::io::Write;
        let mut f = std::fs::File::create(&temp)?;
        serde_json::to_writer_pretty(&mut f, &view)?;
        f.write_all(b"\n")?;
        f.sync_all()?;
    }
    std::fs::rename(temp, &file)?;
    std::fs::File::open(folder)?.sync_all()?;
    Ok(())
}
fn applied(db: &Connection, batch: &Value, entry: &Value) -> Result<bool, HttpError> {
    let Some(id) = entry["receipt"].as_str() else {
        return Ok(false);
    };
    let result:Option<String>=db.query_row("SELECT result FROM calls WHERE id=? AND tool='owner.test-scope.v1' AND state='succeeded' AND caller=?",
        params![id,entry["actor"].as_str()],|r|r.get(0)).optional().map_err(internal)?.flatten();
    let Some(result) = result else {
        return Ok(false);
    };
    let value: Value = serde_json::from_str(&result).map_err(internal)?;
    Ok(value == *entry
        && entry["binding"]["batch"] == batch["id"]
        && entry["binding"]["revision"] == batch["request"]["revision"]
        && entry["binding"]["source"] == batch["proof"]["source"]
        && member(batch, entry["binding"]["member"].as_str().unwrap_or(""))
            .is_ok_and(|m| hash(m) == entry["binding"]["member_sha256"]))
}
/// Apply an effective overlay only in readback. Stored member snapshots and old receipts never change.
pub fn overlay(db: &Connection, batch: &mut Value) -> Result<(), HttpError> {
    let Some(entries) = batch["proof"]["owner_test_exceptions"].as_object() else {
        return Ok(());
    };
    let entries = entries.values().cloned().collect::<Vec<_>>();
    let original = batch.clone();
    for entry in entries {
        if !applied(db, &original, &entry)? {
            return Err(conflict(
                "owner test exception has stale or unauthenticated binding",
            ));
        }
        let issue = entry["binding"]["member"].as_str().unwrap();
        let criterion = &entry["binding"]["criterion"];
        let m = batch["members"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .find(|m| m["issue"] == issue)
            .unwrap();
        crate::production_batch::validate_member_utility_requests(m)
            .map_err(|e| conflict(e.to_string()))?;
        m["batch_acceptance"]["plan"]["assertions"]
            .as_array_mut()
            .unwrap()
            .retain(|v| v != criterion);
        // IndexMut would turn an absent optional field into null. Preserve the
        // frozen representation; only an existing, validated array is projected.
        if let Some(requests) = m.get_mut("batch_acceptance")
            .and_then(|acceptance| acceptance.get_mut("utility_requests"))
            .and_then(Value::as_array_mut) {
            requests.retain(|r| r["assertion"] != *criterion);
        }
        if m["batch_acceptance"]["owner_assumed"].is_null() {
            m["batch_acceptance"]["owner_assumed"] = json!([]);
        }
        m["batch_acceptance"]["owner_assumed"].as_array_mut().unwrap().push(json!({"criterion":criterion,"receipt":entry["receipt"],"status":"owner-assumed-unproven"}));
    }
    batch["frozen_members"] = original["members"].clone();
    batch["effective_scope_sha256"] = json!(hash(&batch["proof"]["owner_test_exceptions"]));
    Ok(())
}
fn store_decision(
    db: &Connection,
    batch: &mut Value,
    id: &str,
    input: &Value,
    binding: &Value,
    actor: &Actor,
    policy: Option<&Value>,
) -> Result<Value, HttpError> {
    crate::validate_id(id)?;
    let issue = binding["member"]
        .as_str()
        .ok_or_else(|| conflict("missing issue"))?;
    let (_, _, job) = origin(db, issue)?;
    // The HTTP owner boundary validated authority. This receipt cannot be issued by a role report.
    match store::admit_as(
        db,
        &Actor::Operator,
        id,
        "owner.test-scope.v1",
        Some(&job),
        input,
    )
    .map_err(internal)?
    {
        store::Admission::Accepted(_) => {}
        _ => return Err(conflict("owner scope receipt admission failed")),
    }
    db.execute(
        "UPDATE calls SET caller=?,state='running' WHERE id=?",
        params![actor.label(), id],
    )
    .map_err(internal)?;
    let timestamp: i64 = db
        .query_row("SELECT unixepoch()", [], |r| r.get(0))
        .map_err(internal)?;
    let entry = json!({"receipt":id,"actor":actor.label(),"binding":binding,"reason":input["reason"],
        "timestamp":timestamp,"status":"owner-assumed-unproven","policy":policy});
    crate::case_records::ensure_case(db, issue).map_err(internal)?;
    let section = format!("restricted/owner-test-exceptions/{id}");
    crate::case_records::put_validated(
        db,
        issue,
        &section,
        0,
        &entry,
        &actor.label(),
        None,
        binding["source"].as_str().unwrap_or(""),
        id,
    )
    .map_err(internal)?;
    crate::revisions::completed(db, id, &entry).map_err(internal)?;
    batch["proof"]["owner_test_exceptions"][id] = entry.clone();
    Ok(entry)
}
// Legacy dependencies omit selections. Present selections must remain a valid
// explicit list; neither null nor an invalid selection is an empty dependency.
fn selected_dependencies_remain(request: &Value, issue: &Value, criterion: &Value) -> Result<bool, HttpError> {
    let Some(dependencies) = request.get("dependencies") else { return Ok(false); };
    let dependencies = dependencies.as_array()
        .ok_or_else(|| conflict("invalid selected utility dependencies"))?;
    if dependencies.is_empty() { return Err(conflict("empty selected utility dependencies")); }
    let mut remaining = false;
    for selection in dependencies {
        let selected_issue = selection["issue"].as_str()
            .ok_or_else(|| conflict("invalid selected utility member"))?;
        let assertions = selection["assertions"].as_array()
            .filter(|ids| !ids.is_empty())
            .ok_or_else(|| conflict("invalid selected utility assertions"))?;
        for assertion in assertions {
            if assertion.as_str().is_none() { return Err(conflict("invalid selected utility assertion")); }
            remaining |= selected_issue != issue.as_str().unwrap_or("") || assertion != criterion;
        }
    }
    Ok(remaining)
}
fn selects_criterion(request: &Value, issue: &Value, criterion: &Value) -> bool {
    request["dependencies"].as_array().into_iter().flatten().any(|selection|
        selection["issue"] == *issue && selection["assertions"].as_array()
            .is_some_and(|ids| ids.contains(criterion)))
}
fn resume(db: &Connection, batch: &mut Value, decision: &str) -> Result<(), HttpError> {
    let tool = batch["proof"]["awaiting_utility"]
        .as_str()
        .ok_or_else(|| conflict("missing utility wait"))?
        .to_owned();
    let dep = batch["proof"]["utility_requests"][&tool].clone();
    // Validate before filtering: a malformed request must not disappear just
    // because its assertion is the one the owner waived.
    crate::production_batch::validate_utility_dependency_selections(batch, &dep)
        .map_err(|e| conflict(e.to_string()))?;
    for (other_tool, request) in batch["proof"]["utility_requests"].as_object().into_iter().flatten() {
        crate::production_batch::validate_utility_dependency_selections(batch, request)
            .map_err(|e| conflict(e.to_string()))?;
        if other_tool != &tool && selects_criterion(request, &dep["issue"], &dep["assertion"]) {
            return Err(conflict("another utility selects this criterion; retain its dependency"));
        }
    }
    for m in batch["members"].as_array().into_iter().flatten() {
        crate::production_batch::validate_member_utility_requests(m)
            .map_err(|e| conflict(e.to_string()))?;
    }
    // One tool can support other criteria or members. Do not retire their dependency.
    if selected_dependencies_remain(&dep, &dep["issue"], &dep["assertion"])? {
        return Err(conflict("utility is shared by remaining selected dependencies; retain its dependency"));
    }
    for m in batch["members"].as_array().into_iter().flatten() {
        for request in m["batch_acceptance"]["utility_requests"]
            .as_array()
            .into_iter()
            .flatten()
        {
            crate::production_batch::validate_utility_dependency_selections(batch, request)
                .map_err(|e| conflict(e.to_string()))?;
            if request["utility"] != tool && selects_criterion(request, &dep["issue"], &dep["assertion"]) {
                return Err(conflict("another utility selects this criterion; retain its dependency"));
            }
            if request["utility"] == tool
                && (request["issue"] != dep["issue"] || request["assertion"] != dep["assertion"]
                    || selected_dependencies_remain(request, &dep["issue"], &dep["assertion"])?)
            {
                return Err(conflict(
                    "utility is shared by a remaining criterion; retain its dependency",
                ));
            }
        }
    }
    let active:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM occurrences o JOIN calls a ON a.id=o.id WHERE o.issue=? AND (a.state NOT IN ('succeeded','failed','cancelled','expired') OR EXISTS(SELECT 1 FROM assignment_calls ac JOIN calls c ON c.id=ac.invocation WHERE ac.assignment=o.id AND c.state NOT IN ('succeeded','failed','cancelled','expired'))))",
        [dep["case"].as_str().unwrap_or("")],|r|r.get(0)).map_err(internal)?;
    if active {
        return Err(conflict(
            "utility child has unfinished effects; reconcile before narrowing scope",
        ));
    }
    // Never cancel the child's shared originating job. Retain its exact source and history.
    let parent = dep["occurrence"].clone();
    batch["proof"]["owner_deferred_utilities"][&tool] = dep;
    batch["proof"]["utility_requests"]
        .as_object_mut()
        .unwrap()
        .remove(&tool);
    batch["proof"]
        .as_object_mut()
        .unwrap()
        .remove("awaiting_utility");
    // Replan follows the blocked planner, not the composition receipt. Member
    // dependencies discovered before any planner have no predecessor.
    batch["proof"]["check_plan_replan"] = json!({"epoch":decision,"parent":parent});
    batch["proof"]["test_scope_epoch"] = json!(decision);
    db.execute("UPDATE production_batches SET stage='planning-checks',detail='Owner narrowed one unsupported test; independent plan review remains required',proof=? WHERE id=?",
        params![batch["proof"].to_string(),batch["id"].as_str()]).map_err(internal)?;
    Ok(())
}
pub async fn approve(
    State(h): State<Hub>,
    Extension(actor): Extension<Actor>,
    Path((batch, id)): Path<(String, String)>,
    Json(input): Json<Approval>,
) -> Result<Json<Value>, HttpError> {
    let mut db = h.db.lock().unwrap();
    let tx = db.transaction().map_err(internal)?;
    crate::bridges::writable(&tx)?;
    let mut b = raw(&tx, &batch)?;
    let (principal, set, _) = owner(&tx, &actor, &input.issue)?;
    let payload = serde_json::to_value(&input).map_err(internal)?;
    if let Some(existing) = store::receipt(&tx, &id).map_err(internal)? {
        let prior: String = tx
            .query_row("SELECT input FROM calls WHERE id=?", [&id], |r| r.get(0))
            .map_err(internal)?;
        if existing.tool != "owner.test-scope.v1"
            || existing.result.as_ref().is_none_or(|entry| entry["binding"]["batch"] != batch)
            || existing.caller != Some(actor.label())
            || prior != payload.to_string()
        {
            return Err(conflict("decision ID is already bound to different inputs"));
        }
        let warning = if input.remember {
            export(&tx, &h.state, &input.issue)
                .err()
                .map(|e| e.to_string())
        } else {
            None
        };
        return Ok(Json(
            json!({"decision":existing.result.unwrap_or(Value::Null),"policy_file_warning":warning}),
        ));
    }
    if !input.accept_responsibility || input.reason.trim().is_empty() || input.reason.len() > 2048 {
        return Err(conflict(
            "explicit responsibility and a bounded reason are required",
        ));
    }
    let proposed = proposal(&tx, &b, &input.issue, &input.criterion)?;
    if proposed["proposal_sha256"] != input.proposal_sha256 {
        return Err(conflict(
            "scope proposal changed; inspect exact current proposal",
        ));
    }
    if let Some(entries) = b["proof"]["owner_test_exceptions"].as_object_mut() {
        let older = entries
            .iter()
            .filter(|(_, e)| {
                e["binding"]["member"] == input.issue
                    && e["binding"]["criterion"] == input.criterion
            })
            .map(|(key, e)| (key.clone(), e.clone()))
            .collect::<Vec<_>>();
        for (key, entry) in older {
            if applied(&tx, &b, &entry)? {
                return Err(conflict("criterion already has a current owner decision"));
            }
            b["proof"]["superseded_owner_test_exceptions"][&key] = entry;
            b["proof"]["owner_test_exceptions"]
                .as_object_mut()
                .unwrap()
                .remove(&key);
        }
    }
    let binding = &proposed["proposal"];
    let entry = store_decision(&tx, &mut b, &id, &payload, binding, &actor, None)?;
    if input.remember {
        let policy = json!({"schema":1,"id":id,"owner":principal,"source_set":set,"criterion":input.criterion,
            "meaning_sha256":binding["meaning_sha256"],"meaning":binding["meaning"],"reason":input.reason,
            "responsibility":binding["responsibility"],"decision":id,"timestamp":entry["timestamp"],"revoked":false});
        crate::case_records::put_validated(
            &tx,
            &input.issue,
            &format!("{POLICY}{id}"),
            0,
            &policy,
            &actor.label(),
            None,
            binding["source"].as_str().unwrap(),
            &id,
        )
        .map_err(internal)?;
    }
    resume(&tx, &mut b, &id)?;
    tx.commit().map_err(internal)?;
    let warning = if input.remember {
        export(&db, &h.state, &input.issue)
            .err()
            .map(|e| e.to_string())
    } else {
        None
    };
    Ok(Json(
        json!({"decision":entry,"policy_file_warning":warning}),
    ))
}

/// A remembered policy is authorization only when backed by the original owner receipt.
fn policy_valid(db: &Connection, policy: &Value) -> Result<bool, HttpError> {
    let Some(id) = policy["decision"].as_str() else {
        return Ok(false);
    };
    let raw:Option<(String,String,String)>=db.query_row("SELECT caller,result,input FROM calls WHERE id=? AND tool='owner.test-scope.v1' AND state='succeeded'",[id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional().map_err(internal)?;
    let Some((actor, raw, input)) = raw else {
        return Ok(false);
    };
    let original: Value = serde_json::from_str(&raw).map_err(internal)?;
    let expected = format!("participant:{}", policy["owner"].as_str().unwrap_or(""));
    let input: Value = serde_json::from_str(&input).map_err(internal)?;
    Ok(input["remember"] == true
        && input["accept_responsibility"] == true
        && policy["id"] == policy["decision"]
        && policy["revoked"] == false
        && actor == expected
        && original["actor"] == actor
        && original["binding"]["meaning_sha256"] == policy["meaning_sha256"]
        && original["binding"]["source_set"] == policy["source_set"]
        && original["binding"]["criterion"] == policy["criterion"])
}
pub fn apply_remembered(db: &Connection, batch: &mut Value) -> Result<bool, HttpError> {
    let Some(tool) = batch["proof"]["awaiting_utility"].as_str() else {
        return Ok(false);
    };
    let dep = &batch["proof"]["utility_requests"][tool];
    let Some(issue) = dep["issue"].as_str() else {
        return Ok(false);
    };
    let Some(criterion) = dep["assertion"].as_str() else {
        return Ok(false);
    };
    if origin_optional(db, issue).map_err(internal)?.is_none() {
        return Ok(false);
    }
    let original = raw(db, batch["id"].as_str().unwrap())?;
    let proposed = proposal(db, &original, issue, criterion)?;
    let view = policies(db, issue).map_err(internal)?;
    for policy in view["entries"].as_array().into_iter().flatten() {
        if policy["criterion"] != criterion
            || policy["meaning_sha256"] != proposed["proposal"]["meaning_sha256"]
            || !policy_valid(db, policy)?
        {
            continue;
        }
        let id = format!(
            "owner-policy-apply-{}",
            &hash(&json!([
                batch["id"],
                policy["id"],
                proposed["proposal_sha256"]
            ]))[..40]
        );
        let payload = json!({"policy":policy["id"],"proposal_sha256":proposed["proposal_sha256"],"reason":policy["reason"]});
        store_decision(
            db,
            batch,
            &id,
            &payload,
            &proposed["proposal"],
            &Actor::Participant("flow-route".into()),
            Some(policy),
        )?;
        resume(db, batch, &id)?;
        return Ok(true);
    }
    Ok(false)
}
#[derive(Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct Revocation {
    request: String,
    reason: String,
}
pub async fn revoke(
    State(h): State<Hub>,
    Extension(actor): Extension<Actor>,
    Path((issue, id)): Path<(String, String)>,
    Json(input): Json<Revocation>,
) -> Result<Json<Value>, HttpError> {
    let mut db = h.db.lock().unwrap();
    let tx = db.transaction().map_err(internal)?;
    crate::bridges::writable(&tx)?;
    owner(&tx, &actor, &issue)?;
    crate::validate_id(&input.request)?;
    if input.reason.trim().is_empty() || input.reason.len() > 2048 {
        return Err(conflict("a bounded revocation reason is required"));
    }
    let section = format!("{POLICY}{id}");
    let (revision,raw):(u64,String)=tx.query_row("SELECT revision,content FROM case_record_revisions WHERE case_id=? AND section=? AND writer=? ORDER BY revision DESC LIMIT 1",params![issue,section,actor.label()],|r|Ok((r.get(0)?,r.get(1)?))).optional().map_err(internal)?.ok_or_else(forbidden)?;
    let mut policy: Value = serde_json::from_str(&raw).map_err(internal)?;
    if policy["revoked"] == true {
        let warning = export(&tx, &h.state, &issue).err().map(|e| e.to_string());
        return Ok(Json(json!({"policy":policy,"policy_file_warning":warning})));
    }
    let payload = serde_json::to_value(&input).map_err(internal)?;
    match store::admit_as(
        &tx,
        &Actor::Operator,
        &input.request,
        "owner.test-scope.v1",
        Some(&origin(&tx, &issue)?.2),
        &payload,
    )
    .map_err(internal)?
    {
        store::Admission::Accepted(_) => {}
        _ => return Err(conflict("revocation admission failed")),
    }
    tx.execute(
        "UPDATE calls SET caller=?,state='running' WHERE id=?",
        params![actor.label(), input.request],
    )
    .map_err(internal)?;
    policy["revoked"] = json!(true);
    policy["revocation"] =
        json!({"receipt":input.request,"reason":input.reason,"actor":actor.label()});
    crate::case_records::put_validated(
        &tx,
        &issue,
        &section,
        revision,
        &policy,
        &actor.label(),
        None,
        "",
        &input.request,
    )
    .map_err(internal)?;
    crate::revisions::completed(&tx, &input.request, &policy).map_err(internal)?;
    tx.commit().map_err(internal)?;
    let warning = export(&db, &h.state, &issue).err().map(|e| e.to_string());
    Ok(Json(json!({"policy":policy,"policy_file_warning":warning})))
}

/// Discover the parent's current exact owner proposal from the admitted utility child.
pub fn mediator_proposal(db: &Connection, case: &str) -> crate::store::Result<Value> {
    let mut q=db.prepare("SELECT b.id FROM production_batches b,json_each(b.proof,'$.utility_requests') d WHERE json_extract(d.value,'$.case')=? AND json_extract(b.proof,'$.awaiting_utility')=d.key AND b.stage='queued'")?;
    let ids = q
        .query_map([case], |r| r.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let [id] = ids.as_slice() else {
        return Ok(
            json!({"available":false,"reason":"No unique current unsupported-test parent hold."}),
        );
    };
    let b = raw(db, id).map_err(|e| e.1)?;
    let tool = b["proof"]["awaiting_utility"]
        .as_str()
        .ok_or("missing utility hold")?;
    let dep = &b["proof"]["utility_requests"][tool];
    let mut proposed = proposal(
        db,
        &b,
        dep["issue"].as_str().ok_or("missing member")?,
        dep["assertion"].as_str().ok_or("missing criterion")?,
    )
    .map_err(|e| e.1)?;
    proposed["owner_endpoint"] = json!(format!(
        "/production-batches/{id}/test-scope/{{decision-id}}"
    ));
    proposed["instruction"]=json!("Offer this exact proposal to the authenticated owner. Acceptance requires explicit responsibility and reason; remember is false unless the owner asks. No agent may approve it. Existing matching remembered policies are applied by Core.");
    Ok(proposed)
}
/// Recover the materialized policy files from their authoritative records after dataset selection.
pub fn refresh_exports(db: &Connection, state: &std::path::Path) -> crate::store::Result<()> {
    let mut q=db.prepare("SELECT DISTINCT case_id FROM case_record_revisions WHERE section LIKE 'restricted/owner-test-policy/%'")?;
    for case in q.query_map([], |r| r.get::<_, String>(0))? {
        export(db, state, &case?)?;
    }
    Ok(())
}
