//! Guarded dispatch and evidence custody. The external client owns route policy.
use crate::{
    internal,
    jobs::{self, OpenJob, Opening},
    participants::{forbidden, Actor},
    store, HttpError, Hub,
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
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Mutex,
};

const OWNER_ANSWER_MAX_BYTES: usize = 4096;

fn conflict(msg: &str) -> HttpError {
    (StatusCode::CONFLICT, msg.into())
}
fn required_references(db: &Connection, assignment: &str, job: &str, instructions: &str) -> Result<(), HttpError> {
    let instructions: Value = serde_json::from_str(instructions).unwrap_or(Value::Null);
    if let Some(references) = instructions.get("required_references") {
        let references = references.as_array()
            .ok_or_else(|| conflict("required_references must be an array of receipt IDs"))?;
        if references.len() > 64 {
            return Err(conflict("too many required references"));
        }
        for reference in references {
            let reference = reference.as_str()
                .ok_or_else(|| conflict("required reference must be a receipt ID"))?;
            let readable: bool = db.query_row(
                "SELECT EXISTS(SELECT 1 FROM calls c WHERE c.id=?2
                 AND (c.job=?3 OR EXISTS(SELECT 1 FROM occurrence_handoffs h
                     WHERE h.assignment=?1 AND h.invocation=c.id)))",
                params![assignment, reference, job], |row| row.get(0)).map_err(internal)?;
            if !readable {
                return Err(conflict(&format!("required reference unreadable: {reference}")));
            }
        }
    }
    Ok(())
}

fn writable(db: &Connection) -> Result<(), HttpError> {
    if crate::rollout::paused(db).map_err(internal)? {
        Err(crate::draining())
    } else {
        Ok(())
    }
}

pub async fn origin(
    State(h): State<Hub>,
    Path((p, r, t)): Path<(String, String, String)>,
) -> Result<StatusCode, HttpError> {
    let db = h.db.lock().unwrap();
    writable(&db)?;
    db.execute(
        "INSERT INTO dispatch_origins VALUES(?,?,?) ON CONFLICT DO NOTHING",
        params![p, r, t],
    )
    .map_err(internal)?;
    Ok(StatusCode::NO_CONTENT)
}
pub async fn remove_origin(
    State(h): State<Hub>,
    Path((p, r, t)): Path<(String, String, String)>,
) -> Result<StatusCode, HttpError> {
    let db = h.db.lock().unwrap();
    writable(&db)?;
    db.execute(
        "DELETE FROM dispatch_origins WHERE dispatcher=? AND receiver=? AND tool=?",
        params![p, r, t],
    )
    .map_err(internal)?;
    Ok(StatusCode::NO_CONTENT)
}
pub async fn permit(
    State(h): State<Hub>,
    Path((p, w)): Path<(String, String)>,
) -> Result<StatusCode, HttpError> {
    let db = h.db.lock().unwrap();
    writable(&db)?;
    db.execute("INSERT INTO dispatch_grants VALUES(?,?,1) ON CONFLICT(dispatcher,worker) DO UPDATE SET active=1",params![p,w]).map_err(internal)?;
    Ok(StatusCode::NO_CONTENT)
}
pub async fn revoke(
    State(h): State<Hub>,
    Path((p, w)): Path<(String, String)>,
) -> Result<StatusCode, HttpError> {
    let db = h.db.lock().unwrap();
    writable(&db)?;
    db.execute(
        "UPDATE dispatch_grants SET active=0 WHERE dispatcher=? AND worker=?",
        params![p, w],
    )
    .map_err(internal)?;
    Ok(StatusCode::NO_CONTENT)
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Start {
    issue: String,
    parent: Option<String>,
    definition: String,
    worker: String,
    role: String,
    brief_revision: Option<String>,
    instructions: String,
    handoff_overflow: Option<Value>,
    individual_context: Option<Value>,
    review_approval: Option<ReviewApproval>,
    test_evidence: Option<TestEvidence>,
    deployment_failure: Option<String>,
    halted_occurrence: Option<String>,
    #[serde(default)]
    evidence: Vec<String>,
    #[serde(default)]
    required_grants: Vec<RequiredGrant>,
    #[serde(default)]
    mediate_blocked: bool,
    #[serde(default)]
    repeat_blockers: bool,
    recovery_of: Option<String>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TestEvidence {
    baseline: Option<String>,
    patch: Option<String>,
    recipe: Option<String>,
    #[serde(default)]
    approval_chain: Vec<String>,
    routing_contract: Option<Value>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RequiredGrant {
    tool: String,
    input: Value,
}
const MEDIATOR_ROLE: &str = "mediator.flow.v1";

#[derive(Debug, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct Blocker {
    operation: String,
    prerequisite: String,
    recovery: String,
}

fn blocker(report: &Value) -> Option<Blocker> {
    if !matches!(report["outcome"].as_str(), Some("failed" | "blocked")) {
        return None;
    }
    let detail: Value = serde_json::from_str(report["detail"].as_str()?).ok()?;
    let blocker: Blocker = serde_json::from_value(detail.get("blocker")?.clone()).ok()?;
    for key in [&blocker.operation, &blocker.prerequisite, &blocker.recovery] {
        if key.is_empty() || key.len() > 128 || !key.bytes().all(|b|
            b.is_ascii_lowercase() || b.is_ascii_digit() || b".-_:/".contains(&b)) {
            return None;
        }
    }
    Some(blocker)
}

fn repeated_blocker(db: &Connection, id: &str, current: &Value) -> rusqlite::Result<Option<Value>> {
    let Some(key) = blocker(&current["report"]) else { return Ok(None) };
    let previous: Option<(String, String, bool)> = db.query_row(
        "WITH current AS (SELECT * FROM (SELECT rowid AS position,* FROM occurrences) WHERE id=?1),
         previous AS (
           SELECT o.rowid AS position,o.report,r.result,c.position AS current_position,c.issue,c.definition,c.dispatcher
           FROM current c JOIN occurrences o ON o.issue=c.issue AND o.dispatcher=c.dispatcher
           JOIN calls r ON r.id=o.report AND r.state='succeeded'
           JOIN calls a ON a.id=o.id AND a.state='succeeded'
           WHERE o.rowid<c.position AND o.definition=c.definition
             AND json_extract(o.request,'$.role')=json_extract(c.request,'$.role')
             AND o.report<>c.report
             AND o.rowid>coalesce((
               SELECT max(done.rowid) FROM occurrences done JOIN continuations n ON n.parent=done.id
               WHERE done.issue=c.issue AND done.dispatcher=c.dispatcher AND done.rowid<c.position),0)
           ORDER BY o.rowid DESC LIMIT 1)
         SELECT p.report,p.result,EXISTS(
           SELECT 1 FROM occurrences work JOIN calls a ON a.id=work.id AND a.state='succeeded'
           JOIN calls r ON r.id=work.report AND r.state='succeeded'
           WHERE work.issue=p.issue AND work.definition=p.definition AND work.dispatcher=p.dispatcher
             AND work.rowid>p.position AND work.rowid<p.current_position
             AND json_extract(work.request,'$.recovery_of')=p.report
             AND json_extract(r.result,'$.outcome') IN ('passed','failed'))
         FROM previous p",
        [id], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    ).optional()?;
    if let Some((first, raw, true)) = previous {
        if blocker(&serde_json::from_str(&raw).unwrap_or(Value::Null)).as_ref() == Some(&key) {
            return Ok(Some(json!({"previous_report":first,"report":current["report_id"],
                "operation":key.operation,"prerequisite":key.prerequisite,"recovery":key.recovery})));
        }
    }
    Ok(None)
}

// The dispatcher validates and presents the proposal. Core authenticates the
// answer and binds it to the immutable report and occurrence at this position.
fn scope_change_binding(occurrence: &Value) -> Option<Value> {
    if occurrence["role"] != MEDIATOR_ROLE
        || occurrence["report"]["outcome"] != "passed"
        || !occurrence["report_only_halt"].is_null()
    {
        return None;
    }
    let detail = occurrence["report"]["detail"].as_str()?;
    let registered = occurrence["exports"].as_array().and_then(|exports| exports.iter().rev()
        .find(|entry| entry["tool"]=="case.route.v1")).map(|entry| entry["result"]["proposal"].clone());
    let proposal: Value = registered.clone().or_else(|| serde_json::from_str(detail).ok())?;
    let fields = proposal.as_object()?;
    if (registered.is_none() && proposal["action"] != "scope_change")
        || !(fields.contains_key("revised_criteria") || fields.contains_key("outstanding_checks") || fields.contains_key("regression_replacement"))
    {
        return None;
    }
    Some(json!({
        "issue": occurrence["issue"],
        "gate": occurrence["id"],
        "definition": occurrence["definition"],
        "report": occurrence["report_id"],
        "proposal_sha256": format!("{:x}", Sha256::digest(registered.as_ref().map(Value::to_string).as_deref().unwrap_or(detail).as_bytes())),
    }))
}

fn scope_change_answer(answer: &str, mut binding: Value) -> bool {
    let Ok(decision) = serde_json::from_str::<Value>(answer) else {
        return false;
    };
    if !matches!(
        decision["choice"].as_str(),
        Some("approve" | "request_revision" | "cancel")
    ) {
        return false;
    }
    binding["choice"] = decision["choice"].clone();
    decision == binding
}

fn status(db: &Connection, id: &str) -> rusqlite::Result<Option<Value>> {
    let row:Option<(String, bool, bool)>=db.query_row("SELECT json_object('id',o.id,'issue',o.issue,'parent',o.parent,'definition',o.definition,
        'dispatcher',o.dispatcher,'worker',o.worker,'job',c.job,'state',c.state,'detail',c.detail,'report_id',o.report,
        'role',json_extract(o.request,'$.role'),'brief_revision',coalesce(json_extract(o.request,'$.brief_revision'),json_extract(o.request,'$.role')),
        'report_only_halt',json_extract(o.request,'$.halted_occurrence'),
        'worker_session',json((SELECT json_extract(a.settings,'$.worker') FROM assignments a WHERE a.invocation=o.id)),
        'origin_job',(SELECT job FROM calls WHERE id=o.issue),'continuation',(SELECT answer FROM continuations WHERE parent=o.id),
        'exports',json((SELECT json_group_array(json_object('id',e.id,'tool',e.tool,'result',json(e.result))) FROM calls e
        JOIN json_each(r.result,'$.evidence') ref ON e.id=ref.value WHERE c.state='succeeded')),
        'report',CASE WHEN c.state='succeeded' THEN json(r.result) END)
        ,coalesce(json_extract(o.request,'$.mediate_blocked')=1
            AND json_extract(o.request,'$.role')<>?2,0),
        coalesce(json_extract(o.request,'$.repeat_blockers')=1,0)
        FROM occurrences o JOIN calls c ON c.id=o.id LEFT JOIN calls r ON r.id=o.report WHERE o.id=?1",
        params![id,MEDIATOR_ROLE],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?;
    let Some((row, mediate_blocked, use_repetition)) = row else {
        return Ok(None);
    };
    let mut value: Value = serde_json::from_str(&row).expect("SQLite generated JSON");
    if let Some(pin)=crate::case_manifest::handoff_pin(db,id)? {value["case_handoff"]=pin;}
    if db.query_row(
        "SELECT EXISTS(SELECT 1 FROM cancelled_jobs WHERE job=?1)",
        [value["origin_job"].as_str()], |row| row.get::<_, bool>(0),
    )? {
        value["case_cancelled"] = json!(true);
    }
    let pauses: String = db.query_row(
        "SELECT json_group_array(json(snapshot)) FROM (
             SELECT json_set(snapshot,'$.id',id) AS snapshot FROM allowance_pauses
             WHERE assignment=? ORDER BY rowid)",
        [id], |row| row.get(0),
    )?;
    if pauses != "[]" {
        value["allowance_pauses"] = serde_json::from_str(&pauses).expect("SQLite generated JSON");
    }
    if value["state"] == "allowance-paused" && crate::allowances::cancelled(db, id)? {
        value["state"] = json!("cancelled");
        value["detail"] = json!("Assignment cancelled while paused for an allowance");
    }
    if value["state"] == "failed" {
        let mut evidence = db.prepare(
            "SELECT c.id,c.tool FROM assignment_calls a JOIN calls c ON c.id=a.invocation
             WHERE a.assignment=?1 AND c.state='succeeded' ORDER BY c.rowid DESC LIMIT 64",
        )?;
        let evidence = evidence.query_map([id], |row| {
            Ok(json!({"id":row.get::<_,String>(0)?,"tool":row.get::<_,String>(1)?}))
        })?.collect::<rusqlite::Result<Vec<_>>>()?;
        value["halt"] = json!({"receipt":id,"evidence":evidence});
    }
    let outcome = value["report"]["outcome"].as_str();
    let (failures, compile_failed): (i64, bool) = if use_repetition {
        (0, false)
    } else {
        db.query_row(
        "WITH rework AS (
            SELECT o.id,o.rowid,json_extract(r.result,'$.outcome')='failed' AS report_failed,
                EXISTS(SELECT 1 FROM json_each(r.result,'$.evidence') e
                    JOIN jobs j ON j.candidate=e.value AND j.job_type='ascin.preflight.v1'
                    JOIN calls c ON c.job=j.id AND c.tool IN ('coordination.compile.v1','coordination.preflight-build.v1')
                    WHERE c.caller='participant:'||j.owner AND c.state='succeeded' AND json_extract(c.result,'$.passed')=0) AS compile_failed
            FROM occurrences o JOIN calls r ON r.id=o.report WHERE o.issue=?1
            AND o.rowid <= (SELECT rowid FROM occurrences WHERE id=?2)
        ) SELECT (SELECT count(*) FROM rework
            WHERE (report_failed OR compile_failed) AND rowid>coalesce((
                SELECT max(p.rowid) FROM continuations a JOIN rework p ON p.id=a.parent),0)),
            coalesce((SELECT compile_failed FROM rework WHERE id=?2),0)",
        params![value["issue"].as_str(), id], |r| Ok((r.get(0)?, r.get(1)?)),
        )?
    };
    let repeat = if use_repetition {
        repeated_blocker(db, id, &value)?
    } else {
        None
    };
    let mut awaiting_mediator = mediate_blocked && outcome == Some("blocked") && repeat.is_none();
    let mut awaiting_owner = value["case_cancelled"] != true && value["continuation"].is_null()
        && (repeat.is_some() || (matches!(outcome, Some("clarification" | "blocked")) && !awaiting_mediator)
            || ((outcome == Some("failed") || compile_failed) && failures >= 2));
    if let Some(repeat) = repeat {
        let question = format!(
            "The same blocker returned. Operation: {}. Prerequisite: {}. Correction already attempted: {}. Decide whether to continue and what should change.",
            repeat["operation"].as_str().unwrap_or_default(),
            repeat["prerequisite"].as_str().unwrap_or_default(),
            repeat["recovery"].as_str().unwrap_or_default());
        value["scope_gate"] = json!({"question":question,"role":value["role"],
            "decisions":[{"type":"string","non_blank":true,"max_bytes":OWNER_ANSWER_MAX_BYTES}]});
        value["repeated_blocker"] = repeat;
    } else if awaiting_owner && (outcome == Some("clarification") || !value["report_only_halt"].is_null()) {
        let question = value["report"]["detail"].clone();
        let role = value["role"].clone();
        value["scope_gate"] = json!({
            "question": question,
            "role": role,
            "decisions": [{"type":"string","non_blank":true,"max_bytes":OWNER_ANSWER_MAX_BYTES}],
        });
    }
    if let Some(gate) = crate::production_batch::planning_gate(db,&value)
        .map_err(|e| rusqlite::Error::InvalidParameterName(format!("planning gate: {}",e.1)))?
    {
        awaiting_mediator = gate["mediator"] != true && value["case_cancelled"] != true;
        awaiting_owner = gate["owner"] == true && value["case_cancelled"] != true
            && value["continuation"].is_null();
        value.as_object_mut().unwrap().remove("scope_gate");
        value.as_object_mut().unwrap().remove("repeated_blocker");
        value["planning_gate"] = gate.clone();
        if awaiting_owner {
            value["scope_gate"] = json!({"question":"Resolve the retained batch planning interpretation or authority limit. Submit the exact binding, blocked_report, action retry-planning, and bounded correction.",
                "role":value["role"],"binding":gate["binding"],"blocked_report":gate["blocked_report"],
                "decisions":[{"type":"string","non_blank":true,"max_bytes":OWNER_ANSWER_MAX_BYTES}]});
        }
    }
    value["awaiting_owner"] = json!(awaiting_owner);
    value["awaiting_mediator"] = json!(awaiting_mediator);
    Ok(Some(value))
}
pub async fn get(
    State(h): State<Hub>,
    Extension(actor): Extension<Actor>,
    Path(id): Path<String>,
) -> Result<Json<Value>, HttpError> {
    let db = h.db.lock().unwrap();
    let v = status(&db, &id).map_err(internal)?.ok_or_else(forbidden)?;
    if !matches!(actor, Actor::Operator)
        && !matches!(actor,Actor::Participant(ref p) if v["dispatcher"]==*p || v["worker"]==*p)
        && !actor
            .job(&db, v["origin_job"].as_str().unwrap())
            .map_err(internal)?
    {
        return Err(forbidden());
    }
    Ok(Json(v))
}
pub async fn resume(
    State(h): State<Hub>,
    Extension(actor): Extension<Actor>,
    Path(id): Path<String>,
    Json(answer): Json<String>,
) -> Result<StatusCode, HttpError> {
    let db = h.db.lock().unwrap();
    writable(&db)?;
    if answer.trim().is_empty() || answer.len() > OWNER_ANSWER_MAX_BYTES {
        return Err(conflict("expected a bounded owner decision"));
    }
    let job: String = db
        .query_row(
            "SELECT c.job FROM occurrences o JOIN calls c ON c.id=o.issue WHERE o.id=?",
            [&id],
            |r| r.get(0),
        )
        .optional()
        .map_err(internal)?
        .ok_or_else(forbidden)?;
    if !actor.job(&db, &job).map_err(internal)? {
        return Err(forbidden());
    }
    let current = status(&db, &id).map_err(internal)?.ok_or_else(forbidden)?;
    if current["planning_gate"]["mediator"] == true
        && !crate::production_batch::authorized_planning_answer(&current["planning_gate"],&answer)
        && current["continuation"] != answer
    {
        return Err(conflict("owner correction must match the retained planning binding"));
    }
    if let Some(binding) = scope_change_binding(&current) {
        if !matches!(&actor, Actor::Participant(_)) {
            return Err(forbidden());
        }
        if !scope_change_answer(&answer, binding) {
            return Err(conflict("expected an exact scope proposal decision"));
        }
    } else if current["awaiting_owner"] != true && current["continuation"].is_null() {
        return Err(conflict("occurrence is not awaiting continuation"));
    }
    if db.execute("INSERT INTO continuations SELECT o.id,?2,?3 FROM occurrences o JOIN calls r ON r.id=o.report
        JOIN calls a ON a.id=o.id WHERE o.id=?1 AND a.state='succeeded'
        AND NOT EXISTS(SELECT 1 FROM occurrences WHERE parent=o.id) ON CONFLICT DO NOTHING",params![id,actor.label(),answer]).map_err(internal)?==0
        && !db.query_row("SELECT EXISTS(SELECT 1 FROM continuations WHERE parent=? AND owner=? AND answer=?)",params![id,actor.label(),answer],|r|r.get::<_,bool>(0)).map_err(internal)? {
        return Err(conflict("occurrence is not awaiting continuation"))
    }
    Ok(StatusCode::NO_CONTENT)
}
/// Resolve a disposable failure back to the reviewed publication that authorized it.
/// An observation may also read the successful deployment it actually observed.
fn deployment_recovery(
    db: &Connection,
    attempt: &str,
    issue: &str,
    definition: &str,
    dispatcher: &str,
) -> Result<bool, HttpError> {
    let publication: Option<String> = db.query_row(
        "SELECT json_extract(d.input,'$.publication_receipt') FROM calls a
         JOIN calls d ON d.id=CASE a.tool WHEN 'maintenance.deploy.v1' THEN a.id
                         ELSE json_extract(a.input,'$.deployment_receipt') END
         WHERE a.id=?1 AND a.job='flow-deployment' AND a.job=d.job
           AND d.tool='maintenance.deploy.v1'
           AND a.caller='participant:flow-native-delivery' AND d.caller=a.caller
           AND a.state IN ('failed','succeeded')
           AND (a.id=d.id OR (a.tool='maintenance.observe.v1' AND d.state='succeeded'))",
        [attempt], |row| row.get::<_, Option<String>>(0),
    ).optional().map_err(internal)?.flatten();
    let Some(publication) = publication else { return Ok(false); };
    let (reference, role) = match crate::case_check::disposable_build(db, &publication).map_err(internal)? {
        Some((case, candidate)) if case == issue => (candidate["check"].as_str()
            .ok_or_else(forbidden)?.to_owned(), "reviewer.flow.v1"),
        Some(_) => return Ok(false),
        None => (publication, "implementer.flow.v1"),
    };
    db.query_row(
        "SELECT EXISTS(SELECT 1 FROM occurrences o JOIN calls r ON r.id=o.report
           JOIN assignment_calls link ON link.assignment=o.id
           JOIN calls c ON c.id=link.invocation
         WHERE o.issue=?1 AND o.definition=?2 AND o.dispatcher=?3
           AND json_extract(o.request,'$.role')=?4 AND c.id=?5 AND c.state='succeeded'
           AND c.tool=CASE ?4 WHEN 'reviewer.flow.v1' THEN 'case.check.v1' ELSE 'case.publish.v1' END
           AND r.state='succeeded' AND json_extract(r.result,'$.outcome')='passed'
           AND EXISTS(SELECT 1 FROM json_each(r.result,'$.evidence') WHERE value=c.id))",
        params![issue, definition, dispatcher, role, reference], |row| row.get(0),
    ).map_err(internal)
}

pub(crate) fn has_deployment_receipt(db: &Connection, assignment: &str, receipt: &str) -> rusqlite::Result<bool> {
    db.query_row(
        "SELECT EXISTS(SELECT 1 FROM occurrences o JOIN calls a ON a.id=json_extract(o.request,'$.deployment_failure')
         WHERE o.id=?1 AND json_extract(o.request,'$.role') IN ('deployer.flow.v1','coder.flow.v1')
           AND (a.id=?2 OR (a.tool='maintenance.observe.v1' AND json_extract(a.input,'$.deployment_receipt')=?2)
             OR EXISTS (SELECT 1 FROM receiver_attempts t JOIN calls c ON c.id=json_extract(t.outcome,'$.target_evidence.release_check')
               JOIN jobs j ON j.id=c.job WHERE t.invocation=a.id AND c.id=?2 AND c.tool='coordination.check.v1'
               AND c.state='failed' AND c.caller='participant:flow-native-builder'
               AND j.job_type='ascin.build-release.v1'
               AND j.candidate=json_extract(a.input,'$.publication_receipt'))))",
        params![assignment, receipt], |row| row.get(0),
    )
}

pub async fn start(
    State(h): State<Hub>,
    Extension(actor): Extension<Actor>,
    Path(id): Path<String>,
    Json(raw): Json<Value>,
) -> Result<Json<Value>, HttpError> {
    crate::validate_id(&id)?;
    let Actor::Participant(dispatcher) = actor else {
        return Err(forbidden());
    };
    let req: Start =
        serde_json::from_value(raw.clone()).map_err(|_| conflict("invalid occurrence"))?;
    if req.definition.len() != 64
        || !req.definition.bytes().all(|c| c.is_ascii_hexdigit())
        || req.evidence.len()
            > if req.handoff_overflow.is_some() || req.test_evidence.is_some() || req.individual_context.is_some() { 512 } else { 64 }
        || req.handoff_overflow.as_ref().is_some_and(|value| {
            !value.is_object() || value.to_string().len() > 512 * 1024
        })
        || req.individual_context.as_ref().is_some_and(|value| {
            req.handoff_overflow.is_some() || !value.is_object() || value.to_string().len() > 512 * 1024
            || !crate::case_records::valid_minimal_handoff(&id, &req.role, &req.instructions, value)
        })
    {
        return Err(conflict("invalid definition digest or evidence list"));
    }
    if let Some(selection) = &req.test_evidence {
        if !matches!(req.role.as_str(), "coder.flow.v1" | "reviewer.flow.v1")
            || [&selection.baseline, &selection.patch, &selection.recipe].into_iter().flatten()
                .chain(&selection.approval_chain).any(|id| !req.evidence.contains(id))
            || selection.routing_contract.as_ref().is_some_and(|contract|
                dispatcher != "flow-route" || !contract.is_object() || contract.to_string().len() > 512 * 1024)
        {
            return Err(conflict("test evidence selection is outside the receiving custody"));
        }
    }
    if let Some(approval) = &req.review_approval {
        if dispatcher != "flow-route" || req.role != "reviewer.flow.v1" {
            return Err(forbidden());
        }
        if !approval.valid(&req.evidence) {
            return Err(conflict("invalid Reviewer approval contract or receipt references"));
        }
    }
    let mut db = h.db.lock().unwrap();
    let tx = db.transaction().map_err(internal)?;
    if let Some(prior) = status(&tx, &id).map_err(internal)? {
        if prior["dispatcher"] != dispatcher {
            return Err(forbidden());
        }
        let original: String = tx
            .query_row("SELECT request FROM occurrences WHERE id=?", [&id], |r| {
                r.get(0)
            })
            .map_err(internal)?;
        return if original == raw.to_string() {
            if h.settings.mediator_decision_logging {
                crate::mediator_log::observe_admission(&tx, &id, "observed");
                tx.commit().map_err(internal)?;
            }
            Ok(Json(prior))
        } else {
            Err(conflict("occurrence ID already has a different request"))
        };
    }
    writable(&tx)?;
    let origin:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM calls c JOIN call_context j ON j.id=c.id
        JOIN dispatch_origins d ON d.receiver=j.receiver AND d.tool=c.tool WHERE c.id=?1 AND d.dispatcher=?2 AND
        (c.state='succeeded' OR (c.state='failed' AND (
            (?3='batch-installer.flow.v1' AND c.tool='maintenance.batch-recover.v1')
            OR (?3='batch-test-deployer.flow.v1' AND c.tool IN ('maintenance.batch-prepare.v1','maintenance.batch-verify.v1'))
            OR (?3=?4 AND c.tool IN ('maintenance.batch-compose.v1','maintenance.batch-compose.v2')))))
        AND NOT EXISTS(SELECT 1 FROM cancelled_jobs WHERE job=c.job))",params![req.issue,dispatcher,req.role,crate::production_batch::MIGRATION_MEDIATOR],|r|r.get(0)).map_err(internal)?;
    if !origin {
        return Err(forbidden());
    }
    let scope:Option<(String,String)>=tx.query_row("SELECT p.receiver,r.job_type FROM dispatch_grants g JOIN participants p ON p.id=g.worker
        JOIN agent_roles r ON r.id=p.role JOIN role_completion rc ON rc.role=r.id
        WHERE g.dispatcher=? AND g.worker=? AND g.active AND r.id=? AND rc.tool='case.report.v1'",
        params![dispatcher,req.worker,req.role],|r|Ok((r.get(0)?,r.get(1)?))).optional().map_err(internal)?;
    let (receiver, job_type) = scope.ok_or_else(forbidden)?;
    if req.mediate_blocked && req.role == MEDIATOR_ROLE {
        return Err(conflict(
            "Mediator must escalate unresolved blocks to the owner",
        ));
    }
    let last: Option<String> = tx
        .query_row(
            "SELECT id FROM occurrences WHERE issue=? ORDER BY rowid DESC LIMIT 1",
            [&req.issue],
            |r| r.get(0),
        )
        .optional()
        .map_err(internal)?;
    if req.halted_occurrence.is_some() && req.halted_occurrence != last {
        return Err(conflict("halt does not match the current predecessor"));
    }
    if last != req.parent {
        return Err(conflict("stale predecessor"));
    }
    if let Some(prev) = &last {
        let parent = status(&tx, prev).map_err(internal)?.unwrap();
        if parent["definition"] != req.definition || parent["dispatcher"] != dispatcher {
            return Err(conflict("predecessor belongs to a different route"));
        }
        if !parent["report_only_halt"].is_null() {
            return Err(conflict("provider halt permits disposition only"));
        }
        if req.halted_occurrence.is_some() {
            if req.role != MEDIATOR_ROLE || parent["role"] == MEDIATOR_ROLE
                || parent["state"] != "failed" || !parent["report"].is_null()
                || !req.required_grants.is_empty() || req.deployment_failure.is_some()
                || req.recovery_of.is_some()
            {
                return Err(conflict("invalid report-only halt handoff"));
            }
        } else if parent["state"] != "succeeded" || parent["report"].is_null() {
            return Err(conflict("predecessor has no matching settled report"));
        }
        if parent["awaiting_owner"] == true
            && !crate::production_batch::authorized_utility_replan(
                &tx, &id, &req.issue, &req.role, prev,
                &req.individual_context.as_ref().map(Value::to_string)
                    .unwrap_or_else(|| req.instructions.clone()))?
        {
            return Err(conflict("issue owner continuation required"));
        }
        if parent["awaiting_mediator"] == true && req.role != MEDIATOR_ROLE
            && req.role != crate::production_batch::MIGRATION_MEDIATOR
        {
            return Err(conflict("blocked occurrence requires mediation"));
        }
    }
    if let Some(report) = &req.recovery_of {
        let previous: Option<String> = tx.query_row(
            "SELECT r.result FROM occurrences o JOIN calls r ON r.id=o.report
             JOIN calls a ON a.id=o.id WHERE o.issue=?1 AND o.dispatcher=?2 AND o.definition=?3
               AND r.id=?4 AND r.state='succeeded' AND a.state='succeeded'",
            params![req.issue, dispatcher, req.definition, report], |row| row.get(0),
        ).optional().map_err(internal)?;
        let report = previous.and_then(|raw| serde_json::from_str::<Value>(&raw).ok());
        if !req.repeat_blockers || report.as_ref().and_then(blocker).is_none() {
            return Err(conflict("recovery must name a settled blocker in this case"));
        }
    }
    if let Some(attempt) = &req.deployment_failure {
        if !matches!(req.role.as_str(), "deployer.flow.v1" | "coder.flow.v1")
            || !deployment_recovery(&tx, attempt, &req.issue, &req.definition, &dispatcher)?
        {
            return Err(forbidden());
        }
    }
    let inline: Value = serde_json::from_str(&req.instructions).unwrap_or(Value::Null);
    let retained = req.individual_context.as_ref().or_else(||
        req.handoff_overflow.as_ref().filter(|_| inline["handoff_overflow"] == id));
    let control_context = retained.unwrap_or(&inline);
    let control_instructions = retained.map(Value::to_string).unwrap_or_else(|| req.instructions.clone());
    crate::production_batch::retain_utility_parent(&tx,&req.issue).map_err(internal)?;
    let batch_source = if crate::production_batch::is_batch_role(&req.role) {
        let source = crate::production_batch::decision_context(
            &tx,&id,&req.issue,&req.role,&req.definition,
            &req.instructions,req.handoff_overflow.as_ref(), req.individual_context.as_ref())?;
        crate::production_batch::validate_planning_parent(&tx,req.individual_context.as_ref().unwrap_or(&inline),&req.issue,req.parent.as_deref())?;
        tx.execute("INSERT OR IGNORE INTO occurrence_handoffs VALUES(?,?)", params![id, req.issue])
            .map_err(internal)?;
        source
    } else if let Some(source) = crate::production_batch::utility_repair_source(&tx,&req.issue).map_err(internal)? {
        tx.execute("INSERT OR IGNORE INTO occurrence_handoffs VALUES(?,?)", params![id,source])
            .map_err(internal)?;
        Some(source)
    } else if let Some((source,references))=crate::production_batch::repair_case_context(&tx,&req.issue,
        &control_instructions)? {
        for reference in references {
            tx.execute("INSERT OR IGNORE INTO occurrence_handoffs VALUES(?,?)",params![id,reference]).map_err(internal)?;
        }
        Some(source)
    } else {
        None
    };
    if req.role == "acceptor.flow.v1" {
        let context = control_context;
        if let Some(build) = context["reviewed_build_receipt"].as_str() {
            let bindings = &context["installed_verification"]["result"]["installed_checks"];
            let prepared = crate::case_check::disposable_build(&tx, build).map_err(internal)?;
            let Some((issue, candidate)) = prepared else { return Err(forbidden()); };
            if issue != req.issue || bindings["build"] != build
                || bindings["definition"] != req.definition || bindings["check"] != candidate["check"]
                || bindings["artifact_sha256"] != candidate["artifact_sha256"] {
                return Err(forbidden());
            }
            tx.execute("INSERT OR IGNORE INTO occurrence_handoffs VALUES(?,?)", params![id, build])
                .map_err(internal)?;
        }
        if let Some(verification) = context["scratch_verification"].as_str() {
            tx.execute(
                "INSERT OR IGNORE INTO occurrence_handoffs
                 SELECT ?1,e.invocation FROM scratch_acceptance_evidence e
                 JOIN handoffs h ON h.invocation=e.invocation AND h.recipient=?2
                 WHERE e.issue=?3 AND e.verification=?4",
                params![id, req.worker, req.issue, verification],
            )
            .map_err(internal)?;
        }
        let verification = &context["installed_verification"];
        if let Some(check) = context["reviewed_release_suite"]["check"].as_str() {
            let suite = &context["reviewed_release_suite"];
            let allowed: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM calls v
                   JOIN calls d ON d.id=json_extract(v.input,'$.deployment_receipt')
                   JOIN calls p ON p.id=json_extract(v.result,'$.suite.release')
                   JOIN calls t ON t.id=?4
                   WHERE v.id=?1 AND d.id=?2 AND v.job='flow-deployment' AND d.job=v.job
                     AND v.tool='maintenance.observe.v1' AND d.tool='maintenance.deploy.v1'
                     AND v.state='succeeded' AND d.state='succeeded'
                     AND json_extract(v.result,'$.passed')=1
                     AND json_extract(v.result,'$.installed_checks.issue')=?3
                     AND json_extract(v.result,'$.installed_checks.definition')=?5
                     AND json_extract(v.result,'$.suite')=json(?6)
                     AND json_extract(v.result,'$.suite')=json_extract(d.result,'$.suite')
                     AND json_extract(v.result,'$.release')=p.id
                     AND json_extract(v.result,'$.artifact_sha256')=json_extract(p.result,'$.manifest.artifact_sha256')
                     AND json_extract(v.result,'$.commit')=json_extract(p.result,'$.manifest.source.commit')
                     AND p.tool='release.publish.v1' AND p.state='succeeded'
                     AND t.tool='coordination.check.v1' AND t.state='succeeded'
                     AND t.id=json_extract(p.result,'$.manifest.check')
                     AND json_extract(v.result,'$.installed_checks.build')=json_extract(p.result,'$.manifest.build'))",
                params![verification["verification"].as_str(),verification["deployment"].as_str(),
                    req.issue,check,req.definition,suite.to_string()], |row| row.get(0),
            ).map_err(internal)?;
            if !allowed {
                return Err(forbidden());
            }
            tx.execute("INSERT OR IGNORE INTO occurrence_handoffs VALUES(?,?)", params![id, check])
                .map_err(internal)?;
        }
    }
    if req.role == "production-acceptor.flow.v1" {
        let observation = crate::production_batch::acceptance_context(
            &tx,
            &id,
            &req.issue,
            &dispatcher,
            &req.definition,
            &req.instructions,
        )?;
        tx.execute(
            "INSERT OR IGNORE INTO occurrence_handoffs VALUES(?,?)",
            params![id, observation],
        )
        .map_err(internal)?;
    }
    let newjob = format!("work-{id}");
    crate::validate_id(&newjob)?;
    if jobs::lookup(&tx, &newjob).map_err(internal)?.is_some() {
        return Err(conflict("occurrence job already exists"));
    }
    let Opening::Open(job) = jobs::open_with_batch_source(
        &tx,
        &newjob,
        &OpenJob {
            receiver,
            job_type,
            candidate: batch_source.clone(),
        },
        Some(&req.worker),
        batch_source.is_some(),
    )
    .map_err(internal)?
    else {
        return Err(conflict("worker source bindings unavailable"));
    };
    jobs::inherit_case_hints(&tx, &req.issue, &req.definition, &dispatcher,
        &Actor::Participant(req.worker.clone()), &job)
        .map_err(|_| conflict("case starting hints unavailable under worker pins"))?;
    if let Some(prev) = &last {
        let previous_job: String = tx
            .query_row("SELECT job FROM calls WHERE id=?", [prev], |r| r.get(0))
            .map_err(internal)?;
        let previous = jobs::lookup(&tx, &previous_job).map_err(internal)?.unwrap();
        if previous.source_commits != job.source_commits
            || previous.source_set != job.source_set
            || previous.receiver != job.receiver
        {
            return Err(conflict("source selection changed; rescoping required"));
        }
    }
    for reference in &req.evidence {
        let eligible: bool = tx
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM occurrences o JOIN calls report ON report.id=o.report
            JOIN calls a ON a.id=o.id
            WHERE o.issue=?1 AND o.dispatcher=?2 AND a.state='succeeded' AND report.state='succeeded'
            AND (report.id=?3 OR EXISTS(SELECT 1 FROM json_each(report.result,'$.evidence') WHERE value=?3)
              OR (o.id=?3 AND EXISTS(SELECT 1 FROM continuations WHERE parent=o.id))))
             OR EXISTS(SELECT 1 FROM assignment_calls link JOIN calls e ON e.id=link.invocation
                       WHERE link.assignment=?4 AND e.id=?3 AND e.state='succeeded')
             OR COALESCE(?3=?4,0)",
                params![req.issue, dispatcher, reference, req.halted_occurrence],
                |r| r.get(0),
            )
            .map_err(internal)?;
        if !eligible && !individual_migration_receipt(&tx, reference, &req.issue, &req.role)? {
            return Err(forbidden());
        }
        tx.execute(
            "INSERT OR IGNORE INTO occurrence_handoffs VALUES(?,?)",
            params![id, reference],
        )
        .map_err(internal)?;
    }
    // Validate with the receiving custody; pointers never create grants.
    required_references(&tx, &id, &newjob, if req.individual_context.is_some() {
        &control_instructions
    } else { &req.instructions })?;
    let worker = Actor::Participant(req.worker.clone());
    for grant in &req.required_grants {
        if crate::grants::eligible(&tx, &worker, &newjob, &grant.tool, &grant.input, &id)
            .map_err(internal)?
            .is_none()
        {
            return Err(conflict("required exact grant pending"));
        }
    }
    let input = json!({"role":req.role,"instructions":req.instructions});
    if !matches!(
        store::admit_as(
            &tx,
            &worker,
            &id,
            "agent.provision.v1",
            Some(&newjob),
            &input
        )
        .map_err(internal)?,
        store::Admission::Accepted(_)
    ) {
        return Err(forbidden());
    }
    if let Some(brief) = &req.brief_revision {
        crate::role_briefs::pin(&tx, &id, &req.role, brief)?;
    }
    tx.execute(
        "INSERT INTO occurrences VALUES(?,?,?,?,?,?,?,NULL)",
        params![
            id,
            req.issue,
            req.parent,
            req.definition,
            dispatcher,
            req.worker,
            raw.to_string()
        ],
    )
    .map_err(internal)?;
    if dispatcher == "flow-route"
        && (if req.individual_context.is_some() { control_context } else { &inline })
            ["routing_contract"]["schema"]=="ascin.route-override.v1" {
        crate::provision::attach_routing_action(&tx, &id).map_err(internal)?;
    }
    crate::case_records::ensure_case(&tx, &req.issue).map_err(internal)?;
    crate::case_records::attach(&tx, &id).map_err(internal)?;
    let handoff = crate::case_manifest::bind_handoff(&tx,&id,&req.instructions).map_err(internal)?;
    if let Some(context) = &req.individual_context {
        // Batch admission already bound the occurrence to its validated frozen
        // generation. Use that same case identity for the catalog and its reads.
        let case: String = tx.query_row(
            "SELECT COALESCE((SELECT case_id FROM batch_case_occurrences WHERE occurrence=?1),?2)",
            params![id, req.issue], |row| row.get(0)).map_err(internal)?;
        crate::case_records::retain_individual_context(
            &tx, &case, &id, &newjob, &raw, context, &handoff["content"]["manifest"],
        ).map_err(internal)?;
    }
    let response = status(&tx, &id).map_err(internal)?.unwrap();
    if h.settings.mediator_decision_logging {
        crate::mediator_log::observe_admission(&tx, &id, "admitted");
    }
    tx.commit().map_err(internal)?;
    let _ = h.provision_wake.try_send(());
    Ok(Json(response))
}
fn individual_migration_receipt(db: &Connection, id: &str, issue: &str, role: &str) -> Result<bool, HttpError> {
    if !matches!(role, "migrator.flow.v1" | "deployer.flow.v1" | "mediator.flow.v1") {
        return Ok(false);
    }
    let build: Option<String> = db.query_row(
        "SELECT json_extract(input,'$.publication_receipt') FROM calls WHERE id=?1
         AND job='flow-deployment' AND caller='participant:flow-native-delivery'
         AND state IN ('succeeded','failed')
         AND tool IN ('maintenance.inspect-migration.v1','maintenance.rehearse-migration.v1')
         AND json_type(input,'$.publication_receipt')='text'",
        [id], |row| row.get(0),
    ).optional().map_err(internal)?;
    let Some(build) = build else { return Ok(false); };
    Ok(crate::case_check::disposable_build(db, &build).map_err(internal)?
       .is_some_and(|(owner, _)| owner == issue))
}

pub(crate) fn report_only_halt(db: &Connection, assignment: &str) -> rusqlite::Result<bool> {
    db.query_row(
        "SELECT EXISTS(SELECT 1 FROM occurrences WHERE id=? AND json_type(request,'$.halted_occurrence')='text')",
        [assignment], |row| row.get(0),
    )
}

fn validate_report_evidence(db: &Connection, job: &str, evidence: &[String]) -> store::Result<()> {
    for id in evidence {
        if !db.query_row(
            "SELECT EXISTS(SELECT 1 FROM calls c WHERE c.id=? AND c.job=? AND c.state='succeeded')",
            params![id, job],
            |r| r.get::<_, bool>(0),
        )? {
            return Err("report evidence must be a succeeded receipt from the current job. \
                Leave retained prior IDs out of evidence. To cite one, use an authorized \
                receipt.inspect.v1 or artifact.read.v1 and cite its new current-job receipt. \
                Correct evidence and retry case.report.v1; this report was not accepted.".into());
        }
    }
    Ok(())
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RouteStep {
    stage: String,
    work: String,
    reason: String,
    evidence: Vec<String>,
}
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RouteProposal {
    revision: u64,
    steps: Vec<RouteStep>,
    resume_stage: Option<String>,
    revised_criteria: Option<Vec<String>>,
    outstanding_checks: Option<Vec<String>>,
    regression_replacement: Option<Value>,
}

fn validate_route(proposal: &Value, contract: &Value, stage: &str) -> store::Result<()> {
    let body: RouteProposal = serde_json::from_value(proposal.clone())
        .map_err(|error| format!("proposal: {error}"))?;
    if !proposal.as_object().is_some_and(|p| p.contains_key("resume_stage")) {
        return Err("resume_stage: required; use null for the approved end".into());
    }
    if contract["schema"] != "ascin.route-override.v1" {
        return Err("routing_contract: assignment has no delegated routing authority".into());
    }
    if contract["revision"].as_u64() != Some(body.revision) {
        return Err("revision: stale pending route revision".into());
    }
    if body.steps.is_empty() || body.steps.len() > 8 {
        return Err("steps: enter one to eight ordered assignments".into());
    }
    if let Some(resume) = &body.resume_stage {
        if !contract["allowed_resume"].as_array().is_some_and(|a| a.iter().any(|v| v==resume)) {
            return Err("resume_stage: choose an approved pinned return point".into());
        }
    }
    if body.steps[..body.steps.len()-1].iter().any(|step| matches!(step.stage.as_str(), "Coder" | "Repair" | "Implementer"))
        && body.resume_stage.as_deref()!=Some("Reviewer") {
        return Err("resume_stage: queued authoring must return to independent Reviewer".into());
    }
    for (index, step) in body.steps.iter().enumerate() {
        if !contract["allowed_stages"].as_array().is_some_and(|a| a.iter().any(|v| v==&step.stage)) {
            return Err(format!("steps[{index}].stage: outside pinned delegated destinations").into());
        }
        for (name, text, max) in [("work", &step.work, 1024), ("reason", &step.reason, 512)] {
            if text.trim().is_empty() || text.len()>max {
                return Err(format!("steps[{index}].{name}: enter non-blank text up to {max} UTF-8 bytes").into());
            }
        }
        if step.evidence.is_empty() || step.evidence.len()>16 {
            return Err(format!("steps[{index}].evidence: enter one to sixteen case receipt IDs").into());
        }
        let mut seen = std::collections::HashSet::new();
        for receipt in &step.evidence {
            if !seen.insert(receipt) || !contract["receipts"].as_array().is_some_and(|a| a.iter().any(|v| v==receipt)) {
                return Err(format!("steps[{index}].evidence: duplicate or unavailable case receipt").into());
            }
        }
        if let Some(returns) = contract["allowed_destinations"][&step.stage].as_array() {
            let required: Vec<_> = returns.iter().filter_map(Value::as_str).collect();
            if !required.is_empty() && !required.iter().any(|target|
                body.steps[index+1..].iter().any(|later| later.stage==*target)
                || body.resume_stage.as_deref()==Some(*target)) {
                return Err(format!("steps[{index}].stage: preserve its independent review return").into());
            }
        }
    }
    if let Some(replacement) = &body.regression_replacement {
        if stage != contract["mediator_stage"].as_str().unwrap_or("") {
            return Err("regression_replacement: Mediator must seek the owner decision".into());
        }
        let fields = replacement.as_object().ok_or("regression_replacement: expected object")?;
        if fields.len()!=4 || !["previous","regression","baseline","reason"].iter().all(|k| fields.contains_key(*k))
            || replacement["previous"] != contract["active_regression"]["regression"]
            || replacement["previous"] == replacement["regression"]
            || !replacement["reason"].as_str().is_some_and(|s| !s.trim().is_empty() && s.len()<=768)
            || !contract["regression_replacement_candidates"].as_array().is_some_and(|choices| choices.iter().any(|c|
                c["regression"]==replacement["regression"] && c["baseline"]==replacement["baseline"])) {
            return Err("regression_replacement: select exact active test and Tester failing baseline from this case".into());
        }
    }
    for (field, values) in [("revised_criteria", &body.revised_criteria), ("outstanding_checks", &body.outstanding_checks)] {
        if let Some(values) = values {
            if stage != contract["mediator_stage"].as_str().unwrap_or("") {
                return Err(format!("{field}: Mediator must seek the owner decision").into());
            }
            if values.is_empty() || values.len()>4 || values.iter().any(|s| s.trim().is_empty() || s.len()>256) {
                return Err(format!("{field}: enter one to four non-blank strings up to 256 UTF-8 bytes").into());
            }
        }
    }
    Ok(())
}

/// Record a structured proposal under the worker's current immutable assignment.
/// This grants no dispatch authority: Flow owns the revision and Core guards each successor.
pub fn route(db: &Mutex<Connection>, work: &store::Work) -> store::Result<()> {
    let mut db = db.lock().unwrap();
    let tx = db.transaction()?;
    let (assignment, issue, definition, request, role): (String,String,String,String,String) = tx.query_row(
        "SELECT o.id,o.issue,o.definition,o.request,json_extract(o.request,'$.role')
         FROM assignment_calls link JOIN occurrences o ON o.id=link.assignment
         JOIN calls c ON c.id=link.invocation JOIN calls a ON a.id=o.id
         WHERE c.id=? AND c.caller='assignment:'||o.id AND o.dispatcher='flow-route' AND c.job=a.job AND o.report IS NULL",
        [&work.id], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?)))?;
    let request: Value = serde_json::from_str(&request)?;
    let instructions: Value = serde_json::from_str(request["instructions"].as_str().ok_or("missing assignment instructions")?)?;
    let context = request.get("individual_context").filter(|value| value.is_object())
        .or_else(|| request.get("handoff_overflow").filter(|_| instructions["handoff_overflow"] == assignment))
        .unwrap_or(&instructions);
    let contract = request["test_evidence"].get("routing_contract")
        .unwrap_or(&context["routing_contract"]);
    validate_route(&work.input, contract, contract["case_state"]["stage"].as_str().unwrap_or(""))?;
    if contract["case_state"]["id"] != issue || contract["case_state"]["digest"] != definition {
        return Err("case_state: routing contract does not match assignment pins".into());
    }
    // Contract references alone confer no receipt access. Require the guarded admission's handoff.
    for step in work.input["steps"].as_array().unwrap() {
        for reference in step["evidence"].as_array().unwrap() {
            let id = reference.as_str().unwrap();
            let allowed: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM occurrence_handoffs WHERE assignment=?1 AND invocation=?2)",
                params![assignment,id], |r| r.get(0))?;
            if !allowed { return Err(format!("steps.evidence: receipt {id} is outside assignment access").into()); }
        }
    }
    crate::revisions::completed(&tx, &work.id, &json!({"assignment":assignment,"issue":issue,
        "definition":definition,"role":role,"proposal":work.input}))?;
    tx.commit()?;
    Ok(())
}

/// Flow derives the keys and bindings from its validated plan and active source evidence.
#[derive(Deserialize)]
struct ReviewApproval {
    schema: String,
    fields: BTreeMap<String, ReviewField>,
    receipts: BTreeMap<String, String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum ReviewField {
    Equals(Value),
    PassingCheck(serde_json::Map<String, Value>),
    NonBlank,
}

impl ReviewApproval {
    fn valid(&self, evidence: &[String]) -> bool {
        let (Some(ReviewField::PassingCheck(check)), Some(ReviewField::Equals(patch))) =
            (self.fields.get("check"), self.fields.get("patch"))
        else {
            return false;
        };
        self.schema == "ascin.reviewer-approval.v1"
            && matches!(self.fields.get("reason"), Some(ReviewField::NonBlank))
            && check.get("passed") == Some(&Value::Bool(true))
            && check.get("base").and_then(Value::as_str).is_some()
            && check.get("patch") == Some(patch)
            && ["patch", "regression"].iter().all(|key| {
                check.get(*key).and_then(|reference| reference["invocation"].as_str())
                    .is_some_and(|id| self.receipts.contains_key(id))
            })
            && self.receipts.keys().all(|id| evidence.contains(id))
    }

    fn validate(
        &self,
        db: &Connection,
        assignment: &str,
        job: &str,
        detail: &str,
        evidence: &[String],
    ) -> store::Result<()> {
        let ReviewDetail { fields, duplicates } = serde_json::from_str(detail).unwrap_or_default();
        let allowed = self.fields.keys().cloned().collect::<Vec<_>>().join(", ");
        let missing = self.fields.keys().filter(|key| !fields.contains_key(*key))
            .cloned().collect::<Vec<_>>();
        let unexpected = fields.keys().filter(|key| !self.fields.contains_key(*key))
            .cloned().collect::<Vec<_>>();
        if !missing.is_empty() || !unexpected.is_empty() || !duplicates.is_empty() {
            return Err(format!("Approval detail must be a JSON object. Missing keys: [{}]. \
                Unexpected keys: [{}]. Duplicate keys: [{}]. Allowed keys: {allowed}. \
                Correct detail and retry case.report.v1 in this assignment.",
                missing.join(", "), unexpected.join(", "),
                duplicates.into_iter().collect::<Vec<_>>().join(", ")).into());
        }
        for (key, rule) in &self.fields {
            let value = &fields[key];
            let valid = match rule {
                ReviewField::Equals(expected) => value == expected,
                ReviewField::NonBlank => value.as_str().is_some_and(|text| !text.trim().is_empty()),
                ReviewField::PassingCheck(expected) => {
                    let result: Option<String> = if let Some(id) = value.as_str() {
                        db.query_row(
                            "SELECT c.result FROM assignment_calls link JOIN calls c ON c.id=link.invocation
                             WHERE link.assignment=?1 AND c.id=?2 AND c.job=?3
                               AND c.tool='case.check.v1' AND c.state='succeeded'",
                            params![assignment, id, job], |row| row.get::<_, Option<String>>(0),
                        ).optional()?.flatten().filter(|_| evidence.iter().any(|entry| entry == id))
                    } else {
                        None
                    };
                    let check: Value = result.as_deref().map(serde_json::from_str)
                        .transpose()?.unwrap_or(Value::Null);
                    if !check["commit"].as_str().is_some_and(|commit| !commit.is_empty())
                        || !expected.iter().all(|(key, value)| check.get(key) == Some(value))
                    {
                        return Err(format!("Incorrect {key}. Include the current independent passing check \
                            for the exact patch and active approved regression in report evidence. \
                            Allowed keys: {allowed}. Correct detail or evidence and retry case.report.v1.").into());
                    }
                    true
                }
            };
            if !valid {
                return Err(format!("Incorrect {key}. Follow the assignment binding or supply a non-blank \
                    scope rationale for reason. Allowed keys: {allowed}. \
                    Correct detail and retry case.report.v1.").into());
            }
        }
        Ok(())
    }
}

#[derive(Default)]
struct ReviewDetail {
    fields: BTreeMap<String, Value>,
    duplicates: BTreeSet<String>,
}

impl<'de> Deserialize<'de> for ReviewDetail {
    fn deserialize<D: serde::Deserializer<'de>>(de: D) -> Result<Self, D::Error> {
        struct DetailVisitor;
        impl<'de> serde::de::Visitor<'de> for DetailVisitor {
            type Value = ReviewDetail;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("an approval detail object")
            }

            fn visit_map<M: serde::de::MapAccess<'de>>(self, mut map: M) -> Result<ReviewDetail, M::Error> {
                let mut detail = ReviewDetail::default();
                while let Some((key, value)) = map.next_entry::<String, Value>()? {
                    if detail.fields.insert(key.clone(), value).is_some() {
                        detail.duplicates.insert(key);
                    }
                }
                Ok(detail)
            }
        }
        de.deserialize_map(DetailVisitor)
    }
}

pub fn report(db: &Mutex<Connection>, work: &store::Work) -> store::Result<()> {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Report {
        outcome: String,
        detail: String,
        evidence: Vec<String>,
    }
    let mut body: Report = serde_json::from_value(work.input.clone())?;
    if !matches!(
        body.outcome.as_str(),
        "passed" | "failed" | "blocked" | "clarification" | "mediate"
    ) || body.detail.trim().is_empty()
        || body.detail.len() > 8192
        || body.evidence.len() > 64
    {
        return Err("invalid report".into());
    }
    let mut db = db.lock().unwrap();
    let tx = db.transaction()?;
    let (assignment, job, review_approval): (String, String, Option<String>) = tx.query_row(
        "SELECT a.assignment,c.job,json_extract(o.request,'$.review_approval')
         FROM assignment_calls a JOIN calls c ON c.id=a.invocation
         JOIN occurrences o ON o.id=a.assignment WHERE a.invocation=?",
        [&work.id], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
    )?;
    if !matches!(body.outcome.as_str(), "blocked" | "clarification")
        && report_only_halt(&tx, &assignment)?
    {
        return Err("halt disposition requires a blocked or clarification report".into());
    }
    // Carry the latest successful registered action even when narrative report evidence omits it.
    let route: Option<String> = tx.query_row(
        "SELECT c.id FROM assignment_calls a JOIN calls c ON c.id=a.invocation
         WHERE a.assignment=? AND c.tool='case.route.v1' AND c.state='succeeded'
         ORDER BY c.rowid DESC LIMIT 1", [&assignment], |r| r.get(0)).optional()?;
    if let Some(route) = route {
        if !body.evidence.contains(&route) { body.evidence.push(route); }
    }
    if let Some(saved) = review_approval.filter(|_| body.outcome == "passed") {
        let contract: ReviewApproval = serde_json::from_str(&saved)?;
        contract.validate(&tx, &assignment, &job, &body.detail, &body.evidence)?;
    }
    if body.outcome == "blocked" {
        crate::production_batch::validate_utility_report(&tx, &assignment, &body.detail, &body.evidence)?;
    }
    validate_report_evidence(&tx, &job, &body.evidence)?;
    if tx.execute(
        "UPDATE occurrences SET report=? WHERE id=? AND report IS NULL",
        params![work.id, assignment],
    )? != 1
    {
        return Err("assignment already reported".into());
    }
    for id in &body.evidence {
        tx.execute(
            "INSERT OR IGNORE INTO handoffs SELECT ?1,dispatcher FROM occurrences WHERE id=?2",
            params![id, assignment],
        )?;
    }
    crate::revisions::completed(&tx, &work.id, &json!({"outcome":body.outcome,"detail":body.detail,"evidence":body.evidence}))?;
    tx.commit()?;
    Ok(())
}

#[cfg(test)]
mod route_action_tests {
    use super::*;
    fn contract() -> Value { json!({"schema":"ascin.route-override.v1","revision":3,
        "allowed_stages":["Tester","Coder"],"allowed_resume":["Reviewer"],
        "allowed_destinations":{"Tester":[null,"Reviewer"],"Coder":[null]},
        "receipts":["case-check"],"mediator_stage":"Mediator"}) }
    fn plan() -> Value { json!({"revision":3,"steps":[{"stage":"Tester","work":"Inspect the saved recipe.",
        "reason":"Resolve the prerequisite.","evidence":["case-check"]}],"resume_stage":"Reviewer"}) }
    #[test]
    fn registered_route_returns_field_errors_without_weakening_gates() {
        assert!(validate_route(&plan(), &contract(), "Mediator").is_ok());
        for (field,value,expected) in [("revision",json!(2),"revision:"),
            ("resume_stage",json!("Deploy"),"resume_stage:"),
            ("unknown",json!(true),"proposal:")] {
            let mut p=plan(); p[field]=value;
            assert!(validate_route(&p,&contract(),"Mediator").unwrap_err().to_string().contains(expected));
        }
        let mut p=plan(); p["steps"][0]["evidence"]=json!(["foreign-case"]);
        assert!(validate_route(&p,&contract(),"Mediator").unwrap_err().to_string().contains("evidence:"));
        let mut p=plan(); p["resume_stage"]=Value::Null;
        assert!(validate_route(&p,&contract(),"Mediator").unwrap_err().to_string().contains("independent review"));
        let mut p=plan(); p["revised_criteria"]=json!(["Preserve review."]);
        assert!(validate_route(&p,&contract(),"Mediator").is_ok());
        assert!(validate_route(&p,&contract(),"Tester").unwrap_err().to_string().contains("owner decision"));
    }
    #[test]
    fn regression_replacement_requires_exact_current_contract_and_owner_gate() {
        let mut c=contract();
        c["active_regression"]=json!({"regression":{"invocation":"old"}});
        c["regression_replacement_candidates"]=json!([{"regression":{"invocation":"new"},"baseline":"failed-check"}]);
        let mut p=plan();
        p["regression_replacement"]=json!({"previous":{"invocation":"old"},"regression":{"invocation":"new"},
            "baseline":"failed-check","reason":"Correct invalid assertion."});
        assert!(validate_route(&p,&c,"Mediator").is_ok());
        assert!(validate_route(&p,&c,"Tester").is_err());
        let occurrence=json!({"role":MEDIATOR_ROLE,"id":"assignment","issue":"case","definition":"pin",
            "report_id":"report","report":{"outcome":"passed","detail":"Completed work."},
            "exports":[{"tool":"case.route.v1","result":{"proposal":p}}]});
        assert!(scope_change_binding(&occurrence).is_some());
        p["regression_replacement"]["previous"]=json!({"invocation":"stale"});
        assert!(validate_route(&p,&c,"Mediator").is_err());
        p["regression_replacement"]["previous"]=json!({"invocation":"old"});
        p["regression_replacement"]["baseline"]=json!("foreign-check");
        assert!(validate_route(&p,&c,"Mediator").is_err());
    }
    #[test]
    fn registered_scope_binding_hashes_exact_unicode_proposal_not_report_prose() {
        let mut p=plan(); p["revised_criteria"]=json!(["Confirm café λ."]);
        let occurrence=json!({"role":MEDIATOR_ROLE,"id":"assignment","issue":"case","definition":"pin",
            "report_id":"report","report":{"outcome":"passed","detail":"Completed work."},
            "exports":[{"tool":"case.route.v1","result":{"proposal":p}}]});
        let binding=scope_change_binding(&occurrence).unwrap();
        assert_eq!(binding["proposal_sha256"],json!(format!("{:x}",Sha256::digest(p.to_string().as_bytes()))));
    }
}

#[cfg(test)]
mod report_evidence_tests {
    use super::*;

    #[test]
    fn reviewer_can_correct_an_unsettled_report_with_the_same_check() {
        let db = Connection::open_in_memory().unwrap();
        db.execute_batch("CREATE TABLE calls(id TEXT PRIMARY KEY,job TEXT,tool TEXT,state TEXT,result TEXT);
            CREATE TABLE assignment_calls(assignment TEXT,invocation TEXT);
            INSERT INTO assignment_calls VALUES('reviewer','independent-check'),('coder','earlier-check');").unwrap();
        let patch = json!({"invocation":"patch","sha256":"a".repeat(64),"size":9});
        let regression = json!({"invocation":"regression","sha256":"b".repeat(64),"size":6});
        let matching = json!({"passed":true,"base":"base","patch":patch,"regression":regression});
        let contract: ReviewApproval = serde_json::from_value(json!({
            "schema":"ascin.reviewer-approval.v1",
            "fields":{"batch_plan":{"equals":"plan-report"},"patch":{"equals":patch},
                      "check":{"passing_check":matching},"reason":"non_blank"},
            "receipts":{"patch":"artifact.put.v1","regression":"artifact.put.v1"}
        })).unwrap();
        assert!(!contract.valid(&["patch".into()]));
        assert!(contract.valid(&["patch".into(), "regression".into()]));
        let mut result = matching;
        result["commit"] = json!("candidate-commit");
        for id in ["independent-check", "earlier-check"] {
            db.execute("INSERT INTO calls VALUES(?1,'review-job','case.check.v1','succeeded',?2)",
                       params![id, result.to_string()]).unwrap();
        }
        let evidence = ["independent-check".into(), "earlier-check".into()];
        let mut detail = json!({"batch_plan":"plan-report","patch":patch,
                               "check":"independent-check","reason":"Review the source scope."});
        let validate = |detail: &Value| {
            contract.validate(&db, "reviewer", "review-job", &detail.to_string(), &evidence)
        };
        let reason = detail.as_object_mut().unwrap().remove("reason").unwrap();
        detail["check_export"] = json!("independent-check");
        let error = validate(&detail).unwrap_err().to_string();
        for diagnostic in ["Missing keys: [reason]", "Unexpected keys: [check_export]",
                           "Allowed keys: batch_plan, check, patch, reason", "retry case.report.v1"] {
            assert!(error.contains(diagnostic), "{error}");
        }
        detail.as_object_mut().unwrap().remove("check_export");
        detail["reason"] = reason;
        detail["check"] = json!("earlier-check");
        assert!(validate(&detail).unwrap_err().to_string().contains("Incorrect check"));
        detail["check"] = json!("independent-check");
        assert!(contract.validate(&db, "reviewer", "review-job", &detail.to_string(), &[]).is_err());
        validate(&detail).unwrap();
    }

    #[test]
    fn prior_receipts_remain_references_and_current_inspections_can_be_exported() {
        let db = Connection::open_in_memory().unwrap();
        db.execute_batch("CREATE TABLE calls(id TEXT PRIMARY KEY,job TEXT,state TEXT);
            INSERT INTO calls VALUES('saved-baseline','earlier-job','succeeded');
            INSERT INTO calls VALUES('foreign-case','other-case-job','succeeded');
            INSERT INTO calls VALUES('current-program','tester-job','succeeded');
            INSERT INTO calls VALUES('current-inspection','tester-job','succeeded');
            INSERT INTO calls VALUES('unsettled','tester-job','running');
            INSERT INTO calls VALUES('failed-read','tester-job','failed');").unwrap();
        for id in ["saved-baseline", "foreign-case", "unknown", "unsettled", "failed-read"] {
            let error = validate_report_evidence(&db, "tester-job", &[id.into()])
                .unwrap_err().to_string();
            assert!(error.contains("succeeded receipt from the current job"));
            assert!(error.contains("receipt.inspect.v1"));
            assert!(error.contains("retry case.report.v1"));
            // Diagnostics neither disclose another receipt's job/state nor grant it access.
            assert!(!error.contains("earlier-job") && !error.contains("other-case-job"));
        }
        validate_report_evidence(&db, "tester-job",
            &["current-program".into(), "current-inspection".into()]).unwrap();
        validate_report_evidence(&db, "tester-job", &[]).unwrap();
    }
}

#[cfg(test)]
mod repeated_blocker_tests {
    use super::*;

    fn settled(db: &Connection, case: &str, id: &str, role: &str, result: Value, recovery: Option<&str>) {
        let report = format!("{id}-report");
        db.execute("INSERT OR IGNORE INTO calls(id,job,state) VALUES(?1,?2,'succeeded')", params![case, format!("job-{case}")]).unwrap();
        db.execute("INSERT INTO calls(id,job,state) VALUES(?1,'work','succeeded')", [id]).unwrap();
        db.execute("INSERT INTO calls(id,job,state,result) VALUES(?1,'work','succeeded',?2)",
                   params![report, result.to_string()]).unwrap();
        db.execute("INSERT INTO occurrences(id,issue,dispatcher,worker,definition,report,request)
               VALUES(?1,?2,'flow','agent','definition',?3,?4)",
            params![id, case, report, json!({"role":role,"repeat_blockers":true,"recovery_of":recovery}).to_string()]).unwrap();
    }

    fn failure(prerequisite: &str, correction: &str, finding: &str) -> Value {
        json!({"outcome":"failed","evidence":[],"detail":json!({
            "blocker":{"operation":"case.check.v1","prerequisite":prerequisite,"recovery":correction},
            "finding":finding
        }).to_string()})
    }

    #[test]
    fn failed_release_check_access_follows_case_and_candidate() {
        let db = Connection::open_in_memory().unwrap();
        db.execute_batch(r#"
            CREATE TABLE occurrences(id TEXT, request TEXT);
            CREATE TABLE calls(id TEXT, job TEXT, tool TEXT, state TEXT, caller TEXT, input TEXT);
            CREATE TABLE receiver_attempts(invocation TEXT, outcome TEXT);
            CREATE TABLE jobs(id TEXT, job_type TEXT, candidate TEXT);
            INSERT INTO jobs VALUES('build','ascin.build-release.v1','candidate');
            INSERT INTO calls VALUES('deploy','deployment','maintenance.deploy.v1','failed','delivery',
                '{"publication_receipt":"candidate"}');
            INSERT INTO calls VALUES('release-check','build','coordination.check.v1','failed',
                'participant:flow-native-builder','null');
            INSERT INTO receiver_attempts VALUES('deploy','{"target_evidence":{"release_check":"release-check"}}');
            INSERT INTO occurrences VALUES('coder','{"deployment_failure":"deploy","role":"coder.flow.v1"}');
            INSERT INTO occurrences VALUES('deployer','{"deployment_failure":"deploy","role":"deployer.flow.v1"}');
            INSERT INTO occurrences VALUES('other-coder','{"deployment_failure":"another","role":"coder.flow.v1"}');
        "#).unwrap();
        for role in ["coder","deployer"] {
            assert!(has_deployment_receipt(&db,role,"release-check").unwrap());
        }
        assert!(!has_deployment_receipt(&db,"other-coder","release-check").unwrap());
        db.execute("UPDATE jobs SET candidate='different'", []).unwrap();
        assert!(!has_deployment_receipt(&db,"coder","release-check").unwrap());
    }

    #[test]
    fn scope_change_answer_binds_report_case_and_proposal() {
        let mut occurrence = json!({
            "role": MEDIATOR_ROLE, "id": "gate", "issue": "case",
            "definition": "definition", "report_id": "report",
            "report": {"outcome": "passed", "detail":
                r#"{"action":"scope_change","revised_criteria":["Keep review."]}"#}
        });
        let binding = scope_change_binding(&occurrence).unwrap();
        for choice in ["approve", "request_revision", "cancel"] {
            let mut decision = binding.clone();
            decision["choice"] = json!(choice);
            assert!(scope_change_answer(&decision.to_string(), binding.clone()));
            for field in ["issue", "gate", "definition", "report", "proposal_sha256"] {
                let mut stale = decision.clone();
                stale[field] = json!("stale");
                assert!(!scope_change_answer(&stale.to_string(), binding.clone()));
            }
        }
        assert!(!scope_change_answer("approve", binding));
        occurrence["report"]["detail"] = json!(r#"{"action":"scope_change","next_stage":"Tester"}"#);
        assert!(scope_change_binding(&occurrence).is_none());
    }

    #[test]
    fn gate_requires_same_blocker_after_settled_correction() {
        let db = Connection::open_in_memory().unwrap();
        db.execute_batch(
            "CREATE TABLE calls(id TEXT PRIMARY KEY,job TEXT,state TEXT,detail TEXT,result TEXT,tool TEXT);
             CREATE TABLE occurrences(id TEXT PRIMARY KEY,issue TEXT,dispatcher TEXT,worker TEXT,
                definition TEXT,report TEXT,request TEXT,parent TEXT);
             CREATE TABLE continuations(parent TEXT,answer TEXT);
             CREATE TABLE assignments(invocation TEXT PRIMARY KEY,settings TEXT);
             CREATE TABLE allowance_pauses(id TEXT PRIMARY KEY,assignment TEXT,snapshot TEXT);
             CREATE TABLE cancelled_jobs(job TEXT PRIMARY KEY);
             CREATE TABLE case_record_revisions(case_id TEXT,section TEXT,revision INTEGER);
             CREATE TABLE batch_case_occurrences(occurrence TEXT,case_id TEXT);",
        ).unwrap();
        for (case, prerequisite, correction, repair, gate) in [
            ("repeat", "stale-base", "refresh-pin", Some("passed"), true),
            ("different-prerequisite", "wrong-schema", "refresh-pin", Some("passed"), false),
            ("different-correction", "stale-base", "refresh-target", Some("passed"), false),
            ("no-repair", "stale-base", "refresh-pin", None, false),
            ("failed-repair", "stale-base", "refresh-pin", Some("failed"), true),
        ] {
            let first = format!("{case}-first");
            let second = format!("{case}-second");
            let earlier = format!("{first}-report");
            settled(&db,case,&first,"reviewer",failure("stale-base","refresh-pin","The base is stale."),None);
            assert_eq!(status(&db,&first).unwrap().unwrap()["awaiting_owner"],false);
            if let Some(result) = repair {
                settled(&db,case,&format!("{case}-repair"),"coder",
                        json!({"outcome":result,"detail":"Attempted the correction.","evidence":[]}),Some(&earlier));
            }
            settled(&db,case,&second,"reviewer",failure(prerequisite,correction,"The prerequisite still differs."),None);
            let recorded = status(&db,&second).unwrap().unwrap();
            assert_eq!(recorded["awaiting_owner"],gate);
            assert_eq!(status(&db,&second).unwrap().unwrap(),recorded);
            db.execute("INSERT INTO cancelled_jobs VALUES (?)", [format!("job-{case}")]).unwrap();
            // A normal settled occurrence also exposes cancellation of its original job.
            let cancelled = status(&db,&second).unwrap().unwrap();
            assert_eq!(cancelled["case_cancelled"], true);
            assert_eq!(cancelled["awaiting_owner"], false);
            db.execute("DELETE FROM cancelled_jobs", []).unwrap();
            if gate {
                assert_eq!(recorded["repeated_blocker"]["previous_report"],earlier);
                assert!(recorded["scope_gate"].is_object());
                db.execute("INSERT INTO continuations VALUES(?1,'Try a different correction')",[&second]).unwrap();
                let continued = status(&db,&second).unwrap().unwrap();
                assert_eq!(continued["awaiting_owner"],false);
                assert_eq!(continued["repeated_blocker"],recorded["repeated_blocker"]);
            }
        }
    }
}

#[cfg(test)]
mod required_reference_tests {
    use super::*;
    #[test]
    fn admission_requires_receipt_under_receiving_custody() {
        let db = Connection::open_in_memory().unwrap();
        db.execute_batch("CREATE TABLE calls(id TEXT,job TEXT,state TEXT);
            CREATE TABLE occurrence_handoffs(assignment TEXT,invocation TEXT);
            INSERT INTO calls VALUES('checkpoint','batch','succeeded'),('private','other','succeeded'),
                ('failed-composition','batch','failed');
            INSERT INTO occurrence_handoffs VALUES('repair','checkpoint'),('mediator','failed-composition');").unwrap();
        assert!(required_references(&db,"repair","work-repair",r#"{"required_references":["checkpoint"]}"#).is_ok());
        assert!(required_references(&db,"mediator","work-mediator",
            r#"{"required_references":["failed-composition"]}"#).is_ok());
        for reference in ["private","missing"] {
            let error = required_references(&db,"repair","work-repair",
                &json!({"required_references":[reference]}).to_string()).unwrap_err();
            assert_eq!(error.0,StatusCode::CONFLICT);
            assert!(error.1.contains(reference));
        }
        assert!(required_references(&db,"replacement","work-replacement",
            r#"{"required_references":["checkpoint"]}"#).is_err());
        assert!(required_references(&db,"legacy","work-legacy",r#"{"handoff_overflow":"legacy"}"#).is_ok());
    }
}
