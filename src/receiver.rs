//! Receiver-scoped delivery. A receiver resumes the same attempt until it acknowledges it.
use crate::{internal, rollout, tool_sets, HttpError, Hub};
use axum::{
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode},
    Json,
};
use rusqlite::{params, Connection, OptionalExtension};
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Credential {
    token_sha256: String,
}

pub async fn enroll(
    State(hub): State<Hub>,
    Path(receiver): Path<String>,
    Json(input): Json<Credential>,
) -> Result<StatusCode, HttpError> {
    let digest = &input.token_sha256;
    if digest.len() != 64
        || !digest
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return Err((
            StatusCode::BAD_REQUEST,
            "expected a lowercase SHA-256 digest".into(),
        ));
    }
    let db = hub.db.lock().expect("database lock");
    if rollout::paused(&db).map_err(internal)? {
        return Err(crate::draining());
    }
    let local_confirm: bool = db
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM calls c JOIN jobs j ON j.id=c.job
        WHERE j.receiver=? AND c.tool='toolset.confirm.v1' AND c.state IN ('queued','running'))",
            [&receiver],
            |r| r.get(0),
        )
        .map_err(internal)?;
    if local_confirm {
        return Err((
            StatusCode::CONFLICT,
            "local confirmation in progress".into(),
        ));
    }
    let count = db
        .execute(
            "INSERT INTO receiver_credentials SELECT ?1,?2 WHERE EXISTS
        (SELECT 1 FROM receiver_bindings WHERE receiver=?1) AND NOT EXISTS
        (SELECT 1 FROM receiver_credentials WHERE token_sha256=?2 AND receiver<>?1)
        ON CONFLICT(receiver) DO UPDATE SET token_sha256=excluded.token_sha256",
            params![receiver, digest],
        )
        .map_err(internal)?;
    if count == 0 {
        return Err((
            StatusCode::CONFLICT,
            "unknown receiver or credential already bound".into(),
        ));
    }
    Ok(StatusCode::NO_CONTENT)
}

pub(crate) fn authenticate(
    db: &Connection,
    receiver: &str,
    headers: &HeaderMap,
) -> Result<(), HttpError> {
    let token = headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .filter(|v| v.len() >= 32)
        .ok_or((
            StatusCode::UNAUTHORIZED,
            "receiver credential required".into(),
        ))?;
    let digest = format!("{:x}", Sha256::digest(token.as_bytes()));
    let allowed: bool = db
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM receiver_credentials WHERE receiver=? AND token_sha256=?)",
            params![receiver, digest],
            |r| r.get(0),
        )
        .map_err(internal)?;
    if !allowed {
        return Err((
            StatusCode::FORBIDDEN,
            "credential does not grant this receiver".into(),
        ));
    }
    Ok(())
}

pub async fn binding(
    State(hub): State<Hub>,
    Path(receiver): Path<String>,
    headers: HeaderMap,
) -> Result<Json<Value>, HttpError> {
    let db = hub.db.lock().expect("database lock");
    authenticate(&db, &receiver, &headers)?;
    Ok(Json(
        tool_sets::binding(&db, &receiver)
            .map_err(internal)?
            .unwrap_or(Value::Null),
    ))
}

pub async fn named_binding(
    State(hub): State<Hub>,
    Path((receiver, name)): Path<(String, String)>,
    headers: HeaderMap,
) -> Result<Json<Value>, HttpError> {
    let db = hub.db.lock().expect("database lock");
    authenticate(&db, &receiver, &headers)?;
    Ok(Json(
        crate::compositions::binding(&db, &receiver, &name)
            .map_err(internal)?
            .unwrap_or(Value::Null),
    ))
}

#[derive(Deserialize)]
pub struct ClaimQuery {
    after: Option<String>,
}

pub async fn claim(
    State(hub): State<Hub>,
    Path(receiver): Path<String>,
    Query(query): Query<ClaimQuery>,
    headers: HeaderMap,
) -> Result<Json<Value>, HttpError> {
    let mut db = hub.db.lock().expect("database lock");
    let tx = db.transaction().map_err(internal)?;
    authenticate(&tx, &receiver, &headers)?;
    if rollout::paused(&tx).map_err(internal)? {
        return Err(crate::draining());
    }
    crate::lifetime::expire(&tx).map_err(internal)?;
    let work: Option<(String, String, String,String)> = tx
        .query_row(
            "SELECT c.id,coalesce(s.tool,c.tool),coalesce(s.input,c.input),c.job FROM calls c JOIN call_context j ON j.id=c.id LEFT JOIN resolved_source_queries s ON s.invocation=c.id
        WHERE coalesce(s.receiver,j.receiver)=? AND NOT EXISTS(SELECT 1 FROM pool_calls pc WHERE pc.invocation=c.id) AND c.state IN ('remote-running','remote-queued') AND NOT EXISTS(SELECT 1 FROM connector_pins p JOIN connector_bindings b USING(receiver,revision) WHERE p.invocation=c.id AND (b.revoked OR NOT b.connected OR coalesce(b.checked_until,0)<=unixepoch() OR b.confirmation IS NULL))
        AND (?2 IS NULL OR c.rowid > coalesce((SELECT rowid FROM calls WHERE id=?2),0))
        ORDER BY c.state='remote-running' DESC,c.rowid LIMIT 1",
            params![receiver, query.after],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .optional()
        .map_err(internal)?;
    let Some((id, tool, input, job)) = work else {
        tx.commit().map_err(internal)?;
        return Ok(Json(Value::Null));
    };
    let input: Value = serde_json::from_str(&input).map_err(internal)?;
    let mut payload = json!({"id":id,"job":job,"tool":tool,"input":input});
    if crate::lifetime::owner_notice(&tool) {
        payload["retirement_origin_cancelled"] = json!(crate::lifetime::owner_notice_cancelled(&tx,&tool,&input).map_err(internal)?);
    }
    if receiver == "flow" && tool == "flow.start.v1" && input.get("originating_thread").is_some() {
        let (caller, owner): (Option<String>, Option<String>) = tx
            .query_row(
                "SELECT c.caller,j.owner FROM calls c JOIN jobs j ON j.id=c.job WHERE c.id=?",
                [&id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .map_err(internal)?;
        payload["origin"] = json!({"caller":caller,"owner":owner});
    }
    if receiver == "flow" && matches!(tool.as_str(), "flow.status.v1" | crate::flow_status::TOOL) {
        let caller: Option<String> = tx.query_row(
            "SELECT caller FROM calls WHERE id=?",
            [&id],
            |r| r.get(0),
        ).map_err(internal)?;
        payload["batch_status"] = crate::batch_jobs::flow_status(
            &tx, input["issue"].as_str(), caller.as_deref(),
        )?;
    }
    if receiver == "flow" && tool == crate::job_retirement::TOOL {
        payload["retirement_request"] = crate::job_retirement::claim(&tx, &id)?;
    }
    if let Some(binding) = crate::connectors::binding(&tx, &id).map_err(internal)? {
        payload["binding"] = binding;
    }
    if tool == "toolset.confirm.v2" {
        match crate::compositions::receiver_plan(&tx, &hub.state, &id, &receiver) {
            Ok(plan) => payload["set"] = plan,
            Err(error) => {
                let running: bool = tx
                    .query_row(
                        "SELECT state='remote-running' FROM calls WHERE id=?",
                        [&id],
                        |r| r.get(0),
                    )
                    .map_err(internal)?;
                if running {
                    // A receiver may already have applied this attempt and still hold its durable report.
                    return Err((StatusCode::CONFLICT, error.to_string()));
                }
                tx.execute(
                    "UPDATE calls SET state='failed',detail=? WHERE id=?",
                    params![error.to_string(), id],
                )
                .map_err(internal)?;
                tx.commit().map_err(internal)?;
                return Ok(Json(Value::Null));
            }
        }
    }
    if tool == "toolset.confirm.v1" {
        let record = tool_sets::binding(&tx, &receiver)
            .map_err(internal)?
            .unwrap_or(Value::Null);
        if record["intended"] != input["tool_set"] || record["generation"] != input["generation"] {
            tx.execute(
                "UPDATE calls SET state='failed',detail='intended selection changed' WHERE id=?",
                [&id],
            )
            .map_err(internal)?;
            tx.commit().map_err(internal)?;
            return Ok(Json(Value::Null));
        }
        payload["set"] = tool_sets::lookup(&tx, input["tool_set"].as_str().unwrap_or(""))
            .map_err(internal)?
            .ok_or_else(|| internal("missing set"))?;
    }
    tx.execute("INSERT OR IGNORE INTO receiver_attempts(invocation,attempt) VALUES (?,lower(hex(randomblob(16))))",[&id]).map_err(internal)?;
    let attempt: String = tx
        .query_row(
            "SELECT attempt FROM receiver_attempts WHERE invocation=?",
            [&id],
            |r| r.get(0),
        )
        .map_err(internal)?;
    payload["attempt"] = json!(attempt);
    tx.execute("UPDATE calls SET state='remote-running' WHERE id=?", [id])
        .map_err(internal)?;
    tx.commit().map_err(internal)?;
    Ok(Json(payload))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Report {
    attempt: String,
    outcome: Value,
    retired_outcome_sha256: Option<String>,
}

pub async fn report(
    State(hub): State<Hub>,
    Path((receiver, id)): Path<(String, String)>,
    headers: HeaderMap,
    Json(report): Json<Report>,
) -> Result<Json<Value>, HttpError> {
    let mut db = hub.db.lock().expect("database lock");
    let tx = db.transaction().map_err(internal)?;
    authenticate(&tx, &receiver, &headers)?;
    let work:Option<(String,String,String,Option<String>)>=tx.query_row("SELECT coalesce(s.tool,c.tool),coalesce(s.input,c.input),c.state,a.outcome FROM receiver_attempts a
        JOIN calls c ON c.id=a.invocation JOIN call_context j ON j.id=c.id LEFT JOIN resolved_source_queries s ON s.invocation=c.id WHERE a.invocation=? AND coalesce(s.receiver,j.receiver)=? AND a.attempt=?",
        params![id,receiver,report.attempt],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).optional().map_err(internal)?;
    let conflict = || {
        (
            StatusCode::CONFLICT,
            "attempt or outcome conflicts with the recorded invocation".into(),
        )
    };
    let Some((tool, input, state, previous)) = work else {
        return Err(conflict());
    };
    let outcome = report.outcome;
    let retired: Option<(String,String)> = tx.query_row(
        "SELECT attempt,outcome_sha256 FROM retired_observations WHERE invocation=?", [&id],
        |r| Ok((r.get(0)?,r.get(1)?))).optional().map_err(internal)?;
    if let Some((attempt, digest)) = retired {
        let original_retry = report.retired_outcome_sha256.is_none()
            && digest == crate::flow_status::digest(&outcome);
        let retired_ack = report.retired_outcome_sha256.as_deref() == Some(digest.as_str())
            && outcome.get("retired") == Some(&json!(true))
            && outcome.get("invocation") == Some(&json!(id))
            && previous.as_deref() == Some(outcome.to_string().as_str());
        if attempt != report.attempt || !(original_retry || retired_ack) {
            return Err(conflict());
        }
        // The original full observational outcome has expired. Exact duplicate
        // acknowledgement is still safe, including during a maintenance pause.
        return Ok(Json(json!({"id":id,"state":state,"retired":true})));
    }
    if report.retired_outcome_sha256.is_some() { return Err(conflict()); }
    if let Some(previous) = previous {
        if previous != outcome.to_string() {
            return Err(conflict());
        }
        return Ok(Json(json!({"id":id,"state":state})));
    }
    if rollout::paused(&tx).map_err(internal)? {
        return Err(crate::draining());
    }
    if state != "remote-running" {
        return Err(conflict());
    }
    let input: Value = serde_json::from_str(&input).map_err(internal)?;
    let result = if let Some(reason) = outcome
        .get("error")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty() && s.len() <= 1024)
    {
        Err(reason.to_owned())
    } else if tool == "toolset.confirm.v2" {
        Ok(crate::compositions::confirm(&tx,&id,&receiver,&outcome).map_err(|e|(StatusCode::UNPROCESSABLE_ENTITY,e.to_string()))?)
    } else if tool == "toolset.confirm.v1" {
        let set = input["tool_set"].as_str().unwrap_or("");
        let format = tool_sets::validated_format(&tx, set).map_err(internal)?;
        let digest: String = tx
            .query_row("SELECT digest FROM tool_sets WHERE id=?", [set], |r| {
                r.get(0)
            })
            .map_err(internal)?;
        if outcome["manifest_sha256"] != digest
            || outcome["producer"] != json!({"text":"set-validation","format":format})
            || tool_sets::verify_consumer(&outcome["producer"], &outcome["consumer"]).is_err()
        {
            return Err((
                StatusCode::UNPROCESSABLE_ENTITY,
                "receiver proof differs from validated manifest".into(),
            ));
        }
        if tool_sets::confirm_generation(
            &tx,
            &id,
            &receiver,
            set,
            input["generation"].as_i64().unwrap_or(-1),
        )
        .map_err(internal)?
        {
            Ok(
                json!({"receiver":receiver,"generation":input["generation"],"tool_set":set,"probe":outcome}),
            )
        } else {
            Err("intended selection changed during confirmation".into())
        }
    } else if let Some(raw)=tx.query_row("SELECT t.definition FROM connector_pins p JOIN calls c ON c.id=p.invocation LEFT JOIN resolved_source_queries s ON s.invocation=c.id JOIN tools t ON t.id=coalesce(s.tool,c.tool) WHERE p.invocation=?",[&id],|r|r.get::<_,String>(0)).optional().map_err(internal)? {
        let recipe:crate::store::Tool=serde_json::from_str(&raw).map_err(internal)?;
        match recipe.output_schema {
            Some(schema)=>schema.validate(&outcome).map(|_|outcome.clone()).map_err(|e|e.to_string()),
            None if outcome.is_object()=>Ok(outcome.clone()),
            None=>Err("expected a JSON object from the receiver".into())
        }
    } else if tool == "receiver.interval.v1" && outcome == input {
        Ok(outcome.clone())
    } else {
        return Err((
            StatusCode::UNPROCESSABLE_ENTITY,
            "unexpected receiver result".into(),
        ));
    };
    let (state, result, detail) = match result {
        Ok(v) => ("succeeded", Some(v.to_string()), None),
        Err(e) => ("failed", None, Some(e)),
    };
    tx.execute(
        "UPDATE calls SET state=?,result=?,detail=? WHERE id=?",
        params![state, result, detail, id],
    )
    .map_err(internal)?;
    tx.execute(
        "UPDATE receiver_attempts SET outcome=? WHERE invocation=?",
        params![outcome.to_string(), id],
    )
    .map_err(internal)?;
    tx.commit().map_err(internal)?;
    Ok(Json(json!({"id":id,"state":state})))
}
