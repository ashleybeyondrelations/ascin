//! One-hop, paged queries over the same records used by admission and dispatch.
use crate::{
    internal,
    participants::{forbidden, Actor},
    store, HttpError, Hub,
};
use axum::{
    extract::{Path, Query, State},
    Extension, Json,
};
use rusqlite::{params, Connection, OptionalExtension};
use serde::Deserialize;
use serde_json::{json, Value};

#[derive(Deserialize, Default)]
pub struct Filter {
    job: Option<String>,
    job_source_set: Option<String>,
    tool: Option<String>,
    receiver: Option<String>,
    state: Option<String>,
    after: Option<i64>,
}
pub async fn calls(
    State(hub): State<Hub>,
    Extension(actor): Extension<Actor>,
    Query(f): Query<Filter>,
) -> Result<Json<Vec<Value>>, HttpError> {
    let db = hub.db.lock().expect("database lock");
    let set_job = f
        .job_source_set
        .as_deref()
        .map(|set| set.strip_prefix("job:").ok_or_else(forbidden))
        .transpose()?;
    let mut stmt=db.prepare("SELECT c.rowid,c.id,c.tool,c.state,c.job,coalesce(q.receiver,context.receiver),l.accepted_ms,c.artifact_sha256 FROM calls c JOIN jobs j ON j.id=c.job JOIN call_context context ON context.id=c.id LEFT JOIN resolved_source_queries q ON q.invocation=c.id LEFT JOIN call_lifetimes l ON l.invocation=c.id
        WHERE c.rowid>?1 AND (?8 IS NULL OR c.job=?8) AND (?2 IS NULL OR j.id=?2) AND (?3 IS NULL OR c.tool=?3) AND (?4 IS NULL OR coalesce(q.receiver,context.receiver)=?4) AND (?5 IS NULL OR c.state=?5)
        AND (?6 OR j.owner=?7 OR EXISTS(SELECT 1 FROM handoffs WHERE invocation=c.id AND recipient=?7))
        ORDER BY c.rowid LIMIT 100").map_err(internal)?;
    let owner = if let Actor::Participant(p) = &actor {
        Some(p)
    } else {
        None
    };
    let rows=stmt.query_map(params![f.after.unwrap_or(0),f.job,f.tool,f.receiver,f.state, matches!(actor,Actor::Operator),owner,set_job],|r|Ok(json!({"cursor":r.get::<_,i64>(0)?,"id":r.get::<_,String>(1)?,"tool":r.get::<_,String>(2)?,"state":r.get::<_,String>(3)?,"job":r.get::<_,String>(4)?,"receiver":r.get::<_,String>(5)?,"accepted_ms":r.get::<_,Option<i64>>(6)?,"artifact_sha256":r.get::<_,Option<String>>(7)?}))).map_err(internal)?;
    let mut out = Vec::new();
    for v in rows {
        let v = v.map_err(internal)?;
        if actor
            .receipt(&db, v["id"].as_str().unwrap())
            .map_err(internal)?
        {
            out.push(v)
        }
    }
    Ok(Json(out))
}
pub async fn cause(
    State(hub): State<Hub>,
    Extension(actor): Extension<Actor>,
    Path(id): Path<String>,
) -> Result<Json<Value>, HttpError> {
    let db = hub.db.lock().expect("database lock");
    if !actor.receipt(&db, &id).map_err(internal)? {
        return Err(forbidden());
    }
    let rec = store::receipt(&db, &id)
        .map_err(internal)?
        .ok_or_else(forbidden)?;
    let parent:Option<String>=db.query_row("SELECT assignment FROM assignment_calls WHERE invocation=?1 UNION ALL SELECT parent FROM tool_set_dependencies WHERE child=?1 LIMIT 1",[&id],|r|r.get(0)).optional().map_err(internal)?;
    let step:Option<String>=db.query_row("SELECT json_object('run',s.run,'step',s.step,'receiver',s.receiver,'job_type',s.job_type,'source_set',s.source_set,'commit',s.commit_id,'sources',json(s.source_refs),'previous',(SELECT invocation FROM step_bindings prior WHERE prior.run=s.run AND prior.step<s.step ORDER BY prior.step DESC LIMIT 1)) FROM step_bindings s WHERE invocation=?",[&id],|r|r.get(0)).optional().map_err(internal)?;
    let mut step = step
        .map(|v| serde_json::from_str::<Value>(&v))
        .transpose()
        .map_err(internal)?;
    if let Some(ref mut s) = step {
        if let Some(refs) = s["sources"].as_object_mut() {
            for r in refs.values_mut() {
                if let Some(r) = r.as_object_mut() {
                    r.remove("repository");
                }
            }
        }
    }
    let parent = parent.or_else(|| step.as_ref()?.get("previous")?.as_str().map(str::to_owned));
    let parent = match parent {
        Some(p) if actor.receipt(&db, &p).map_err(internal)? => Some(p),
        _ => None,
    };
    let message:Option<(String,String,String)>=db.query_row("SELECT p.job,p.id,d.subscription FROM deliveries d JOIN packets p ON p.position=d.packet WHERE d.invocation=?",[&id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional().map_err(internal)?;
    let trigger = match message {
        Some((j, p, s)) if actor.job(&db, &j).map_err(internal)? => Some(
            json!({"subscription":s,"packet":crate::events::packet(&db,&j,&p).map_err(internal)?}),
        ),
        _ => None,
    };
    let worker: Option<String> = db
        .query_row(
            "SELECT worker FROM worker_claims WHERE invocation=? ORDER BY rowid DESC LIMIT 1",
            [&id],
            |r| r.get(0),
        )
        .optional()
        .map_err(internal)?;
    let source:Option<Value>=db.query_row("SELECT source_set,role,kind,receiver,tool FROM resolved_source_queries WHERE invocation=?",[&id],|r|Ok(json!({"source_set":r.get::<_,String>(0)?,"role":r.get::<_,String>(1)?,"kind":r.get::<_,String>(2)?,"receiver":r.get::<_,String>(3)?,"tool":r.get::<_,String>(4)?}))).optional().map_err(internal)?;
    let cycle: Option<String> = db
        .query_row(
            "SELECT evidence FROM poll_source_evidence WHERE invocation=?",
            [&id],
            |r| r.get(0),
        )
        .optional()
        .map_err(internal)?;
    let cycle = cycle
        .map(|v| serde_json::from_str::<Value>(&v))
        .transpose()
        .map_err(internal)?;
    Ok(Json(
        json!({"source_binding":cycle,"invocation":rec,"source":source,"parent":parent,"trigger":trigger,"step":step,"worker":worker,"connector":crate::connectors::binding(&db,&id).map_err(internal)?.map(|v|v["revision"].clone())}),
    ))
}
pub async fn uses(
    State(hub): State<Hub>,
    Extension(actor): Extension<Actor>,
    Path(id): Path<String>,
    Query(f): Query<Filter>,
) -> Result<Json<Value>, HttpError> {
    let db = hub.db.lock().expect("database lock");
    let participant = if let Actor::Participant(p) = &actor {
        Some(p)
    } else {
        None
    };
    let mut stmt=db.prepare("SELECT c.rowid,c.id,c.state FROM calls c JOIN jobs j ON j.id=c.job WHERE (tool_revision=?1 OR tool_set=?1 OR composition=?1) AND c.rowid>?2 AND (?3 OR j.owner=?4 OR EXISTS(SELECT 1 FROM handoffs WHERE invocation=c.id AND recipient=?4)) ORDER BY c.rowid LIMIT 100").map_err(internal)?;
    let pins=stmt.query_map(params![id,f.after.unwrap_or(0),matches!(actor,Actor::Operator),participant],|r|Ok(json!({"cursor":r.get::<_,i64>(0)?,"invocation":r.get::<_,String>(1)?,"state":r.get::<_,String>(2)?}))).map_err(internal)?.collect::<rusqlite::Result<Vec<_>>>().map_err(internal)?;
    let mut stmt=db.prepare("SELECT receiver,tool,generation FROM serving_revisions b JOIN tool_bindings t USING(receiver,tool,revision) WHERE (b.revision=?1 OR b.composition=?1) AND (?2 OR EXISTS(SELECT 1 FROM participants p JOIN agent_actions a ON a.role=p.role WHERE p.id=?3 AND p.receiver=b.receiver AND a.tool=b.tool)) ORDER BY receiver,tool LIMIT 100").map_err(internal)?;
    let bindings=stmt.query_map(params![id,matches!(actor,Actor::Operator),participant],|r|Ok(json!({"receiver":r.get::<_,String>(0)?,"tool":r.get::<_,String>(1)?,"generation":r.get::<_,i64>(2)?}))).map_err(internal)?.collect::<rusqlite::Result<Vec<_>>>().map_err(internal)?;
    Ok(Json(
        json!({"revision":id,"configured":bindings,"invocations":pins}),
    ))
}
pub fn granted_tools(db: &Connection, participant: &str, job: &str) -> store::Result<Vec<Value>> {
    let mut stmt=db.prepare("SELECT DISTINCT t.definition FROM grants g JOIN tools t ON t.id=g.tool JOIN job_tool_sources j ON j.tool=t.id
        JOIN jobs context ON context.id=j.job AND context.owner=g.recipient WHERE j.job=? AND g.recipient=? AND (g.job IS NULL OR g.job=j.job)
        AND g.revoked_by IS NULL AND g.used_by IS NULL AND (g.expires IS NULL OR g.expires>unixepoch()) ORDER BY t.id")?;
    let rows = stmt.query_map(params![job, participant], |r| r.get::<_, String>(0))?;
    let mut tools = Vec::new();
    for r in rows {
        let mut tool: Value = serde_json::from_str(&r?)?;
        if tool["id"] == "case.publish.v1" {
            // Publication already accepts this field. Advertise it in the
            // assignment snapshot without changing the immutable tool seed.
            tool["input_schema"]["properties"]["preflight"] = json!({
                "type":"string",
                "description":"Passing Compile receipt for the exact reviewed candidate, when required by the publication grant."
            });
        }
        tools.push(tool);
    }
    Ok(tools)
}
pub async fn actions(
    State(hub): State<Hub>,
    Extension(actor): Extension<Actor>,
    Path(job): Path<String>,
) -> Result<Json<Vec<Value>>, HttpError> {
    let db = hub.db.lock().expect("database lock");
    if !actor.job(&db, &job).map_err(internal)? {
        return Err(forbidden());
    }
    let mut stmt=db.prepare("SELECT t.definition FROM tools t JOIN job_tool_sources j ON j.tool=t.id WHERE j.job=? ORDER BY t.id").map_err(internal)?;
    let rows = stmt
        .query_map([&job], |r| r.get::<_, String>(0))
        .map_err(internal)?;
    let scoped = if let Actor::Participant(p) = &actor {
        granted_tools(&db, p, &job).map_err(internal)?
    } else {
        vec![]
    };
    let mut result = Vec::new();
    for row in rows {
        let def: Value = serde_json::from_str(&row.map_err(internal)?).map_err(internal)?;
        let tool = def["id"].as_str().unwrap();
        if actor
            .action(&db, &job, tool, &Value::Null)
            .map_err(internal)?
        {
            result.push(json!({"tool":def,"access":"shared"}))
        } else if let Some(granted) = scoped.iter().find(|v| v["id"] == tool) {
            result.push(json!({"tool":granted,"access":"scoped_grant"}))
        }
    }
    Ok(Json(result))
}
