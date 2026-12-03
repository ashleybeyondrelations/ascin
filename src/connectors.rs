use crate::{internal, receiver, store::Admission, validate_id, HttpError, Hub};
use axum::{
    extract::{Path, State},
    http::{HeaderMap, StatusCode, Uri},
    Json,
};
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Binding {
    endpoint: String,
    credential_ref: String,
    expected_site: Option<String>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Evidence {
    connected: bool,
    reported_site: Option<String>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Select {
    expected_serving: Option<u32>,
    identity_evidence: Option<String>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Name {
    display_name: String,
}

fn writable(db: &Connection) -> Result<(), HttpError> {
    if crate::rollout::paused(db).map_err(internal)? {
        Err(crate::draining())
    } else {
        Ok(())
    }
}
fn conflict() -> HttpError {
    (
        StatusCode::CONFLICT,
        "binding revision, readiness or selection differs".into(),
    )
}

pub async fn register(
    State(hub): State<Hub>,
    Path((receiver, revision)): Path<(String, u32)>,
    Json(s): Json<Binding>,
) -> Result<StatusCode, HttpError> {
    let mut db = hub.db.lock().expect("database lock");
    let tx = db.transaction().map_err(internal)?;
    register_in(&tx, receiver, revision, s)?;
    tx.commit().map_err(internal)?;
    Ok(StatusCode::NO_CONTENT)
}
pub(crate) fn register_in(
    tx: &rusqlite::Connection,
    receiver: String,
    revision: u32,
    s: Binding,
) -> Result<(), HttpError> {
    validate_id(&receiver)?;
    let uri: Uri = s
        .endpoint
        .parse()
        .map_err(|_| (StatusCode::BAD_REQUEST, "invalid endpoint".into()))?;
    if revision == 0
        || uri.scheme_str() != Some("https")
        || uri.authority().is_none_or(|a| a.as_str().contains('@'))
        || uri.query().is_some()
        || s.credential_ref.is_empty()
        || !s
            .credential_ref
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_')
        || s.expected_site.as_ref().is_some_and(|s| s.is_empty())
    {
        return Err((
            StatusCode::BAD_REQUEST,
            "expected HTTPS endpoint, credential reference and valid site identity".into(),
        ));
    }
    writable(tx)?;
    tx.execute(
        "INSERT OR IGNORE INTO connector_receivers(receiver,display_name) VALUES(?1,?1)",
        [&receiver],
    )
    .map_err(internal)?;
    tx.execute("INSERT OR IGNORE INTO receiver_bindings VALUES(?,'ascin.monitor.v1','ascin.no-sources.v1')",[&receiver]).map_err(internal)?;
    let n=tx.execute("INSERT INTO connector_bindings(receiver,revision,spec) VALUES(?1,?2,?3) ON CONFLICT(receiver,revision) DO UPDATE SET spec=excluded.spec WHERE spec=?3",params![receiver,revision,serde_json::to_string(&s).map_err(internal)?]).map_err(internal)?;
    if n == 0 {
        return Err(conflict());
    }
    Ok(())
}
pub async fn rename(
    State(hub): State<Hub>,
    Path(receiver): Path<String>,
    Json(s): Json<Name>,
) -> Result<StatusCode, HttpError> {
    let db = hub.db.lock().expect("database lock");
    writable(&db)?;
    if s.display_name.trim().is_empty()
        || db
            .execute(
                "UPDATE connector_receivers SET display_name=? WHERE receiver=?",
                params![s.display_name, receiver],
            )
            .map_err(internal)?
            == 0
    {
        return Err(conflict());
    }
    Ok(StatusCode::NO_CONTENT)
}
pub async fn bindings(
    State(hub): State<Hub>,
    Path(receiver): Path<String>,
    headers: HeaderMap,
) -> Result<Json<Vec<Value>>, HttpError> {
    let db = hub.db.lock().expect("database lock");
    receiver::authenticate(&db, &receiver, &headers)?;
    let mut stmt=db.prepare("SELECT b.revision,b.spec,b.connected,b.reported_site,b.confirmation,b.revoked,r.serving,r.display_name,
        b.connected AND coalesce(b.checked_until>unixepoch(),0) AND NOT b.revoked
        FROM connector_bindings b JOIN connector_receivers r USING(receiver) WHERE receiver=? ORDER BY revision").map_err(internal)?;
    let rows=stmt.query_map([receiver],|r|Ok((r.get::<_,String>(1)?,json!({"revision":r.get::<_,i64>(0)?,"connected":r.get::<_,bool>(2)?,"reported_site":r.get::<_,Option<String>>(3)?,"confirmation":r.get::<_,Option<String>>(4)?,"revoked":r.get::<_,bool>(5)?,"serving":r.get::<_,Option<i64>>(6)?,"display_name":r.get::<_,String>(7)?,"healthy":r.get::<_,bool>(8)?})))).map_err(internal)?;
    let mut out = Vec::new();
    for r in rows {
        let (raw, mut v) = r.map_err(internal)?;
        v["spec"] = serde_json::from_str(&raw).map_err(internal)?;
        out.push(v)
    }
    Ok(Json(out))
}
pub async fn report(
    State(hub): State<Hub>,
    Path((receiver, rev)): Path<(String, u32)>,
    headers: HeaderMap,
    Json(e): Json<Evidence>,
) -> Result<StatusCode, HttpError> {
    let db = hub.db.lock().expect("database lock");
    receiver::authenticate(&db, &receiver, &headers)?;
    writable(&db)?;
    if db.execute("UPDATE connector_bindings SET checked_until=unixepoch()+90,connected=?1,reported_site=?2,confirmation=CASE WHEN connected=?1 AND reported_site IS ?2 THEN confirmation ELSE NULL END WHERE receiver=?3 AND revision=?4 AND revoked=0",params![e.connected,e.reported_site,receiver,rev]).map_err(internal)?==0{return Err(conflict())}
    Ok(StatusCode::NO_CONTENT)
}
pub async fn select(
    State(hub): State<Hub>,
    Path((receiver, rev)): Path<(String, u32)>,
    Json(s): Json<Select>,
) -> Result<StatusCode, HttpError> {
    let mut db = hub.db.lock().expect("database lock");
    let tx = db.transaction().map_err(internal)?;
    writable(&tx)?;
    let eligible=tx.execute("UPDATE connector_bindings SET confirmation=CASE WHEN json_extract(spec,'$.expected_site') IS NULL THEN 'connectivity' WHEN reported_site IS NOT NULL THEN 'connector' ELSE ?3 END
        WHERE receiver=?1 AND revision=?2 AND connected AND checked_until>unixepoch() AND NOT revoked AND
        (json_extract(spec,'$.expected_site') IS NULL OR reported_site=json_extract(spec,'$.expected_site') OR (reported_site IS NULL AND length(trim(?3))>0))",
        params![receiver,rev,s.identity_evidence]).map_err(internal)?;
    if eligible!=1 || tx.execute("UPDATE connector_receivers SET serving=?1 WHERE receiver=?2 AND (serving IS ?3 OR serving=?1)",params![rev,receiver,s.expected_serving]).map_err(internal)?!=1{return Err(conflict())}
    tx.commit().map_err(internal)?;
    Ok(StatusCode::NO_CONTENT)
}
pub async fn revoke(
    State(hub): State<Hub>,
    Path((receiver, rev)): Path<(String, u32)>,
) -> Result<StatusCode, HttpError> {
    let mut db = hub.db.lock().expect("database lock");
    let tx = db.transaction().map_err(internal)?;
    writable(&tx)?;
    if tx.execute("UPDATE connector_bindings SET revoked=1,confirmation=NULL WHERE receiver=? AND revision=?",params![receiver,rev]).map_err(internal)?==0{return Err(conflict())}
    tx.execute("UPDATE calls SET state='failed',detail='Connector binding revoked' WHERE state='remote-queued' AND id IN (SELECT invocation FROM connector_pins WHERE receiver=? AND revision=?)",params![receiver,rev]).map_err(internal)?;
    tx.commit().map_err(internal)?;
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Operation {
    description: String,
    input_schema: crate::schema::Schema,
    output_schema: crate::schema::Schema,
}

pub async fn operation(
    State(hub): State<Hub>,
    Path((receiver, id)): Path<(String, String)>,
    Json(spec): Json<Operation>,
) -> Result<StatusCode, HttpError> {
    let mut db = hub.db.lock().expect("database lock");
    let tx = db.transaction().map_err(internal)?;
    operation_in(&tx, receiver, id, spec)?;
    tx.commit().map_err(internal)?;
    Ok(StatusCode::NO_CONTENT)
}
pub fn operation_in(
    tx: &Connection,
    receiver: String,
    id: String,
    spec: Operation,
) -> Result<(), HttpError> {
    let invalid = |message: String| (StatusCode::BAD_REQUEST, message);
    if !crate::capabilities::valid_name(&id)
        || spec.description.trim().is_empty()
        || spec.description.len() > 1024
    {
        return Err(invalid(
            "a versioned tool name and description are required".into(),
        ));
    }
    for schema in [&spec.input_schema, &spec.output_schema] {
        schema.check().map_err(|e| invalid(e.to_string()))?;
    }
    let input = serde_json::to_value(spec.input_schema).map_err(internal)?;
    if input["type"] != "object" {
        return Err(invalid("operation input must be an object".into()));
    }
    let tool = crate::store::Tool {
        id: id.clone(),
        description: spec.description,
        program: "@receiver".into(),
        args: vec![],
        output_binary: None,
        protocol: Some("receiver-json.v1".into()),
        input_schema: Some(input),
        output_schema: Some(spec.output_schema),
        artifact_field: None,
    };
    writable(tx)?;
    let definition = serde_json::to_string(&tool).map_err(internal)?;
    let changed=tx.execute("INSERT INTO tools VALUES(?1,?2) ON CONFLICT(id) DO UPDATE SET id=excluded.id WHERE definition=?2",params![id,definition]).map_err(internal)?;
    if changed != 1 {
        return Err(conflict());
    }
    if !tx
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM connector_receivers WHERE receiver=?)",
            [&receiver],
            |r| r.get::<_, bool>(0),
        )
        .map_err(internal)?
    {
        return Err(conflict());
    }
    tx.execute(
        "INSERT OR IGNORE INTO receiver_operations VALUES(?,?)",
        params![receiver, id],
    )
    .map_err(internal)?;
    tx.execute(
        "INSERT OR IGNORE INTO job_actions VALUES('ascin.monitor.v1',?,'','')",
        [id],
    )
    .map_err(internal)?;
    Ok(())
}

pub async fn resolve(
    State(hub): State<Hub>,
    axum::Extension(actor): axum::Extension<crate::participants::Actor>,
    Path(receiver): Path<String>,
) -> Result<Json<Value>, HttpError> {
    let db = hub.db.lock().expect("database lock");
    if let crate::participants::Actor::Participant(p) = actor {
        if !db
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM participants WHERE id=? AND receiver=?)",
                params![p, receiver],
                |r| r.get::<_, bool>(0),
            )
            .map_err(internal)?
        {
            return Err(crate::participants::forbidden());
        }
    }
    let (name, serving): (String, Option<u32>) = db
        .query_row(
            "SELECT display_name,serving FROM connector_receivers WHERE receiver=?",
            [&receiver],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()
        .map_err(internal)?
        .ok_or_else(crate::participants::forbidden)?;
    let mut stmt=db.prepare("SELECT revision,json_extract(spec,'$.endpoint'),json_extract(spec,'$.expected_site'),reported_site,coalesce(connected AND checked_until>unixepoch(),0),confirmation,revoked FROM connector_bindings WHERE receiver=? ORDER BY revision DESC LIMIT 100").map_err(internal)?;
    let rows=stmt.query_map([&receiver],|r|Ok(json!({"revision":r.get::<_,u32>(0)?,"endpoint":r.get::<_,String>(1)?,"expected_site":r.get::<_,Option<String>>(2)?,"reported_site":r.get::<_,Option<String>>(3)?,"online":r.get::<_,bool>(4)?,"confirmation":r.get::<_,Option<String>>(5)?,"revoked":r.get::<_,bool>(6)?}))).map_err(internal)?;
    Ok(Json(
        json!({"id":receiver,"name":name,"serving":serving,"bindings":rows.collect::<rusqlite::Result<Vec<_>>>().map_err(internal)?}),
    ))
}

pub fn pin(
    db: &Connection,
    id: &str,
    tool: &str,
    job: &str,
    input: &Value,
) -> rusqlite::Result<Option<Admission>> {
    let valid = match tool {
        "monitor.health.v1" => input.as_object().is_some_and(|o| o.is_empty()),
        "monitor.interval.v1" => {
            input.as_object().is_some_and(|o| o.len() == 2)
                && input["expected_revision"].as_u64().is_some()
                && input["seconds"]
                    .as_u64()
                    .is_some_and(|s| (1..=86400).contains(&s))
        }
        _ => {
            let raw:Option<String>=db.query_row("SELECT definition FROM tools WHERE id=? AND json_extract(definition,'$.protocol')='receiver-json.v1'",[tool],|r|r.get(0)).optional()?;
            let Some(raw) = raw else { return Ok(None) };
            let registered=db.query_row("SELECT EXISTS(SELECT 1 FROM receiver_operations o JOIN call_context c ON c.receiver=o.receiver WHERE c.id=? AND o.tool=?)",params![id,tool],|r|r.get::<_,bool>(0))?;
            if !registered {
                return Ok(Some(Admission::Forbidden));
            }
            let recipe = serde_json::from_str(&raw).map_err(|_| rusqlite::Error::InvalidQuery)?;
            crate::capabilities::validate_input(&recipe, input).is_ok()
        }
    };
    if !valid {
        return Ok(Some(Admission::BadInput));
    }
    let n=db.execute("INSERT INTO connector_pins SELECT ?1,b.receiver,b.revision FROM connector_receivers r JOIN call_context j ON j.receiver=r.receiver
        JOIN connector_bindings b ON b.receiver=r.receiver AND b.revision=r.serving JOIN receiver_credentials c ON c.receiver=r.receiver
        WHERE j.job=?2 AND j.id=?1 AND b.connected AND b.checked_until>unixepoch() AND b.confirmation IS NOT NULL AND NOT b.revoked",params![id,job])?;
    if n == 0 {
        return Ok(Some(Admission::Unselected));
    }
    db.execute("UPDATE calls SET state='remote-queued' WHERE id=?", [id])?;
    Ok(None)
}
pub fn binding(db: &Connection, id: &str) -> rusqlite::Result<Option<Value>> {
    db.query_row("SELECT b.revision,b.spec FROM connector_pins p JOIN connector_bindings b USING(receiver,revision) WHERE p.invocation=?",[id],|r|{
        let s:String=r.get(1)?;Ok(json!({"revision":r.get::<_,u32>(0)?,"spec":serde_json::from_str::<Value>(&s).map_err(|_|rusqlite::Error::InvalidQuery)?}))
    }).optional()
}
