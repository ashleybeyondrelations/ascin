use crate::{
    internal,
    participants::{forbidden, Actor},
    schema::Schema,
    validate_id, HttpError, Hub,
};
use axum::{
    extract::{Path, Query, State},
    http::StatusCode,
    Extension, Json,
};
use rusqlite::{params, Connection, OptionalExtension};
use serde::Deserialize;
use serde_json::{json, Value};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Kind {
    readiness: Option<Readiness>,
    schema: Schema,
    writer_role: String,
    expected_default: Option<u32>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Readiness {
    receiver_field: String,
    site_field: String,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Update {
    kind: String,
    schema_revision: Option<u32>,
    expected_revision: u32,
    fields: Value,
}

fn conflict(s: &str) -> HttpError {
    (StatusCode::CONFLICT, s.to_string())
}
fn bad(e: impl std::fmt::Display) -> HttpError {
    (StatusCode::BAD_REQUEST, e.to_string())
}
fn writable(db: &Connection) -> Result<(), HttpError> {
    if crate::rollout::paused(db).map_err(internal)? {
        Err(crate::draining())
    } else {
        Ok(())
    }
}

pub async fn register(
    State(hub): State<Hub>,
    Path((kind, rev)): Path<(String, u32)>,
    Json(body): Json<Kind>,
) -> Result<StatusCode, HttpError> {
    validate_id(&kind)?;
    body.schema.check().map_err(bad)?;
    let schema = serde_json::to_string(&body.schema).map_err(internal)?;
    if rev == 0 || serde_json::to_value(&body.schema).map_err(internal)?["type"] != "object" {
        return Err(bad("expected a positive revision and object schema"));
    }
    let mut db = hub.db.lock().expect("database lock");
    let tx = db.transaction().map_err(internal)?;
    writable(&tx)?;
    let prior: Option<u32> = tx
        .query_row(
            "SELECT revision FROM kind_defaults WHERE kind=?",
            [&kind],
            |r| r.get(0),
        )
        .optional()
        .map_err(internal)?;
    if prior != body.expected_default && prior != Some(rev) {
        return Err(conflict("registration default changed"));
    }
    let inserted=tx.execute("INSERT INTO kinds SELECT ?1,?2,?3,id FROM agent_roles WHERE id=?4
        ON CONFLICT(kind,revision) DO UPDATE SET kind=excluded.kind WHERE schema=?3 AND writer_role=?4",
        params![kind,rev,schema,body.writer_role]).map_err(internal)?;
    if inserted == 0 {
        return Err(conflict("unknown role or different immutable schema"));
    }
    let policy = body
        .readiness
        .map(|r| json!({"receiver_field":r.receiver_field,"site_field":r.site_field}))
        .unwrap_or(Value::Null)
        .to_string();
    if tx.execute("INSERT INTO kind_readiness VALUES(?1,?2,?3) ON CONFLICT(kind,revision) DO UPDATE SET kind=excluded.kind WHERE policy=?3",params![kind,rev,policy]).map_err(internal)?==0{return Err(conflict("immutable readiness policy differs"))}
    tx.execute("INSERT INTO kind_defaults VALUES(?,?) ON CONFLICT(kind) DO UPDATE SET revision=excluded.revision",params![kind,rev]).map_err(internal)?;
    tx.commit().map_err(internal)?;
    Ok(StatusCode::NO_CONTENT)
}

pub async fn kinds(
    State(hub): State<Hub>,
    Extension(actor): Extension<Actor>,
) -> Result<Json<Vec<Value>>, HttpError> {
    let p = match actor {
        Actor::Operator => None,
        Actor::Participant(id) => Some(id),
        _ => return Err(forbidden()),
    };
    let db = hub.db.lock().expect("database lock");
    let mut stmt=db.prepare("SELECT k.kind,k.revision,k.schema,k.writer_role,k.revision=d.revision FROM kinds k JOIN kind_defaults d USING(kind)
        WHERE ?1 IS NULL OR k.writer_role=(SELECT role FROM participants WHERE id=?1) ORDER BY k.kind,k.revision").map_err(internal)?;
    let rows = stmt
        .query_map([p], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, u32>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, bool>(4)?,
            ))
        })
        .map_err(internal)?;
    let mut result = Vec::new();
    for row in rows {
        let (k, v, raw, role, default) = row.map_err(internal)?;
        result.push(json!({"kind":k,"revision":v,"schema":serde_json::from_str::<Value>(&raw).map_err(internal)?,"writer_role":role,"default":default}));
    }
    Ok(Json(result))
}

pub(crate) fn instance(db: &Connection, id: &str, actor: &Actor) -> Result<Value, HttpError> {
    let operator = matches!(actor, Actor::Operator);
    let raw:Option<String>=db.query_row("SELECT json_object('id',id,'kind',kind,'schema_revision',schema_revision,'revision',revision,'owner',owner,'fields',json(fields))
        FROM instances WHERE id=? AND (? OR owner=?)",params![id,operator,actor.label()],|r|r.get(0)).optional().map_err(internal)?;
    serde_json::from_str(&raw.ok_or_else(forbidden)?).map_err(internal)
}
#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct Filter {
    kind: Option<String>,
    after: Option<String>,
}

pub async fn list(
    State(hub): State<Hub>,
    Extension(actor): Extension<Actor>,
    Query(filter): Query<Filter>,
) -> Result<Json<Vec<Value>>, HttpError> {
    let db = hub.db.lock().expect("database lock");
    let mut query = db
        .prepare(
            "SELECT id,kind,schema_revision,revision FROM instances
         WHERE id>?1 AND (?2 IS NULL OR kind=?2) AND (?3 OR owner=?4)
         ORDER BY id LIMIT 100",
        )
        .map_err(internal)?;
    let rows = query
        .query_map(
            params![
                filter.after.unwrap_or_default(),
                filter.kind,
                matches!(actor, Actor::Operator),
                actor.label()
            ],
            |row| {
                Ok(
                    json!({"id":row.get::<_,String>(0)?, "kind":row.get::<_,String>(1)?,
                  "schema_revision":row.get::<_,u32>(2)?, "revision":row.get::<_,u32>(3)?}),
                )
            },
        )
        .map_err(internal)?;
    Ok(Json(
        rows.collect::<rusqlite::Result<Vec<_>>>()
            .map_err(internal)?,
    ))
}
pub async fn get(
    State(hub): State<Hub>,
    Extension(actor): Extension<Actor>,
    Path(id): Path<String>,
) -> Result<Json<Value>, HttpError> {
    instance(&hub.db.lock().expect("database lock"), &id, &actor).map(Json)
}
pub async fn put(
    State(hub): State<Hub>,
    Extension(actor): Extension<Actor>,
    Path(id): Path<String>,
    Json(req): Json<Update>,
) -> Result<Json<Value>, HttpError> {
    validate_id(&id)?;
    let mut db = hub.db.lock().expect("database lock");
    let tx = db.transaction().map_err(internal)?;
    writable(&tx)?;
    let result = update(&tx, &actor, &id, req)?;
    tx.commit().map_err(internal)?;
    Ok(Json(result))
}
pub(crate) fn update(
    tx: &Connection,
    actor: &Actor,
    id: &str,
    req: Update,
) -> Result<Value, HttpError> {
    let p = match actor {
        Actor::Operator => None,
        Actor::Participant(id) => Some(id),
        _ => return Err(forbidden()),
    };
    let existing = tx
        .query_row(
            "SELECT schema_revision,revision,kind,owner FROM instances WHERE id=?",
            [&id],
            |r| {
                Ok((
                    r.get::<_, u32>(0)?,
                    r.get::<_, u32>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, String>(3)?,
                ))
            },
        )
        .optional()
        .map_err(internal)?;
    if let Some((_, revision, k, owner)) = &existing {
        if p.is_some() && owner != &actor.label() {
            return Err(forbidden());
        }
        if k != &req.kind || *revision != req.expected_revision {
            return Err(conflict("stale object revision or changed kind"));
        }
    } else if req.expected_revision != 0 {
        return Err(conflict("object is absent"));
    }
    let version = req.schema_revision.or(existing.map(|row| row.0));
    let (revision,raw):(u32,String)=tx.query_row("SELECT k.revision,k.schema FROM kinds k JOIN kind_defaults d USING(kind)
        WHERE k.kind=?1 AND k.revision=coalesce(?2,d.revision) AND (?3 IS NULL OR k.writer_role=(SELECT role FROM participants WHERE id=?3))",
        params![req.kind,version,p],|r|Ok((r.get(0)?,r.get(1)?))).optional().map_err(internal)?.ok_or_else(forbidden)?;
    let schema: Schema = serde_json::from_str(&raw).map_err(internal)?;
    schema.validate(&req.fields).map_err(bad)?;
    let policy: Option<String> = tx
        .query_row(
            "SELECT policy FROM kind_readiness WHERE kind=? AND revision=?",
            params![req.kind, revision],
            |r| r.get(0),
        )
        .optional()
        .map_err(internal)?;
    if let Some(raw) = policy {
        if let Some(rule) = serde_json::from_str::<Option<Readiness>>(&raw).map_err(internal)? {
            let receiver = req
                .fields
                .get(rule.receiver_field)
                .and_then(Value::as_str)
                .ok_or_else(|| bad("missing receiver reference"))?;
            let expected = req
                .fields
                .get(rule.site_field)
                .and_then(Value::as_str)
                .ok_or_else(|| bad("missing required site identity"))?;
            if !tx.query_row("SELECT EXISTS(SELECT 1 FROM connector_receivers r JOIN connector_bindings b ON b.receiver=r.receiver AND b.revision=r.serving WHERE r.receiver=? AND b.connected AND b.checked_until>unixepoch() AND NOT b.revoked AND b.confirmation IS NOT NULL AND (b.reported_site=? OR (b.reported_site IS NULL AND json_extract(b.spec,'$.expected_site')=?)))",params![receiver,expected,expected],|r|r.get::<_,bool>(0)).map_err(internal)?{return Err(conflict("verified receiver identity differs"))}
        }
    }
    tx.execute("INSERT INTO instances VALUES(?,?,?,1,?,?) ON CONFLICT(id) DO UPDATE SET schema_revision=excluded.schema_revision,revision=revision+1,fields=excluded.fields",
        params![id,req.kind,revision,actor.label(),req.fields.to_string()]).map_err(internal)?;
    instance(tx, id, actor)
}
