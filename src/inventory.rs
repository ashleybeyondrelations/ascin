use crate::{
    internal, objects,
    participants::{forbidden, Actor},
    validate_id, HttpError, Hub,
};
use axum::{
    extract::{Path, State},
    http::StatusCode,
    Extension, Json,
};
use rusqlite::{params, OptionalExtension};
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Preview {
    inventory: String,
    rows: String,
    match_field: String,
    target_kind: String,
    target_schema: u32,
    objects: Vec<String>,
    fields: BTreeMap<String, String>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Apply {
    digest: String,
    signature: String,
}

pub async fn preview(
    State(hub): State<Hub>,
    Extension(actor): Extension<Actor>,
    Path(id): Path<String>,
    Json(s): Json<Preview>,
) -> Result<Json<Value>, HttpError> {
    validate_id(&id)?;
    if s.objects.len() > 256 || s.fields.is_empty() {
        return Err((
            StatusCode::BAD_REQUEST,
            "expected up to 256 objects and mapped fields".into(),
        ));
    }
    let mut db = hub.db.lock().expect("database lock");
    let tx = db.transaction().map_err(internal)?;
    if crate::rollout::paused(&tx).map_err(internal)? {
        return Err(crate::draining());
    }
    let source = objects::instance(&tx, &s.inventory, &actor)?;
    let rows = source["fields"]
        .pointer(&s.rows)
        .and_then(Value::as_array)
        .ok_or((
            StatusCode::BAD_REQUEST,
            "inventory must resolve to rows".into(),
        ))?;
    let mut proposals = BTreeMap::new();
    for object in s.objects {
        let current = objects::instance(&tx, &object, &actor)?;
        if current["kind"] != s.target_kind {
            return Err(forbidden());
        }
        let matched: Vec<_> = rows
            .iter()
            .filter(|r| r.get(&s.match_field).and_then(Value::as_str) == Some(object.as_str()))
            .collect();
        let proposal = if let [row] = matched.as_slice() {
            let mut fields = current["fields"].clone();
            let mut complete = true;
            for (k, pointer) in &s.fields {
                if let Some(v) = row.pointer(pointer) {
                    fields[k] = v.clone()
                } else {
                    complete = false
                }
            }
            if complete {
                json!({"kind":s.target_kind,"schema_revision":s.target_schema,"expected_revision":current["revision"],"fields":fields})
            } else {
                Value::Null
            }
        } else {
            Value::Null
        };
        proposals.insert(object, proposal);
    }
    let body = json!({"inventory":s.inventory,"inventory_revision":source["revision"],"proposals":proposals});
    let raw = body.to_string();
    let digest = format!("{:x}", Sha256::digest(raw.as_bytes()));
    let n=tx.execute("INSERT INTO migration_previews(id,owner,digest,document) VALUES(?1,?2,?3,?4) ON CONFLICT(id) DO UPDATE SET id=excluded.id WHERE owner=?2 AND digest=?3",params![id,actor.label(),digest,raw]).map_err(internal)?;
    if n == 0 {
        return Err((
            StatusCode::CONFLICT,
            "preview ID already names a different document".into(),
        ));
    }
    tx.commit().map_err(internal)?;
    Ok(Json(json!({"id":id,"digest":digest,"document":body})))
}
pub async fn apply(
    State(hub): State<Hub>,
    Extension(actor): Extension<Actor>,
    Path(id): Path<String>,
    Json(req): Json<Apply>,
) -> Result<Json<Value>, HttpError> {
    validate_id(&id)?;
    let mut db = hub.db.lock().expect("database lock");
    let mut tx = db.transaction().map_err(internal)?;
    if crate::rollout::paused(&tx).map_err(internal)? {
        return Err(crate::draining());
    }
    let (raw, outcome): (String, Option<String>) = tx
        .query_row(
            "SELECT document,outcome FROM migration_previews WHERE id=? AND owner=? AND digest=?",
            params![id, actor.label(), req.digest],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()
        .map_err(internal)?
        .ok_or_else(forbidden)?;
    if let Some(result) = outcome {
        return Ok(Json(serde_json::from_str(&result).map_err(internal)?));
    }
    let decision = json!({"action":"instances.migrate.v1","preview":id,"digest":req.digest,"owner":actor.label()});
    let signer = crate::revisions::authorize(
        &hub.state,
        &format!("inventory-{id}"),
        &decision,
        &req.signature,
    )
    .map_err(|_| forbidden())?;
    let body: Value = serde_json::from_str(&raw).map_err(internal)?;
    let mut results = BTreeMap::new();
    for (object, proposal) in body["proposals"].as_object().ok_or_else(forbidden)? {
        let result = if proposal.is_null() {
            json!({"state":"pending"})
        } else {
            let save = tx.savepoint().map_err(internal)?;
            match objects::update(
                &save,
                &actor,
                object,
                serde_json::from_value(proposal.clone()).map_err(internal)?,
            ) {
                Ok(v) => {
                    save.commit().map_err(internal)?;
                    json!({"state":"applied","object":v})
                }
                Err((code, reason)) => {
                    json!({"state":"unapplied","status":code.as_u16(),"reason":reason})
                }
            }
        };
        results.insert(object, result);
    }
    let result = json!({"digest":req.digest,"signer":signer,"outcomes":results});
    tx.execute(
        "UPDATE migration_previews SET outcome=? WHERE id=?",
        params![result.to_string(), id],
    )
    .map_err(internal)?;
    tx.commit().map_err(internal)?;
    Ok(Json(result))
}
