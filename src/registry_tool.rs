use crate::{
    store::{Result, Work},
    HttpError,
};
use rusqlite::{params, Connection};
use serde::Deserialize;
use serde_json::{json, Value};
use std::sync::Mutex;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Registration {
    kind: String,
    id: String,
    definition: Value,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Connector {
    revision: u32,
    binding: crate::connectors::Binding,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ConnectorOperation {
    receiver: String,
    contract: crate::connectors::Operation,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Deadline {
    default_start_ms: u32,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SourceBinding {
    receiver: String,
    job_type: String,
}

pub fn run(db: &Mutex<Connection>, work: &Work) -> Result<()> {
    let Registration {
        kind,
        id,
        definition,
    } = serde_json::from_value(work.input.clone())?;
    if matches!(kind.as_str(), "source-binding" | "queue-policy")
        && !crate::capabilities::valid_name(&id)
    {
        return Err("invalid registered ID".into());
    }
    let mut db = db.lock().expect("database lock");
    let tx = db.transaction()?;
    // Internal dispatch paths also have to carry an admitted principal.
    let caller: Option<String> =
        tx.query_row("SELECT caller FROM calls WHERE id=?", [&work.id], |r| {
            r.get(0)
        })?;
    if caller.is_none() {
        return Err("registration requires a caller".into());
    }
    fn registered(result: std::result::Result<(), HttpError>) -> Result<()> {
        Ok(result.map_err(|e| e.1)?)
    }
    match kind.as_str() {
        "worker" => registered(crate::workers::register_in(
            &tx,
            id.clone(),
            serde_json::from_value(definition)?,
        ))?,
        "connector" => {
            let c: Connector = serde_json::from_value(definition)?;
            registered(crate::connectors::register_in(
                &tx,
                id.clone(),
                c.revision,
                c.binding,
            ))?;
        }
        "connector-operation" => {
            let op: ConnectorOperation = serde_json::from_value(definition)?;
            registered(crate::connectors::operation_in(
                &tx,
                op.receiver,
                id.clone(),
                op.contract,
            ))?;
        }
        "chain" => registered(crate::chains::register_in(
            &tx,
            id.clone(),
            serde_json::from_value(definition)?,
        ))?,
        "source-set" => registered(crate::source_sets::register_in(
            &tx,
            id.clone(),
            serde_json::from_value(definition)?,
        ))?,
        "source-binding" => {
            let b: SourceBinding = serde_json::from_value(definition)?;
            tx.execute("INSERT INTO shared_sources(receiver,job_type,source_set) VALUES(?,?,?) ON CONFLICT DO NOTHING",params![b.receiver,b.job_type,id])?;
        }
        "queue-policy" => {
            let d: Deadline = serde_json::from_value(definition)?;
            if tx.execute("INSERT INTO queue_defaults VALUES(?1,?2) ON CONFLICT(tool) DO UPDATE SET tool=excluded.tool WHERE default_start_ms=?2",params![id,d.default_start_ms])?!=1{return Err("tool already has a different queue policy".into())}
        }
        _ => return Err("unknown registration kind".into()),
    }
    crate::revisions::completed(&tx, &work.id, &json!({"kind":kind,"id":id}))?;
    tx.commit()?;
    Ok(())
}
