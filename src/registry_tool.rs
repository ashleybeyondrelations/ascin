use crate::{
    store::{Result, Work},
    HttpError,
};
use rusqlite::{params, Connection, OptionalExtension};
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

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AgentProfile {
    model: String,
    effort: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ScopedRole {
    name: String,
    purpose: String,
    handoff: String,
    receiver: String,
    job_type: String,
    source_set: String,
    profile: String,
    actions: Vec<String>,
    completion: String,
}

fn register_scoped_role(tx: &Connection, id: &str, definition: Value) -> Result<()> {
    let encoded = definition.to_string();
    let role: ScopedRole = serde_json::from_value(definition)?;
    if !crate::capabilities::valid_name(id)
        || role.name.trim().is_empty()
        || role.purpose.trim().is_empty()
        || role.handoff.trim().is_empty()
        || !role.actions.contains(&role.completion)
    {
        return Err("invalid scoped role or completion action".into());
    }
    if let Some(previous) = tx
        .query_row(
            "SELECT definition FROM scoped_roles WHERE role=?",
            [id],
            |r| r.get::<_, String>(0),
        )
        .optional()?
    {
        return if previous == encoded {
            Ok(())
        } else {
            Err("role revision already registered".into())
        };
    }
    let bound: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM receiver_bindings WHERE receiver=? AND job_type=? AND source_set=?)",
        params![role.receiver, role.job_type, role.source_set], |row| row.get(0))?;
    if !bound {
        return Err("source set outside receiver job binding".into());
    }
    tx.execute(
        "INSERT INTO agent_roles VALUES(?,?,?,?,?,?,?)",
        params![
            id,
            role.name,
            role.purpose,
            role.handoff,
            role.job_type,
            role.source_set,
            role.profile
        ],
    )?;
    for action in &role.actions {
        if matches!(
            action.as_str(),
            "agent.provision.v1" | "registry.register.v1" | "case.publish.v1"
        ) {
            return Err("provisioning and registration require separate admission".into());
        }
        if tx.execute("INSERT INTO agent_actions SELECT ?1,tool FROM job_actions WHERE job_type=?2 AND tool=?3",
                      params![id,role.job_type,action])? != 1 {
            return Err("action outside registered job contract".into());
        }
    }
    tx.execute(
        "INSERT INTO role_completion VALUES(?,?)",
        params![id, role.completion],
    )?;
    tx.execute("INSERT INTO scoped_roles VALUES(?,?)", params![id, encoded])?;
    Ok(())
}

pub fn run(db: &Mutex<Connection>, work: &Work) -> Result<()> {
    let Registration {
        kind,
        id,
        definition,
    } = serde_json::from_value(work.input.clone())?;
    if matches!(
        kind.as_str(),
        "source-binding" | "source-binding-change" | "queue-policy" | "agent-profile"
    ) && !crate::capabilities::valid_name(&id)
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
    let mut result = json!({"kind":kind,"id":id});
    match kind.as_str() {
        "tool-check" => registered(crate::capabilities::register_check(
            &tx,
            id.clone(),
            serde_json::from_value(definition)?,
        ))?,
        "agent-profile" => {
            let profile: AgentProfile = serde_json::from_value(definition)?;
            if [&profile.model, &profile.effort]
                .iter()
                .any(|s| s.is_empty() || s.chars().any(char::is_whitespace))
            {
                return Err("model and effort must be nonempty provider identifiers".into());
            }
            let matched = tx.execute("INSERT INTO agent_profiles(id,model,effort) VALUES(?1,?2,?3)
                ON CONFLICT(id) DO UPDATE SET id=excluded.id WHERE model=excluded.model AND effort=excluded.effort",
                params![id, profile.model, profile.effort])?;
            if matched == 0 {
                return Err("profile revision already registered with different settings".into());
            }
        }
        "scoped-role" => register_scoped_role(&tx, &id, definition)?,
        "consumer-role" => registered(crate::capabilities::register_role(
            &tx,
            id.clone(),
            serde_json::from_value(definition)?,
        ))?,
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
            tx.execute("INSERT INTO shared_sources(receiver,job_type,source_set,selected) VALUES(?1,?2,?3,?3) ON CONFLICT DO NOTHING",params![b.receiver,b.job_type,id])?;
            let generation:u64=tx.query_row("SELECT generation FROM shared_sources WHERE receiver=? AND job_type=? AND source_set=? AND selected=source_set",params![b.receiver,b.job_type,id],|r|r.get(0)).optional()?.ok_or("binding changed; use its current generation")?;
            result["generation"] = generation.into();
        }
        "source-binding-change" => {
            #[derive(Deserialize)]
            #[serde(deny_unknown_fields)]
            struct Change {
                receiver: String,
                job_type: String,
                expected_generation: u64,
                selected: Value,
            }
            let b: Change = serde_json::from_value(definition)?;
            let next = match &b.selected {
                Value::Null => None,
                Value::String(s) if crate::capabilities::valid_name(s) => Some(s),
                _ => return Err("selected must be a SourceSet ID or null".into()),
            };
            let generation:u64=tx.query_row("UPDATE shared_sources SET selected=?1,generation=generation+1 WHERE receiver=?2 AND job_type=?3 AND source_set=?4 AND generation=?5 AND selected IS NOT ?1 RETURNING generation",
                params![next,b.receiver,b.job_type,id,b.expected_generation],|r|r.get(0)).optional()?.ok_or("stale or unchanged source binding")?;
            result["generation"] = generation.into();
            result["selected"] = b.selected;
        }
        "queue-policy" => {
            let d: Deadline = serde_json::from_value(definition)?;
            if tx.execute("INSERT INTO queue_defaults VALUES(?1,?2) ON CONFLICT(tool) DO UPDATE SET tool=excluded.tool WHERE default_start_ms=?2",params![id,d.default_start_ms])?!=1{return Err("tool already has a different queue policy".into())}
        }
        _ => return Err("unknown registration kind".into()),
    }
    crate::revisions::completed(&tx, &work.id, &result)?;
    tx.commit()?;
    Ok(())
}
