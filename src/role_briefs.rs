//! Resolve instruction revisions within the dispatcher's existing worker contracts.
use crate::{
    internal,
    participants::{forbidden, Actor},
    HttpError, Hub,
};
use axum::{extract::State, Extension, Json};
use rusqlite::{params, Connection};
use serde_json::{json, Map, Value};

fn family(id: &str) -> Option<&str> {
    let (family, number) = id.rsplit_once(".v")?;
    (!family.is_empty()
        && !number.is_empty()
        && !number.starts_with('0')
        && number.bytes().all(|c| c.is_ascii_digit()))
    .then_some(family)
}

fn compatible(
    db: &Connection,
    role: &str,
    exact: Option<&str>,
) -> rusqlite::Result<Option<String>> {
    let Some(base) = family(role) else {
        return Ok(None);
    };
    let (first, last) = match exact {
        Some(id) if family(id) == Some(base) => (id.to_owned(), id.to_owned()),
        Some(_) => return Ok(None),
        None => (format!("{base}.v"), format!("{base}.w")),
    };
    // All contract fields other than the two briefing strings must agree.
    // Actions are a set, so compare their registered rows independently of input order.
    let mut stmt = db.prepare_cached(
        "SELECT n.role FROM scoped_roles b JOIN scoped_roles n ON n.role BETWEEN ?2 AND ?3
         WHERE b.role=?1 AND json_remove(n.definition,'$.purpose','$.handoff','$.actions')
                            =json_remove(b.definition,'$.purpose','$.handoff','$.actions')
         AND NOT EXISTS (SELECT tool FROM agent_actions WHERE role=b.role
                         EXCEPT SELECT tool FROM agent_actions WHERE role=n.role)
         AND NOT EXISTS (SELECT tool FROM agent_actions WHERE role=n.role
                         EXCEPT SELECT tool FROM agent_actions WHERE role=b.role)
         ORDER BY length(n.role) DESC, n.role DESC",
    )?;
    // Canonical positive decimal suffixes sort numerically by length, then by digits.
    for row in stmt.query_map(params![role, first, last], |row| row.get::<_, String>(0))? {
        let id = row?;
        if family(&id) == Some(base) {
            return Ok(Some(id));
        }
    }
    Ok(None)
}

pub async fn resolve(
    State(hub): State<Hub>,
    Extension(actor): Extension<Actor>,
) -> Result<Json<Value>, HttpError> {
    let Actor::Participant(dispatcher) = actor else {
        return Err(forbidden());
    };
    let db = hub.db.lock().expect("database lock");
    let mut workers = db
        .prepare(
            "SELECT p.id,p.role FROM dispatch_grants g JOIN participants p ON p.id=g.worker
         JOIN role_completion c ON c.role=p.role
         WHERE g.dispatcher=? AND g.active AND c.tool='case.report.v1'",
        )
        .map_err(internal)?;
    let rows = workers
        .query_map([dispatcher], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })
        .map_err(internal)?;
    let mut bindings = Map::new();
    for row in rows {
        let (worker, role) = row.map_err(internal)?;
        if let Some(latest) = compatible(&db, &role, None).map_err(internal)? {
            bindings.insert(worker, json!({"role": role, "brief_revision": latest}));
        }
    }
    Ok(Json(Value::Object(bindings)))
}

/// Called inside occurrence admission, before a provisioning worker can claim the assignment.
pub fn pin(db: &Connection, assignment: &str, role: &str, brief: &str) -> Result<(), HttpError> {
    if compatible(db, role, Some(brief))
        .map_err(internal)?
        .is_none()
    {
        return Err(forbidden());
    }
    let updated = db.execute(
        "UPDATE assignments SET settings=(SELECT json_set(assignments.settings,
             '$.brief_revision',id,'$.purpose',purpose,'$.handoff',handoff) FROM agent_roles WHERE id=?1)
         WHERE invocation=?2 AND json_extract(settings,'$.id')=?3",
        params![brief, assignment, role]
    ).map_err(internal)?;
    if updated != 1 {
        return Err(internal("missing admitted assignment for role brief"));
    }
    Ok(())
}
