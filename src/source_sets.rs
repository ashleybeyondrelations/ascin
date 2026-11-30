//! Immutable source roles. Connector members bind a fixed operation and input.
use crate::{git, internal, HttpError, Hub};
use axum::{
    extract::{Path, State},
    http::StatusCode,
    Json,
};
use rusqlite::{params, OptionalExtension};
use serde::Deserialize;
use std::{
    collections::{BTreeMap, BTreeSet},
    path::PathBuf,
};

#[derive(Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct GitMember {
    repository: PathBuf,
    branch: String,
    operations: BTreeSet<String>,
}

#[derive(Deserialize)]
#[serde(untagged)]
pub enum Member {
    Git(GitMember),
    Connector(ConnectorMember),
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConnectorMember {
    kind: String,
    receiver: String,
    tool: String,
    input: serde_json::Value,
}

pub async fn register(
    State(hub): State<Hub>,
    Path(id): Path<String>,
    Json(members): Json<BTreeMap<String, Member>>,
) -> Result<StatusCode, HttpError> {
    let mut db = hub.db.lock().expect("database lock");
    let tx = db.transaction().map_err(internal)?;
    register_in(&tx, id, members)?;
    tx.commit().map_err(internal)?;
    Ok(StatusCode::NO_CONTENT)
}
pub(crate) fn register_in(
    tx: &rusqlite::Connection,
    id: String,
    members: BTreeMap<String, Member>,
) -> Result<(), HttpError> {
    let bad = |reason: &str| (StatusCode::BAD_REQUEST, reason.to_owned());
    if !crate::capabilities::valid_name(&id) || members.is_empty() || members.len() > 64 {
        return Err(bad("expected a named set with 1-64 members"));
    }
    let mut git_members = BTreeMap::new();
    let mut connectors = BTreeMap::new();
    for (role, entry) in members {
        if !crate::capabilities::valid_name(&role) {
            return Err(bad("invalid role"));
        }
        let mut member = match entry {
            Member::Git(m) => m,
            Member::Connector(m) => {
                if !matches!(m.kind.as_str(), "database" | "api") {
                    return Err(bad("invalid source kind"));
                }
                let raw:String=tx.query_row("SELECT t.definition FROM receiver_operations o JOIN tools t ON t.id=o.tool WHERE o.receiver=? AND o.tool=?",params![m.receiver,m.tool],|r|r.get(0)).map_err(|_|bad("unknown connector operation"))?;
                let tool = serde_json::from_str(&raw).map_err(internal)?;
                crate::capabilities::validate_input(&tool, &m.input)
                    .map_err(|_| bad("invalid fixed input"))?;
                connectors.insert(role, m);
                continue;
            }
        };
        if !crate::capabilities::valid_name(&role)
            || !member.repository.is_absolute()
            || !member.operations.contains("read")
            || !member
                .operations
                .iter()
                .all(|op| matches!(op.as_str(), "read" | "propose"))
        {
            return Err(bad(
                "expected a named Git role with a local repository and read/propose operations",
            ));
        }
        member.repository = member
            .repository
            .canonicalize()
            .map_err(|_| bad("repository unavailable"))?;
        git::run(&member.repository, &["check-ref-format", &member.branch])
            .map_err(|_| bad("invalid branch"))?;
        if !member.branch.starts_with("refs/heads/") || !member.repository.join(".git").exists() {
            return Err(bad("expected local Git checkout and branch"));
        }
        git::run(
            &member.repository,
            &[
                "rev-parse",
                "--verify",
                &format!("{}^{{commit}}", member.branch),
            ],
        )
        .map_err(|_| bad("branch unavailable"))?;
        git_members.insert(role, member);
    }
    crate::bridges::writable(tx)?;
    if tx
        .execute("INSERT OR IGNORE INTO source_sets VALUES(?)", [&id])
        .map_err(internal)?
        == 0
    {
        let count: usize = tx
            .query_row(
                "SELECT count(*) FROM connector_sources WHERE source_set=?",
                [&id],
                |r| r.get(0),
            )
            .map_err(internal)?;
        if count != connectors.len() {
            return Err((StatusCode::CONFLICT, "source set members differ".into()));
        }
        for (role, m) in &connectors {
            let same:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM connector_sources WHERE source_set=? AND role=? AND kind=? AND receiver=? AND tool=? AND input=?)",params![id,role,m.kind,m.receiver,m.tool,m.input.to_string()],|r|r.get(0)).map_err(internal)?;
            if !same {
                return Err((StatusCode::CONFLICT, "source set members differ".into()));
            }
        }
        let mut stmt=tx.prepare("SELECT m.role,m.path,g.branch,m.operation FROM source_members m LEFT JOIN git_sources g USING(source_set,role) WHERE m.source_set=?").map_err(internal)?;
        let rows = stmt
            .query_map([&id], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, Option<String>>(2)?,
                    r.get::<_, String>(3)?,
                ))
            })
            .map_err(internal)?;
        let mut count = 0;
        for row in rows {
            let (role, path, branch, op) = row.map_err(internal)?;
            if !git_members.get(&role).is_some_and(|m| {
                m.repository.to_str() == Some(&path)
                    && Some(&m.branch) == branch.as_ref()
                    && m.operations.contains(&op)
            }) {
                return Err((
                    StatusCode::CONFLICT,
                    "set already has different members".into(),
                ));
            }
            count += 1;
        }
        if count
            != git_members
                .values()
                .map(|m| m.operations.len())
                .sum::<usize>()
        {
            return Err((
                StatusCode::CONFLICT,
                "set already has different members".into(),
            ));
        }
    } else {
        for (role, m) in connectors {
            tx.execute(
                "INSERT INTO connector_sources VALUES(?,?,?,?,?,?)",
                params![id, role, m.kind, m.receiver, m.tool, m.input.to_string()],
            )
            .map_err(internal)?;
        }
        for (role, m) in &git_members {
            for op in &m.operations {
                tx.execute(
                    "INSERT INTO source_members VALUES(?,?,?,?)",
                    params![
                        id,
                        role,
                        m.repository
                            .to_str()
                            .ok_or_else(|| bad("expected UTF-8 path"))?,
                        op
                    ],
                )
                .map_err(internal)?;
            }
            tx.execute(
                "INSERT INTO git_sources VALUES(?,?,?)",
                params![id, role, m.branch],
            )
            .map_err(internal)?;
        }
    }
    Ok(())
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Query {
    source_set: Option<String>,
    role: Option<String>,
    path: Option<String>,
}

pub fn valid_poll(input: &serde_json::Value) -> bool {
    serde_json::from_value::<Query>(input.clone())
        .is_ok_and(|q| q.source_set.is_some() && q.role.is_some())
}

// Keep the schedule alive while its approved binding is unavailable. Each admitted
// cycle owns one immutable selection, committed in the same transaction as the call.
pub fn poll(
    tx: &mut rusqlite::Transaction,
    schedule: &str,
    id: &str,
    owner: &str,
    job: &str,
    mut input: serde_json::Value,
) -> crate::store::Result<bool> {
    use crate::store::{self, Admission};
    let binding = input["source_set"]
        .as_str()
        .ok_or("missing poll binding")?
        .to_owned();
    let role = input["role"]
        .as_str()
        .ok_or("missing poll role")?
        .to_owned();
    let save = tx.savepoint()?;
    let actor = crate::events::saved_actor(owner)?;
    if !actor.action(&save, job, "source.query.v1", &input)?
        || save.query_row(
            "SELECT EXISTS(SELECT 1 FROM cancelled_jobs WHERE job=?)",
            [job],
            |r| r.get(0),
        )?
    {
        return Ok(false);
    }
    let selected=save.query_row("SELECT b.selected,b.generation FROM shared_sources b JOIN jobs j USING(receiver,job_type)
        WHERE j.id=? AND b.source_set=? AND b.selected IS NOT NULL",params![job,binding],|r|Ok((r.get::<_,String>(0)?,r.get::<_,i64>(1)?))).optional()?;
    let Some((set, generation)) = selected else {
        return Ok(true);
    };
    let git = save
        .query_row(
            "SELECT m.path,g.branch FROM source_members m JOIN git_sources g USING(source_set,role)
        WHERE m.source_set=? AND m.role=? AND m.operation='read'",
            params![set, role],
            |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)),
        )
        .optional()?;
    let commit = if let Some((path, branch)) = git {
        let Ok(pin) = crate::git::retain(std::path::Path::new(&path), &branch) else {
            return Ok(true);
        };
        Some(pin)
    } else {
        None
    };
    save.execute("INSERT INTO poll_source_pins(invocation,schedule,binding,generation,source_set,previous_set,role,commit_id)
        VALUES(?1,?2,?3,?4,?5,(SELECT source_set FROM poll_source_pins WHERE schedule=?2 ORDER BY rowid DESC LIMIT 1),?6,?7)",params![id,schedule,binding,generation,set,role,commit])?;
    input["source_set"] = set.into();
    match store::admit_as(&save, &actor, id, "source.query.v1", Some(job), &input)? {
        Admission::Accepted(_) => {
            save.commit()?;
            Ok(true)
        }
        Admission::Unselected | Admission::Forbidden | Admission::BadInput => Ok(true),
        _ => Ok(false),
    }
}
pub fn pin(
    db: &rusqlite::Connection,
    id: &str,
    job: &str,
    input: &serde_json::Value,
) -> rusqlite::Result<Option<crate::store::Admission>> {
    use crate::store::Admission;
    let Ok(q) = serde_json::from_value::<Query>(input.clone()) else {
        return Ok(Some(Admission::BadInput));
    };
    let enrolled: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM job_shared_sources WHERE job=?1 AND (?2 IS NULL OR source_set=?2)
         UNION ALL SELECT 1 FROM poll_source_pins p JOIN schedules s ON s.id=p.schedule
         WHERE p.invocation=?3 AND s.job=?1 AND p.source_set=?2 AND p.role=?4)",
        params![job, q.source_set,id,q.role],
        |r| r.get(0),
    )?;
    if !enrolled {
        return Ok(Some(Admission::Forbidden));
    }
    if q.role.is_none() {
        return Ok(q.path.is_some().then_some(Admission::BadInput));
    }
    if q.source_set.is_none() {
        return Ok(Some(Admission::BadInput));
    }
    if db.query_row(
        "SELECT EXISTS(SELECT 1 FROM shared_git_pins WHERE job=?1 AND source_set=?2 AND role=?3
          UNION ALL SELECT 1 FROM poll_source_pins WHERE invocation=?4 AND commit_id IS NOT NULL)",
        params![job, q.source_set, q.role, id],
        |r| r.get(0),
    )? {
        return Ok(None);
    }
    if q.path.is_some() {
        return Ok(Some(Admission::BadInput));
    }
    if db.execute("INSERT INTO source_queries SELECT ?1,source_set,role FROM connector_sources WHERE source_set=?2 AND role=?3",params![id,q.source_set,q.role])?==0{return Ok(Some(Admission::Forbidden))}
    let n=db.execute("INSERT INTO connector_pins SELECT ?1,b.receiver,b.revision FROM resolved_source_queries q JOIN connector_receivers r USING(receiver) JOIN connector_bindings b ON b.receiver=r.receiver AND b.revision=r.serving JOIN receiver_credentials c ON c.receiver=r.receiver WHERE q.invocation=?1 AND b.connected AND b.checked_until>unixepoch() AND b.confirmation IS NOT NULL AND NOT b.revoked",[id])?;
    if n == 0 {
        return Ok(Some(Admission::Unselected));
    }
    db.execute("UPDATE calls SET state='remote-queued' WHERE id=?", [id])?;
    Ok(None)
}

pub fn read_local(
    db: &std::sync::Mutex<rusqlite::Connection>,
    work: &crate::store::Work,
) -> crate::store::Result<()> {
    let q: Query = serde_json::from_value(work.input.clone())?;
    if q.role.is_none() {
        let db = db.lock().expect("database lock");
        let mut stmt=db.prepare("SELECT source_set,role,kind,receiver,tool,commit_id FROM (
            SELECT p.job,p.source_set,p.role,'git' AS kind,NULL AS receiver,NULL AS tool,p.commit_id FROM shared_git_pins p
            UNION ALL SELECT j.job,s.source_set,s.role,s.kind,s.receiver,s.tool,NULL FROM job_shared_sources j JOIN connector_sources s USING(source_set))
            WHERE job=(SELECT job FROM calls WHERE id=?1) AND (?2 IS NULL OR source_set=?2) ORDER BY source_set,role")?;
        let rows=stmt.query_map(params![work.id,q.source_set],|r|Ok(serde_json::json!({"source_set":r.get::<_,String>(0)?,"role":r.get::<_,String>(1)?,"kind":r.get::<_,String>(2)?,"receiver":r.get::<_,Option<String>>(3)?,"tool":r.get::<_,Option<String>>(4)?,"commit":r.get::<_,Option<String>>(5)?})))?.collect::<rusqlite::Result<Vec<_>>>()?;
        return crate::revisions::completed(&db, &work.id, &serde_json::json!(rows));
    }
    let (path, commit): (String, String) = db.lock().expect("database lock").query_row(
        "SELECT m.path,coalesce(cycle.commit_id,p.commit_id) FROM calls c
        JOIN source_members m ON m.source_set=?2 AND m.role=?3 AND m.operation='read'
        LEFT JOIN shared_git_pins p ON p.job=c.job AND p.source_set=m.source_set AND p.role=m.role
        LEFT JOIN poll_source_pins cycle ON cycle.invocation=c.id WHERE c.id=?1",
        params![work.id, q.source_set, q.role],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    let value = crate::authoring::read(
        std::path::Path::new(&path),
        &commit,
        serde_json::json!({"path":q.path}),
    )?;
    crate::revisions::completed(&db.lock().expect("database lock"), &work.id, &value)
}
