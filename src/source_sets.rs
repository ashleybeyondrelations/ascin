//! Immutable enrollment of Git collections used by jobs and chain steps.
use crate::{git, internal, HttpError, Hub};
use axum::{
    extract::{Path, State},
    http::StatusCode,
    Json,
};
use rusqlite::params;
use serde::Deserialize;
use std::{
    collections::{BTreeMap, BTreeSet},
    path::PathBuf,
};

#[derive(Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Member {
    repository: PathBuf,
    branch: String,
    operations: BTreeSet<String>,
}

pub async fn register(
    State(hub): State<Hub>,
    Path(id): Path<String>,
    Json(mut members): Json<BTreeMap<String, Member>>,
) -> Result<StatusCode, HttpError> {
    let bad = |reason: &str| (StatusCode::BAD_REQUEST, reason.to_owned());
    if !crate::capabilities::valid_name(&id) || members.is_empty() || members.len() > 64 {
        return Err(bad("expected a named set with 1-64 members"));
    }
    for (role, member) in &mut members {
        if !crate::capabilities::valid_name(role)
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
    }
    let mut db = hub.db.lock().expect("database lock");
    let tx = db.transaction().map_err(internal)?;
    crate::bridges::writable(&tx)?;
    if tx
        .execute("INSERT OR IGNORE INTO source_sets VALUES(?)", [&id])
        .map_err(internal)?
        == 0
    {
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
            if !members.get(&role).is_some_and(|m| {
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
        if count != members.values().map(|m| m.operations.len()).sum::<usize>() {
            return Err((
                StatusCode::CONFLICT,
                "set already has different members".into(),
            ));
        }
    } else {
        for (role, m) in &members {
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
    tx.commit().map_err(internal)?;
    Ok(StatusCode::NO_CONTENT)
}
