use rusqlite::{params, Connection, OptionalExtension, Row};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

#[derive(Debug, Serialize)]
pub struct Job {
    pub id: String,
    pub receiver: String,
    pub job_type: String,
    pub source_set: String,
    pub source_commits: std::collections::BTreeMap<String, String>,
}

impl Job {
    pub fn from_row(db: &Connection, row: &Row<'_>, start: usize) -> rusqlite::Result<Self> {
        let id: String = row.get(start)?;
        let mut pins = db.prepare("SELECT role,commit_id FROM job_source_commits WHERE job=?")?;
        let source_commits = pins
            .query_map([&id], |r| Ok((r.get(0)?, r.get(1)?)))?
            .collect::<rusqlite::Result<_>>()?;
        Ok(Self {
            source_commits,
            id,
            receiver: row.get(start + 1)?,
            job_type: row.get(start + 2)?,
            source_set: row.get(start + 3)?,
        })
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OpenJob {
    pub receiver: String,
    pub job_type: String,
}

pub enum Opening {
    Open(Job),
    Conflict,
    Unbound,
    SourceUnavailable(String),
}

pub fn lookup(db: &Connection, id: &str) -> rusqlite::Result<Option<Job>> {
    db.query_row(
        "SELECT id,receiver,job_type,source_set FROM jobs WHERE id=?",
        [id],
        |row| Job::from_row(db, row, 0),
    )
    .optional()
}

pub fn open(db: &mut Connection, id: &str, request: &OpenJob) -> rusqlite::Result<Opening> {
    let tx = db.transaction()?;
    if let Some(job) = lookup(&tx, id)? {
        return Ok(
            if job.job_type == request.job_type && job.receiver == request.receiver {
                Opening::Open(job)
            } else {
                Opening::Conflict
            },
        );
    }
    let inserted = tx.execute(
        "INSERT INTO jobs(id, receiver, job_type, source_set)
         SELECT ?1,receiver,job_type,source_set FROM receiver_bindings b
         WHERE receiver=?2 AND job_type=?3 AND NOT EXISTS (
            SELECT 1 FROM job_actions a WHERE a.job_type=b.job_type AND NOT EXISTS (
                SELECT 1 FROM source_members m WHERE m.source_set=b.source_set
                  AND m.role=a.role AND m.operation=a.operation))",
        params![id, request.receiver, request.job_type],
    )?;
    if inserted == 0 {
        return Ok(Opening::Unbound);
    }
    {
        let mut sources = tx.prepare(
            "SELECT DISTINCT g.role,m.path,g.branch FROM jobs j
             JOIN git_sources g ON g.source_set=j.source_set
             JOIN source_members m ON m.source_set=g.source_set AND m.role=g.role
             WHERE j.id=?",
        )?;
        let bindings = sources.query_map([id], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
            ))
        })?;
        for binding in bindings {
            let (role, path, branch) = binding?;
            let oid = match crate::git::retain(std::path::Path::new(&path), &branch) {
                Ok(oid) => oid,
                Err(error) => {
                    return Ok(Opening::SourceUnavailable(format!(
                        "cannot pin {role} at {branch}: {error}"
                    )))
                }
            };
            tx.execute(
                "INSERT INTO job_source_commits(job,role,commit_id) VALUES (?,?,?)",
                params![id, role, oid],
            )?;
        }
    }
    let job = lookup(&tx, id)?.ok_or(rusqlite::Error::QueryReturnedNoRows)?;
    tx.commit()?;
    Ok(Opening::Open(job))
}

// The local prototype serves one trusted principal, which can inspect its bootstrap catalog.
pub fn catalog(db: &Connection) -> rusqlite::Result<Value> {
    let mut source_sets = Vec::new();
    let mut sets = db.prepare("SELECT id FROM source_sets ORDER BY id")?;
    let mut members = db.prepare(
        "SELECT m.role,m.path,m.operation,g.branch FROM source_members m LEFT JOIN git_sources g USING(source_set,role) WHERE m.source_set=? ORDER BY m.role,m.operation",
    )?;
    for id in sets.query_map([], |r| r.get::<_, String>(0))? {
        let id = id?;
        let sources = members.query_map([&id], |r| Ok(json!({
            "role": r.get::<_,String>(0)?, "path": r.get::<_,String>(1)?, "operation":r.get::<_,String>(2)?, "git_branch":r.get::<_,Option<String>>(3)?
        })))?.collect::<rusqlite::Result<Vec<_>>>()?;
        source_sets.push(json!({"id":id,"sources":sources}));
    }
    let mut job_types = Vec::new();
    let mut types = db.prepare("SELECT id FROM job_types ORDER BY id")?;
    let mut actions =
        db.prepare("SELECT tool,role,operation FROM job_actions WHERE job_type=? ORDER BY tool")?;
    for id in types.query_map([], |r| r.get::<_, String>(0))? {
        let id = id?;
        let allowed = actions.query_map([&id], |r| Ok(json!({
            "tool": r.get::<_,String>(0)?, "role":r.get::<_,String>(1)?, "operation":r.get::<_,String>(2)?
        })))?.collect::<rusqlite::Result<Vec<_>>>()?;
        job_types.push(json!({"id":id,"actions":allowed}));
    }
    let mut stmt = db.prepare(
        "SELECT receiver,job_type,source_set FROM receiver_bindings ORDER BY receiver,job_type",
    )?;
    let bindings = stmt
        .query_map([], |r| {
            Ok(json!({"receiver":r.get::<_,String>(0)?,
        "job_type":r.get::<_,String>(1)?,"source_set":r.get::<_,String>(2)?}))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(json!({"source_sets":source_sets,"job_types":job_types,"bindings":bindings}))
}
