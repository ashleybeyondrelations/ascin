use rusqlite::{params, Connection, OptionalExtension, Row};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

#[derive(Debug, Serialize)]
pub struct Job {
    pub id: String,
    pub receiver: String,
    pub job_type: String,
    pub source_set: String,
}

impl Job {
    pub fn from_row(row: &Row<'_>, start: usize) -> rusqlite::Result<Self> {
        Ok(Self {
            id: row.get(start)?,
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
}

pub fn lookup(db: &Connection, id: &str) -> rusqlite::Result<Option<Job>> {
    db.query_row(
        "SELECT id,receiver,job_type,source_set FROM jobs WHERE id=?",
        [id],
        |row| Job::from_row(row, 0),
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
    let job = lookup(&tx, id)?.ok_or(rusqlite::Error::QueryReturnedNoRows)?;
    tx.commit()?;
    Ok(Opening::Open(job))
}

// The local prototype serves one trusted principal, which can inspect its bootstrap catalog.
pub fn catalog(db: &Connection) -> rusqlite::Result<Value> {
    let mut source_sets = Vec::new();
    let mut sets = db.prepare("SELECT id FROM source_sets ORDER BY id")?;
    let mut members = db.prepare(
        "SELECT role,path,operation FROM source_members WHERE source_set=? ORDER BY role,operation",
    )?;
    for id in sets.query_map([], |r| r.get::<_, String>(0))? {
        let id = id?;
        let sources = members.query_map([&id], |r| Ok(json!({
            "role": r.get::<_,String>(0)?, "path": r.get::<_,String>(1)?, "operation":r.get::<_,String>(2)?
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
