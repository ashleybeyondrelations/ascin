use crate::{
    events, git, internal,
    participants::{forbidden, Actor},
    store::{self, Admission},
    validate_id, HttpError, Hub,
};
use axum::{
    extract::{Path, State},
    http::StatusCode,
    Extension, Json,
};
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, path::Path as FsPath};

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Chain {
    steps: Vec<Step>,
}
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Step {
    tool: String,
    receiver: String,
    job_type: String,
    input: Value,
    #[serde(default)]
    sources: BTreeMap<String, Source>,
    next: Option<usize>,
    branch: Option<Branch>,
}
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Source {
    source_set: String,
    role: String,
    file: String,
}
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Branch {
    pointer: String,
    equals: Value,
    next: Option<usize>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Start {
    chain: String,
    input: Value,
}
fn conflict(e: impl std::fmt::Display) -> HttpError {
    (StatusCode::CONFLICT, e.to_string())
}
fn spec(db: &Connection, chain: &str) -> store::Result<Chain> {
    let raw: String = db.query_row("SELECT definition FROM chains WHERE id=?", [chain], |r| {
        r.get(0)
    })?;
    Ok(serde_json::from_str(&raw)?)
}
fn source(db: &Connection, set: &str, role: &str) -> store::Result<(String, String)> {
    Ok(db.query_row("SELECT m.path,g.branch FROM source_members m JOIN git_sources g USING(source_set,role) WHERE m.source_set=? AND m.role=? AND m.operation='read'",params![set,role],|r|Ok((r.get(0)?,r.get(1)?)))?)
}
fn binding(db: &Connection, s: &Step) -> store::Result<(String, String, String, Option<String>)> {
    let (set,role,protocol):(String,String,Option<String>)=db.query_row("SELECT b.source_set,a.role,json_extract(t.definition,'$.protocol') FROM receiver_bindings b JOIN job_actions a ON a.job_type=b.job_type JOIN tools t ON t.id=a.tool WHERE b.receiver=? AND b.job_type=? AND a.tool=?",
 params![s.receiver,s.job_type,s.tool],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?)))?;
    if !(matches!(
        protocol.as_deref(),
        Some("https-monitor.v1" | "receiver-json.v1")
    ) || s.tool == "source.read.v1"
        || s.tool == "artifact.read.v1"
        || crate::revisions::recipe(db, &s.tool).is_ok_and(|t| t.output_schema.is_some()))
    {
        return Err("unsupported chain action".into());
    }
    if role.is_empty() {
        return Ok((set, role, String::new(), None));
    }
    let (path, branch) = source(db, &set, &role)?;
    Ok((set, role, path, Some(branch)))
}
pub async fn register(
    State(hub): State<Hub>,
    Path(id): Path<String>,
    Json(c): Json<Chain>,
) -> Result<StatusCode, HttpError> {
    let mut db = hub.db.lock().expect("database lock");
    let tx = db.transaction().map_err(internal)?;
    register_in(&tx, id, c)?;
    tx.commit().map_err(internal)?;
    Ok(StatusCode::NO_CONTENT)
}
pub(crate) fn register_in(
    db: &rusqlite::Connection,
    id: String,
    c: Chain,
) -> Result<(), HttpError> {
    validate_id(&id)?;
    crate::bridges::writable(db)?;
    if c.steps.is_empty() || c.steps.len() > 64 {
        return Err(conflict("expected 1-64 steps"));
    }
    for (i, s) in c.steps.iter().enumerate() {
        if s.sources.len() > 8
            || s.next
                .into_iter()
                .chain(s.branch.iter().filter_map(|b| b.next))
                .any(|n| n <= i || n >= c.steps.len())
        {
            return Err(conflict("invalid forward edge or source count"));
        }
        binding(db, s).map_err(conflict)?;
        for (alias, src) in &s.sources {
            validate_id(alias)?;
            if src.file.len() > 256
                || src.file.split('/').any(|p| {
                    p.is_empty() || p == "." || p == ".." || p.eq_ignore_ascii_case(".git")
                })
            {
                return Err(conflict("invalid source path"));
            }
            source(db, &src.source_set, &src.role).map_err(conflict)?;
        }
    }
    if db.execute("INSERT INTO chains VALUES(?1,?2) ON CONFLICT(id) DO UPDATE SET id=excluded.id WHERE definition=?2",params![id,serde_json::to_string(&c).map_err(internal)?]).map_err(internal)?!=1{return Err(conflict("chain ID already defined"))}
    Ok(())
}
pub async fn permit(
    State(hub): State<Hub>,
    Path((chain, p)): Path<(String, String)>,
) -> Result<StatusCode, HttpError> {
    let db = hub.db.lock().expect("database lock");
    crate::bridges::writable(&db)?;
    db.execute(
        "INSERT OR IGNORE INTO chain_access VALUES(?,?)",
        params![chain, p],
    )
    .map_err(internal)?;
    Ok(StatusCode::NO_CONTENT)
}
pub async fn revoke(
    State(hub): State<Hub>,
    Path((chain, p)): Path<(String, String)>,
) -> Result<StatusCode, HttpError> {
    let db = hub.db.lock().expect("database lock");
    crate::bridges::writable(&db)?;
    db.execute(
        "DELETE FROM chain_access WHERE chain=? AND participant=?",
        params![chain, p],
    )
    .map_err(internal)?;
    Ok(StatusCode::NO_CONTENT)
}
fn allowed(db: &Connection, chain: &str, owner: &str) -> rusqlite::Result<bool> {
    if owner == "operator" {
        return Ok(true);
    }
    db.query_row(
        "SELECT EXISTS(SELECT 1 FROM chain_access WHERE chain=? AND participant=?)",
        params![chain, owner.strip_prefix("participant:")],
        |r| r.get(0),
    )
}
fn job_pin(
    db: &Connection,
    job: &str,
    set: &str,
    role: &str,
    path: &str,
    branch: &str,
) -> store::Result<String> {
    let saved:Option<String>=db.query_row("SELECT commit_id FROM jobs j JOIN job_source_commits p ON p.job=j.id WHERE j.id=? AND j.source_set=? AND p.role=?",params![job,set,role],|r|r.get(0)).optional()?;
    if let Some(oid) = saved {
        git::check_pin(FsPath::new(path), &oid)?;
        return Ok(oid);
    }
    crate::jobs::select_source(role, path, branch)
}
fn pin(db: &Connection, job: &str, s: &Step) -> store::Result<Value> {
    let (set, role, path, branch) = binding(db, s)?;
    let oid = branch
        .map(|b| job_pin(db, job, &set, &role, &path, &b))
        .transpose()?;
    let mut sources = BTreeMap::new();
    for (alias, r) in &s.sources {
        let (path, b) = source(db, &r.source_set, &r.role)?;
        let oid = job_pin(db, job, &r.source_set, &r.role, &path, &b)?;
        if git::run(
            FsPath::new(&path),
            &["cat-file", "-t", &format!("{oid}:{}", r.file)],
        )? != "blob"
        {
            return Err("additional source must be a Git blob".into());
        }
        sources.insert(alias,json!({"set":r.source_set,"role":r.role,"operation":"read","file":r.file,"commit":oid,"repository":path}));
    }
    let mut binding = json!({"source_set":set,"path":path,"commit":oid,"sources":sources});
    if let Some(group)=db.query_row("SELECT composition FROM serving_revisions WHERE receiver=? AND tool=? AND repository=? AND composition IS NOT NULL",
        params![s.receiver,s.tool,path],|row|row.get::<_,String>(0)).optional()? {
        binding["composition"]=json!(group);
    }
    Ok(binding)
}
pub async fn start(
    State(hub): State<Hub>,
    Extension(actor): Extension<Actor>,
    Path((job, id)): Path<(String, String)>,
    Json(s): Json<Start>,
) -> Result<Json<Value>, HttpError> {
    validate_id(&id)?;
    let mut db = hub.db.lock().expect("database lock");
    let tx = db.transaction().map_err(internal)?;
    crate::bridges::writable(&tx)?;
    if !actor.job(&tx, &job).map_err(internal)?
        || !allowed(&tx, &s.chain, &actor.label()).map_err(internal)?
    {
        return Err(forbidden());
    }
    let prior: Option<(String, String, String, String)> = tx
        .query_row(
            "SELECT owner,job,chain,input FROM chain_runs WHERE id=?",
            [&id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .optional()
        .map_err(internal)?;
    if let Some(prior) = prior {
        if prior != (actor.label(), job, s.chain, s.input.to_string()) {
            return Err(conflict("run ID is already in use"));
        }
    } else {
        if tx
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM cancelled_jobs WHERE job=?)",
                [&job],
                |r| r.get::<_, bool>(0),
            )
            .map_err(internal)?
        {
            return Err(conflict("job cancelled"));
        }
        let chain = spec(&tx, &s.chain).map_err(conflict)?;
        let pins = chain
            .steps
            .iter()
            .map(|step| pin(&tx, &job, step))
            .collect::<store::Result<Vec<_>>>()
            .map_err(conflict)?;
        tx.execute(
            "INSERT INTO chain_runs(id,job,chain,owner,input,bindings) VALUES(?,?,?,?,?,?)",
            params![
                id,
                job,
                s.chain,
                actor.label(),
                s.input.to_string(),
                json!(pins).to_string()
            ],
        )
        .map_err(internal)?;
    }
    tx.commit().map_err(internal)?;
    Ok(Json(json!({"run":id})))
}
pub async fn get(
    State(hub): State<Hub>,
    Extension(actor): Extension<Actor>,
    Path(id): Path<String>,
) -> Result<Json<Value>, HttpError> {
    let db = hub.db.lock().expect("database lock");
    let raw:String=db.query_row("SELECT json_object('id',id,'job',job,'chain',chain,'step',step,'state',state,'current_call',current_call,'outcome',json(outcome)) FROM chain_runs WHERE id=?",[id],|r|r.get(0)).optional().map_err(internal)?.ok_or_else(forbidden)?;
    let row: Value = serde_json::from_str(&raw).map_err(internal)?;
    if !actor
        .job(&db, row["job"].as_str().unwrap())
        .map_err(internal)?
    {
        return Err(forbidden());
    }
    Ok(Json(row))
}
pub fn tick(tx: &mut rusqlite::Transaction) -> store::Result<bool> {
    let row=tx.query_row("SELECT r.id,r.job,r.chain,r.owner,r.step,r.input,r.bindings,r.current_call,r.outcome FROM chain_runs r LEFT JOIN calls c ON c.id=r.current_call
 WHERE r.state='ready' OR (r.state='waiting' AND c.state IN('succeeded','failed','expired','cancelled','interrupted')) ORDER BY r.rowid LIMIT 1",[],
 |r|Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?,r.get::<_,String>(2)?,r.get::<_,String>(3)?,r.get::<_,usize>(4)?,r.get::<_,String>(5)?,r.get::<_,String>(6)?,r.get::<_,Option<String>>(7)?,r.get::<_,Option<String>>(8)?))).optional()?;
    let Some((id, job, chain, owner, i, input, bindings, current, raw)) = row else {
        return Ok(false);
    };
    let definition = spec(tx, &chain)?;
    let step = &definition.steps[i];
    let cancelled: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM cancelled_jobs WHERE job=?)",
        [&job],
        |r| r.get(0),
    )?;
    if cancelled || !allowed(tx, &chain, &owner)? {
        tx.execute("UPDATE chain_runs SET state='cancelled' WHERE id=?", [id])?;
        return Ok(true);
    }
    if let Some(current) = current {
        let call = store::receipt(tx, &current)?.ok_or("missing chain receipt")?;
        let result = call.result.unwrap_or(Value::Null);
        let next = if let Some(branch) = step
            .branch
            .as_ref()
            .filter(|b| result.pointer(&b.pointer) == Some(&b.equals))
        {
            branch.next
        } else {
            step.next
        };
        let state = if call.state != "succeeded" {
            "failed"
        } else if next.is_none() {
            "succeeded"
        } else {
            "ready"
        };
        tx.execute(
            "UPDATE chain_runs SET step=?,state=?,current_call=NULL,outcome=? WHERE id=?",
            params![next.unwrap_or(i), state, result.to_string(), id],
        )?;
        return Ok(true);
    }
    let context = json!({"input":serde_json::from_str::<Value>(&input)?,"previous":raw.map(|s|serde_json::from_str::<Value>(&s)).transpose()?});
    let pin = &serde_json::from_str::<Vec<Value>>(&bindings)?[i];
    let call = format!("step-{:x}", Sha256::digest(serde_json::to_vec(&(&id, i))?));
    let call = &call[..61];
    let save = tx.savepoint()?;
    let result = (|| -> store::Result<()> {
        let mapped = events::map_input(step.input.clone(), &context)?;
        save.execute(
            "INSERT INTO step_bindings VALUES(?,?,?,?,?,?,?,?,?)",
            params![
                call,
                id,
                i,
                step.receiver,
                step.job_type,
                pin["source_set"].as_str(),
                pin["path"].as_str(),
                pin["commit"].as_str(),
                pin["sources"].to_string()
            ],
        )?;
        // A connector acts on a remote receiver. Its normal job and operation
        // authorization applies in addition to permission to run this chain.
        let connector: bool = save.query_row(
            "SELECT EXISTS(SELECT 1 FROM tools WHERE id=? AND json_extract(definition,'$.protocol') IN ('receiver-json.v1','https-monitor.v1'))",
            [&step.tool],
            |row| row.get(0),
        )?;
        let admission = if connector {
            let actor = events::saved_actor(&owner)?;
            let same_context: bool = save.query_row(
                "SELECT EXISTS(SELECT 1 FROM jobs WHERE id=? AND receiver=? AND job_type=?)",
                params![job, step.receiver, step.job_type],
                |row| row.get(0),
            )?;
            if !matches!(actor, Actor::Operator) && !same_context {
                return Err("connector step outside authorized job context".into());
            }
            store::admit_as(&save, &actor, call, &step.tool, Some(&job), &mapped)?
        } else {
            let admission =
                store::admit_linked(&save, call, &step.tool, Some(&job), &mapped, None)?;
            save.execute("UPDATE calls SET caller=? WHERE id=?", params![owner, call])?;
            admission
        };
        if !matches!(admission, Admission::Accepted(_)) {
            return Err("step admission declined".into());
        }
        save.execute(
            "UPDATE chain_runs SET state='waiting',current_call=? WHERE id=?",
            params![call, id],
        )?;
        Ok(())
    })();
    match result {
        Ok(()) => save.commit()?,
        Err(e) => {
            drop(save);
            tx.execute(
                "UPDATE chain_runs SET state='failed',outcome=? WHERE id=?",
                params![json!({"error":e.to_string()}).to_string(), id],
            )?;
        }
    }
    Ok(true)
}

pub fn sources(db: &Connection, id: &str) -> store::Result<Value> {
    let raw: Option<String> = db
        .query_row(
            "SELECT source_refs FROM step_bindings WHERE invocation=?",
            [id],
            |r| r.get(0),
        )
        .optional()?;
    let mut files = serde_json::Map::new();
    if let Some(raw) = raw {
        let refs: BTreeMap<String, Value> = serde_json::from_str(&raw)?;
        for (alias, r) in refs {
            let repo = FsPath::new(
                r["repository"]
                    .as_str()
                    .ok_or("missing source repository")?,
            );
            let blob = format!(
                "{}:{}",
                r["commit"].as_str().ok_or("missing source commit")?,
                r["file"].as_str().ok_or("missing source file")?
            );
            if git::run(repo, &["cat-file", "-s", &blob])?.parse::<usize>()? > 512 * 1024 {
                return Err("chain source exceeds 512 KiB".into());
            }
            files.insert(alias, json!(git::text(repo, &["cat-file", "blob", &blob])?));
        }
    }
    Ok(Value::Object(files))
}
