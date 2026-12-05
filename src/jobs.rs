use crate::{participants::Actor, release};
use rusqlite::{params, Connection, OptionalExtension, Row, Transaction};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

#[derive(Debug, Serialize)]
pub struct Job {
    pub id: String,
    pub receiver: String,
    pub job_type: String,
    pub source_set: String,
    pub job_source_set: String,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub shared_source_sets: Vec<String>,
    pub candidate: Option<String>,
    pub source_commits: std::collections::BTreeMap<String, String>,
}

impl Job {
    pub fn from_row(db: &Connection, row: &Row<'_>, start: usize) -> rusqlite::Result<Self> {
        let id: String = row.get(start)?;
        let mut pins = db.prepare("SELECT role,commit_id FROM job_source_commits WHERE job=?")?;
        let source_commits = pins
            .query_map([&id], |r| Ok((r.get(0)?, r.get(1)?)))?
            .collect::<rusqlite::Result<_>>()?;
        let mut sets = db
            .prepare("SELECT source_set FROM job_shared_sources WHERE job=? ORDER BY source_set")?;
        let shared_source_sets = sets
            .query_map([&id], |r| r.get(0))?
            .collect::<rusqlite::Result<_>>()?;
        Ok(Self {
            job_source_set: format!("job:{id}"),
            shared_source_sets,
            source_commits,
            candidate: row.get(start + 4)?,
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
    pub candidate: Option<String>,
    pub receiver: String,
    pub job_type: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DirectOpenJob {
    candidate: Option<String>,
    receiver: String,
    job_type: String,
    #[serde(default)]
    start_here: Vec<StartingHint>,
}

#[derive(Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct StartingHint {
    source_set: String,
    role: String,
    commit: String,
    path: String,
    start_line: u32,
    end_line: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    reason: Option<String>,
}

#[derive(Serialize)]
pub struct JobReadback {
    #[serde(flatten)]
    job: Job,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    start_here: Vec<StartingHint>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    release_publications: Vec<release::PublicationReference>,
}

#[derive(Debug)]
pub enum HintError {
    Conflict,
    Forbidden,
    Invalid(&'static str),
    Database(rusqlite::Error),
}

impl From<rusqlite::Error> for HintError {
    fn from(error: rusqlite::Error) -> Self {
        Self::Database(error)
    }
}

pub fn open_direct(
    db: &mut Connection,
    id: &str,
    request: DirectOpenJob,
    actor: &Actor,
) -> Result<Opening, HintError> {
    let DirectOpenJob { candidate, receiver, job_type, start_here } = request;
    let tx = db.transaction()?;
    let owner = match actor {
        Actor::Participant(owner) => Some(owner.as_str()),
        _ => None,
    };
    let outcome = open_with_hints(
        &tx,
        id,
        &OpenJob { candidate, receiver, job_type },
        owner,
        actor,
        &start_here,
        |_| Ok(()),
    )?;
    if matches!(outcome, Opening::Open(_)) {
        tx.commit()?;
    }
    Ok(outcome)
}

// The caller owns the transaction, including any assignment context update.
pub(crate) fn open_with_hints(
    tx: &Transaction<'_>,
    id: &str,
    request: &OpenJob,
    owner: Option<&str>,
    actor: &Actor,
    start_here: &[StartingHint],
    bind_context: impl FnOnce(&Job) -> rusqlite::Result<()>,
) -> Result<Opening, HintError> {
    let existing: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM jobs WHERE id=?)", [id], |row| row.get(0),
    )?;
    let outcome = open_in(tx, id, request, owner)?;
    if let Opening::Open(job) = &outcome {
        if existing && stored_hints(tx, id)?.as_slice() != start_here {
            return Err(HintError::Conflict);
        }
        // An assignment reads through its newly selected job. Validation or
        // serialization failure rolls the context switch back with the job.
        bind_context(job)?;
        if !existing && !start_here.is_empty() {
            save_hints(tx, actor, job, start_here)?;
        }
    }
    Ok(outcome)
}

fn stored_hints(db: &Connection, job: &str) -> rusqlite::Result<Vec<StartingHint>> {
    db.query_row("SELECT hints FROM job_start_here WHERE job=?", [job], |row| {
        serde_json::from_str(&row.get::<_, String>(0)?).map_err(|error|
            rusqlite::Error::FromSqlConversionFailure(0, rusqlite::types::Type::Text, Box::new(error)))
    }).optional().map(Option::unwrap_or_default)
}

fn readable_pin(
    db: &Connection,
    actor: &Actor,
    job: &Job,
    hint: &StartingHint,
) -> rusqlite::Result<Option<(String, String)>> {
    if job.source_set == hint.source_set {
        if !actor.action(db, &job.id, "source.read.v1", &json!({}))? {
            return Ok(None);
        }
        db.query_row(
            "SELECT m.path,p.commit_id FROM job_source_commits p
             JOIN source_members m ON m.source_set=?2 AND m.role=p.role AND m.operation='read'
             JOIN job_actions a ON a.job_type=?4 AND a.role=p.role
                AND a.operation='read' AND a.tool='source.read.v1'
             WHERE p.job=?1 AND p.role=?3",
            params![job.id, hint.source_set, hint.role, job.job_type],
            |row| Ok((row.get(0)?, row.get(1)?)),
        ).optional()
    } else {
        if !actor.action(db, &job.id, "source.query.v1", &json!({}))? {
            return Ok(None);
        }
        db.query_row(
            "SELECT m.path,p.commit_id FROM shared_git_pins p
             JOIN job_shared_sources s USING(job,source_set)
             JOIN source_members m USING(source_set,role)
             WHERE p.job=?1 AND p.source_set=?2 AND p.role=?3 AND m.operation='read'",
            params![job.id, hint.source_set, hint.role],
            |row| Ok((row.get(0)?, row.get(1)?)),
        ).optional()
    }
}

fn save_hints(db: &Connection, actor: &Actor, job: &Job, hints: &[StartingHint]) -> Result<(), HintError> {
    if hints.len() > 32 {
        return Err(HintError::Invalid("at most 32 starting hints are allowed"));
    }
    let encoded = serde_json::to_string(hints)
        .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
    if encoded.len() > crate::authoring::MAX_BYTES {
        return Err(HintError::Invalid("starting hints exceed the source read byte limit"));
    }
    for hint in hints {
        if hint.start_line == 0
            || hint.end_line < hint.start_line
            || hint.end_line - hint.start_line >= 200
        {
            return Err(HintError::Invalid("expected an inclusive range of 1 to 200 lines"));
        }
        let (repository, pin) = readable_pin(db, actor, job, hint)?.ok_or(HintError::Forbidden)?;
        if hint.commit != pin {
            return Err(HintError::Invalid("starting hint revision differs from the job pin"));
        }
        let content = crate::authoring::read_file(std::path::Path::new(&repository), &pin, &hint.path)
            .map_err(|_| HintError::Invalid("expected a tracked UTF-8 file within the source read byte limit"))?;
        if content.lines().nth((hint.end_line - 1) as usize).is_none() {
            return Err(HintError::Invalid("starting hint range exceeds the pinned file"));
        }
    }
    db.execute("INSERT INTO job_start_here(job,hints) VALUES(?,?)", params![job.id, encoded])?;
    Ok(())
}

// Carry advisory references only: the new role keeps its own bindings and pins.
// Newest managed context wins the ordering; the case origin is the fallback.
pub(crate) fn inherit_case_hints(
    db: &Connection, issue: &str, definition: &str, dispatcher: &str,
    actor: &Actor, job: &Job,
) -> Result<(), HintError> {
    let mut sources = db.prepare(
        "SELECT job FROM (
           SELECT ctx.job,o.rowid AS position,1 AS priority FROM occurrences o
             JOIN assignment_context ctx ON ctx.assignment=o.id
             WHERE o.issue=?1 AND o.definition=?2 AND o.dispatcher=?3
           UNION ALL
           SELECT json_extract(c.result,'$.id'),o.rowid,0 FROM occurrences o
             JOIN assignment_calls link ON link.assignment=o.id JOIN calls c ON c.id=link.invocation
             WHERE o.issue=?1 AND o.definition=?2 AND o.dispatcher=?3
               AND c.tool='job.open.v1' AND c.state='succeeded')
         ORDER BY position DESC,priority DESC,job")?;
    let mut origins = sources.query_map(params![issue, definition, dispatcher], |r| r.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    origins.push(db.query_row("SELECT job FROM calls WHERE id=?", [issue], |r| r.get(0))?);
    let mut hints = Vec::new();
    for origin in origins {
        for hint in stored_hints(db, &origin)? {
            if hints.len() == 32 { break; }
            if !hints.contains(&hint) && readable_pin(db, actor, job, &hint)?
                .is_some_and(|(_, pin)| pin == hint.commit) {
                hints.push(hint);
                let encoded = serde_json::to_vec(&hints)
                    .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
                if encoded.len() > crate::authoring::MAX_BYTES { hints.pop(); }
            }
        }
    }
    if !hints.is_empty() { save_hints(db, actor, job, &hints)?; }
    Ok(())
}

// The complete authorized list stays on job readback. Inline hints use only
// the remaining assignment budget. Preserve the pointer when the list won't fit.
pub(crate) fn read_first_note(db: &Connection, actor: &Actor, job: &Job, available: usize) -> rusqlite::Result<String> {
    let hints = authorized_start_here(db, actor, job)?;
    const POINTER: &str = "\nUse receipt.inspect.v1 on this assignment for the complete authorized start_here list and case handoff overflow before deciding.";
    if hints.is_empty() || available < POINTER.len() {
        return Ok(String::new());
    }
    const HEADING: &str = "\nRead first (ordered pinned references, advisory)";
    let capacity = available.min(3000).saturating_sub(POINTER.len());
    let mut inline = String::new();
    for hint in hints.iter().take(5) {
        // JSON escaping keeps reasons and paths from changing the list structure.
        let mut item = json!({"source_set":hint.source_set,"role":hint.role,"commit":hint.commit,
            "path":hint.path,"start_line":hint.start_line,"end_line":hint.end_line});
        if let Some(reason) = &hint.reason {
            item["reason"] = json!(reason.chars().take(120).collect::<String>());
        }
        let line = format!("\n- {}", item);
        if HEADING.len() + inline.len() + line.len() > capacity { break; }
        inline.push_str(&line);
    }
    if inline.is_empty() {
        return Ok(POINTER.to_owned());
    }
    Ok(format!("{HEADING}{inline}{POINTER}"))
}

pub(crate) fn authorized_start_here(db: &Connection, actor: &Actor, job: &Job) -> rusqlite::Result<Vec<StartingHint>> {
    let mut hints = Vec::new();
    for hint in stored_hints(db, &job.id)? {
        if readable_pin(db, actor, job, &hint)?.is_some_and(|(_, pin)| pin == hint.commit) {
            hints.push(hint);
        }
    }
    Ok(hints)
}

/// Materialize the selected pinned scope, including hints omitted by the inline budget.
pub(crate) fn durable_start_here(db:&Connection,actor:&Actor,job:&Job)->crate::store::Result<Vec<Value>> {
    let mut selected=Vec::new();
    for hint in authorized_start_here(db,actor,job)? {
        let (repo,pin)=readable_pin(db,actor,job,&hint)?.ok_or("starting scope lost authority")?;
        let text=crate::authoring::read_file(std::path::Path::new(&repo),&pin,&hint.path)?;
        // Preserve the original line endings and final newline in the selected range.
        let text=text.split_inclusive('\n').skip(hint.start_line.saturating_sub(1) as usize)
            .take((hint.end_line-hint.start_line+1) as usize).collect::<String>();
        selected.push(json!({"reference":hint,"text":text}));
    }
    Ok(selected)
}

pub fn readback(db: &Connection, actor: &Actor, job: Job) -> rusqlite::Result<JobReadback> {
    let start_here = authorized_start_here(db, actor, &job)?;
    let release_publications = release::job_publications(db, &job.id)?;
    Ok(JobReadback {
        job,
        start_here,
        release_publications,
    })
}

pub enum Opening {
    Open(Job),
    Conflict,
    Unbound,
    SourceUnavailable(String),
}

pub fn lookup(db: &Connection, id: &str) -> rusqlite::Result<Option<Job>> {
    db.query_row(
        "SELECT id,receiver,job_type,source_set,candidate FROM jobs WHERE id=?",
        [id],
        |row| Job::from_row(db, row, 0),
    )
    .optional()
}

#[cfg(test)]
pub fn open(db: &mut Connection, id: &str, request: &OpenJob) -> rusqlite::Result<Opening> {
    let tx = db.transaction()?;
    let outcome = open_in(&tx, id, request, None)?;
    if matches!(outcome, Opening::Open(_)) {
        tx.commit()?
    }
    Ok(outcome)
}

pub fn open_in(
    tx: &Connection,
    id: &str,
    request: &OpenJob,
    owner: Option<&str>,
) -> rusqlite::Result<Opening> {
    open_with_batch_source(tx, id, request, owner, false)
}

pub(crate) fn open_with_batch_source(
    tx: &Connection,
    id: &str,
    request: &OpenJob,
    owner: Option<&str>,
    authorized_batch_source: bool,
) -> rusqlite::Result<Opening> {
    if tx.query_row("SELECT EXISTS(SELECT 1 FROM retired_job_identities WHERE id=?)", [id], |row| row.get::<_, bool>(0))? {
        return Ok(Opening::SourceUnavailable("job data has expired; open a new case identity".into()));
    }
    if let Some(p) = owner {
        let actor = crate::participants::Actor::Participant(p.to_owned());
        let eligible:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM participants p JOIN agent_roles r ON r.id=p.role JOIN receiver_bindings b ON b.receiver=p.receiver AND b.source_set=r.source_set AND b.job_type=r.job_type WHERE p.id=? AND r.job_type=? AND p.receiver=?)",params![p,request.job_type,request.receiver],|r|r.get(0))?;
        if !eligible || (lookup(&tx, id)?.is_some() && !actor.job(&tx, id)?) {
            return Ok(Opening::Unbound);
        }
        if let Some(call) = &request.candidate {
            if !authorized_batch_source && !actor.receipt(&tx, call)? {
                return Ok(Opening::Unbound);
            }
        }
    }
    if let Some(job) = lookup(&tx, id)? {
        return Ok(
            if job.job_type == request.job_type
                && job.receiver == request.receiver
                && job.candidate == request.candidate
            {
                Opening::Open(job)
            } else {
                Opening::Conflict
            },
        );
    }
    // A handoff names a successful proposal receipt; callers cannot supply arbitrary Git IDs.
    if request.job_type == "ascin.preflight.v1" && request.candidate.is_none() {
        return Ok(Opening::Unbound);
    }
    let candidate = if let Some(call) = &request.candidate {
        let mut found:Option<(String,String,String)> = tx.query_row(
            "SELECT parent.receiver,s.path,json_extract(c.result,'$.commit') FROM calls c
             JOIN jobs parent ON parent.id=c.job JOIN job_tool_sources s ON s.job=c.job AND s.tool=c.tool
             WHERE c.id=?1 AND c.state='succeeded' AND (
                (?2<>'ascin.preflight.v1' AND c.tool IN ('source.apply.v1','case.publish.v1'))
                OR (?2 IN ('ascin.build-release.v1','ascin.launcher-release.v1') AND c.tool='coordination.preflight-build.v1'
                    AND json_extract(c.result,'$.passed')=1)
                OR (?2='ascin.preflight.v1' AND c.tool='case.check.v1' AND EXISTS (
                    SELECT 1 FROM assignment_calls ac JOIN occurrences o ON o.id=ac.assignment
                    JOIN calls report ON report.id=o.report JOIN json_each(report.result,'$.evidence') e
                    WHERE ac.invocation=c.id AND e.value=c.id
                    AND json_extract(report.result,'$.outcome')='passed'
                    AND json_extract(c.result,'$.passed')=1
                    AND json_type(c.result,'$.commit')='text'
                )))",params![call,request.job_type],
             |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?;
        if found.is_none() && (authorized_batch_source || (owner.is_none() && matches!(request.job_type.as_str(),
            "ascin.build-release.v1" | crate::batch_jobs::JOB_TYPE)))
        {
            found=tx.query_row("SELECT 'ascin.coordination',w.path,
                    CASE WHEN b.stage='planning-migration-support' AND json_type(b.proof,'$.migration_hold.readiness')='object'
                      THEN coalesce(json_extract(b.proof,'$.migration-source.result.base'),json_extract(b.proof,'$.source'))
                      ELSE json_extract(b.proof,'$.source') END
                FROM production_batches b CROSS JOIN workspace w WHERE json_extract(b.proof,'$.compose.id')=?
                AND (b.stage IN ('planning-checks','planning-migration','planning-migration-support','disposable-readiness','planning-review','prepare','verify','combined-accepting','planning-recovery','planning-disposable-repair')
                    OR (b.stage='rejected' AND json_type(b.proof,'$.disposable_repair.case')='text'))
                AND json_type(b.request,'$.batch_job')='text' AND json_type(b.proof,'$.source')='text'",
                [call], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?;
        }
        if found.is_none() && (authorized_batch_source || (owner.is_none() && request.job_type == "ascin.case.v1")) {
            found = tx.query_row("SELECT 'ascin.coordination',r.repository,r.commit_id
                FROM production_batches b,json_each(b.proof,'$.utility_requests') u
                JOIN tool_revisions r ON r.id=json_extract(u.value,'$.previous_implementation.revision')
                  AND r.tool=json_extract(u.value,'$.repairs')
                  AND r.commit_id=json_extract(u.value,'$.previous_implementation.commit')
                JOIN calls a ON a.id=json_extract(u.value,'$.previous_implementation.activation')
                  AND a.tool='tool.activate.v1' AND a.state='succeeded'
                  AND json_extract(a.input,'$.revision')=r.id
                WHERE r.candidate=? AND b.stage NOT IN ('rejected','recovered')",
                [call], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?;
        }
        if found.is_none() && authorized_batch_source {
            found = tx.query_row("SELECT 'ascin.coordination',w.path,coalesce(json_extract(b.proof,'$.repair_conflict.result.checkpoint'),json_extract(b.request,'$.expected_main'))
                FROM production_batches b CROSS JOIN workspace w
                WHERE (b.stage='planning-repair' OR (b.stage='planning-migration-support'
                    AND json_extract(b.proof,'$.migration_hold.step') IN ('repair','compose')))
                  AND json_extract(b.proof,'$.repair_conflict.id')=?",
                [call], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?;
        }
        let Some((receiver, path, oid)) = found else {
            return Ok(Opening::Unbound);
        };
        if receiver != request.receiver {
            return Ok(Opening::Unbound);
        }
        if matches!(request.job_type.as_str(), "ascin.build-release.v1" | "ascin.launcher-release.v1")
            && tx.query_row("SELECT EXISTS(SELECT 1 FROM calls WHERE id=? AND tool='coordination.preflight-build.v1')", [call], |row| row.get::<_, bool>(0))?
            && crate::case_check::disposable_build(tx, call)
                .map_err(rusqlite::Error::ToSqlConversionFailure)?.is_none()
        {
            return Ok(Opening::Unbound);
        }
        Some((path, oid))
    } else {
        None
    };
    let inserted = tx.execute(
        "INSERT INTO jobs(id, receiver, job_type, source_set,candidate,owner)
         SELECT ?1,receiver,job_type,source_set,?4,?5 FROM receiver_bindings b
         WHERE receiver=?2 AND job_type=?3 AND NOT EXISTS (
            SELECT 1 FROM job_actions a WHERE a.job_type=b.job_type AND a.role<>'' AND NOT EXISTS (
                SELECT 1 FROM source_members m WHERE m.source_set=b.source_set
                  AND m.role=a.role AND m.operation=a.operation))",
        params![
            id,
            request.receiver,
            request.job_type,
            request.candidate,
            owner
        ],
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
        let mut selected_candidate = false;
        for binding in bindings {
            let (role, path, branch) = binding?;
            let oid = if let Some((candidate_path, oid)) =
                candidate.as_ref().filter(|_| role == "coordination-source")
            {
                if &path != candidate_path {
                    return Ok(Opening::Unbound);
                }
                if let Err(error) = crate::git::check_pin(std::path::Path::new(&path), oid) {
                    return Ok(Opening::SourceUnavailable(error.to_string()));
                }
                selected_candidate = true;
                oid.clone()
            } else {
                let selected = select_source(&role, &path, &branch);
                match selected {
                    Ok(oid) => oid,
                    Err(error) => {
                        return Ok(Opening::SourceUnavailable(format!(
                            "cannot pin {role} at {branch}: {error}"
                        )))
                    }
                }
            };
            tx.execute(
                "INSERT INTO job_source_commits(job,role,commit_id) VALUES (?,?,?)",
                params![id, role, oid],
            )?;
        }
        if candidate.is_some() && !selected_candidate {
            return Ok(Opening::Unbound);
        }
    }
    let mut shared=tx.prepare("SELECT g.source_set,g.role,m.path,g.branch FROM job_shared_sources j JOIN git_sources g USING(source_set) JOIN source_members m USING(source_set,role) WHERE j.job=? AND m.operation='read'")?;
    for row in shared.query_map([id], |r| {
        Ok((
            r.get::<_, String>(0)?,
            r.get::<_, String>(1)?,
            r.get::<_, String>(2)?,
            r.get::<_, String>(3)?,
        ))
    })? {
        let (set, role, path, branch) = row?;
        let pin = match crate::git::retain(std::path::Path::new(&path), &branch) {
            Ok(pin) => pin,
            Err(e) => return Ok(Opening::SourceUnavailable(e.to_string())),
        };
        tx.execute(
            "INSERT INTO shared_git_pins VALUES(?,?,?,?)",
            params![id, set, role, pin],
        )?;
    }
    let job = lookup(&tx, id)?.ok_or(rusqlite::Error::QueryReturnedNoRows)?;
    Ok(Opening::Open(job))
}

// The local prototype serves one trusted principal, which can inspect its bootstrap catalog.
pub fn catalog(db: &Connection) -> rusqlite::Result<Value> {
    let mut source_sets = Vec::new();
    let mut sets =
        db.prepare("SELECT id FROM source_sets WHERE id NOT GLOB 'job:*' ORDER BY id")?;
    let mut members = db.prepare(
        "SELECT m.role,m.path,m.operation,g.branch FROM source_members m LEFT JOIN git_sources g USING(source_set,role) WHERE m.source_set=? ORDER BY m.role,m.operation",
    )?;
    for id in sets.query_map([], |r| r.get::<_, String>(0))? {
        let id = id?;
        let mut sources = members.query_map([&id], |r| Ok(json!({
            "role": r.get::<_,String>(0)?, "path": r.get::<_,String>(1)?, "operation":r.get::<_,String>(2)?, "git_branch":r.get::<_,Option<String>>(3)?
        })))?.collect::<rusqlite::Result<Vec<_>>>()?;
        let mut ops=db.prepare("SELECT role,kind,receiver,tool FROM connector_sources WHERE source_set=? ORDER BY role")?;
        for row in ops.query_map([&id],|r|Ok(json!({"role":r.get::<_,String>(0)?,"kind":r.get::<_,String>(1)?,"receiver":r.get::<_,String>(2)?,"tool":r.get::<_,String>(3)?,"operation":"read"})))? {sources.push(row?)}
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
    let mut stmt = db.prepare("SELECT settings FROM role_settings ORDER BY id")?;
    let mut roles = Vec::new();
    for raw in stmt.query_map([], |r| r.get::<_, String>(0))? {
        roles.push(serde_json::from_str::<Value>(&raw?).map_err(|e| {
            rusqlite::Error::FromSqlConversionFailure(0, rusqlite::types::Type::Text, Box::new(e))
        })?);
    }
    let mut stmt = db.prepare("SELECT id,model,effort FROM agent_profiles ORDER BY id")?;
    let profiles = stmt
        .query_map([], |r| {
            Ok(json!({"id":r.get::<_,String>(0)?,
        "model":r.get::<_,String>(1)?,"effort":r.get::<_,String>(2)?}))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut stmt=db.prepare("SELECT receiver,job_type,source_set,selected,generation FROM shared_sources ORDER BY receiver,job_type,source_set")?;
    let shared=stmt.query_map([],|r|Ok(json!({"receiver":r.get::<_,String>(0)?,"job_type":r.get::<_,String>(1)?,"binding":r.get::<_,String>(2)?,"selected":r.get::<_,Option<String>>(3)?,"generation":r.get::<_,i64>(4)?})))?.collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(
        json!({"shared_bindings":shared,"agent_profiles":profiles,"agent_roles":roles,"source_sets":source_sets,"job_types":job_types,"bindings":bindings}),
    )
}

pub fn select_source(role: &str, path: &str, branch: &str) -> crate::store::Result<String> {
    let repo = std::path::Path::new(path);
    if role == "coordination-source"
        && std::env::var("ASCIN_SERVING_REPOSITORY").ok().as_deref() == Some(path)
    {
        if let Ok(oid) = std::env::var("ASCIN_SERVING_SOURCE") {
            crate::git::check_pin(repo, &oid)?;
            return Ok(oid);
        }
    }
    crate::git::retain(repo, branch)
}

#[cfg(test)]
mod handoff_tests {
    use super::*;

    #[test]
    fn case_hints_keep_order_and_filter_case_definition_and_pin() {
        let db = Connection::open_in_memory().unwrap();
        db.execute_batch("CREATE TABLE occurrences(id TEXT,issue TEXT,definition TEXT,dispatcher TEXT);
            CREATE TABLE assignment_context(assignment TEXT,job TEXT);
            CREATE TABLE assignment_calls(assignment TEXT,invocation TEXT);
            CREATE TABLE calls(id TEXT,job TEXT,result TEXT,tool TEXT,state TEXT);
            CREATE TABLE job_start_here(job TEXT PRIMARY KEY,hints TEXT);
            CREATE TABLE job_source_commits(job TEXT,role TEXT,commit_id TEXT);
            CREATE TABLE source_members(source_set TEXT,role TEXT,operation TEXT,path TEXT);
            CREATE TABLE job_actions(job_type TEXT,role TEXT,operation TEXT,tool TEXT);").unwrap();
        let root = env!("CARGO_MANIFEST_DIR");
        let output = std::process::Command::new("git").args(["-C", root, "rev-parse", "HEAD"])
            .output().unwrap();
        assert!(output.status.success());
        let pin = String::from_utf8(output.stdout).unwrap().trim().to_owned();
        let hint = |line, commit: &str| json!({"source_set":"source","role":"code",
            "commit":commit,"path":"Cargo.toml","start_line":line,"end_line":line});
        db.execute("INSERT INTO source_members VALUES('source','code','read',?)", [root]).unwrap();
        db.execute("INSERT INTO job_source_commits VALUES('recipient','code',?)", [&pin]).unwrap();
        db.execute_batch("INSERT INTO job_actions VALUES('development','code','read','source.read.v1');
            INSERT INTO calls VALUES('case','origin',NULL,NULL,NULL);
            INSERT INTO occurrences VALUES('scoper','case','definition','route');
            INSERT INTO occurrences VALUES('other','other-case','definition','route');
            INSERT INTO occurrences VALUES('stale','case','other-definition','route');
            INSERT INTO assignment_context VALUES('scoper','managed');
            INSERT INTO assignment_context VALUES('other','foreign');
            INSERT INTO assignment_context VALUES('stale','stale');").unwrap();
        for (job, hints) in [("origin", json!([hint(1,&pin)])),
            ("managed", json!([hint(2,&pin),hint(3,"wrong-pin"),hint(1,&pin)])),
            ("foreign", json!([hint(4,&pin)])), ("stale", json!([hint(5,&pin)]))] {
            db.execute("INSERT INTO job_start_here VALUES(?,?)", params![job,hints.to_string()]).unwrap();
        }
        let job = Job { id:"recipient".into(),receiver:"receiver".into(),job_type:"development".into(),
            source_set:"source".into(),job_source_set:"job:recipient".into(),shared_source_sets:vec![],
            candidate:None,source_commits:Default::default() };
        inherit_case_hints(&db,"case","definition","route",&Actor::Operator,&job).unwrap();
        assert_eq!(serde_json::to_value(stored_hints(&db,"recipient").unwrap()).unwrap(),
            json!([hint(2,&pin),hint(1,&pin)]));
        let pointer = read_first_note(&db, &Actor::Operator, &job, 180).unwrap();
        assert!(pointer.contains("receipt.inspect.v1") && pointer.len() <= 180);
        assert!(!pointer.contains("Cargo.toml"));
        let with_lines = read_first_note(&db, &Actor::Operator, &job, 3000).unwrap();
        assert!(with_lines.contains("Cargo.toml") && with_lines.len() <= 3000);
        assert!(read_first_note(&db, &Actor::Operator, &job, 10).unwrap().is_empty());

    }
}
