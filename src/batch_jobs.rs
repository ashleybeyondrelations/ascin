//! Durable membership and manifest references for ordinary Ascin batch jobs.
use crate::{
    bridges::writable, store::{self, Admission},
    internal, jobs,
    participants::{forbidden, Actor},
    HttpError, Hub,
};
use axum::{
    extract::{Path, State},
    http::StatusCode,
    Extension, Json,
};
use rusqlite::{params, Connection, OptionalExtension};
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

pub const JOB_TYPE: &str = "ascin_maintenance_batch";

pub fn snapshot(db: &Connection, job: &str, revision: u64) -> Result<Vec<String>, HttpError> {
    let mut query = db.prepare("SELECT issue FROM batch_placements WHERE job=?1 AND revision<=?2 AND (removed_revision IS NULL OR removed_revision>?2) ORDER BY revision")
        .map_err(internal)?;
    let ids = query
        .query_map(params![job, revision], |r| r.get(0))
        .map_err(internal)?
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(internal)?;
    Ok(ids)
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct Placement {
    batch: Option<String>,
    expected_revision: Option<u64>,
    #[serde(default)]
    new_batch: bool,
}

fn conflict(detail: &str) -> HttpError {
    (StatusCode::CONFLICT, detail.into())
}

fn authorize(db: &Connection, actor: &Actor, issue: &str) -> Result<(), HttpError> {
    let authorized: bool = db
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM production_eligibility e
         JOIN calls origin ON origin.id=e.issue
         JOIN occurrences a ON a.id=json_extract(e.member,'$.disposable_occurrence')
         WHERE e.issue=? AND (?2='operator' OR 'participant:'||a.dispatcher=?2)
         AND NOT EXISTS (SELECT 1 FROM cancelled_jobs WHERE job=origin.job)
         AND NOT EXISTS (SELECT 1 FROM batch_units u WHERE u.parent=origin.id))",
            params![issue, actor.label()],
            |r| r.get(0),
        )
        .map_err(internal)?;
    if !authorized {
        return Err(forbidden());
    }
    Ok(())
}

pub async fn choices(
    State(hub): State<Hub>,
    Extension(actor): Extension<Actor>,
    Path(issue): Path<String>,
) -> Result<Json<Value>, HttpError> {
    let db = hub.db.lock().unwrap();
    authorize(&db, &actor, &issue)?;
    let mut query=db.prepare("SELECT job,revision FROM batch_drafts
        WHERE attempt IS NULL AND (SELECT count(*) FROM batch_placements m WHERE m.job=batch_drafts.job AND removed_revision IS NULL)<16 ORDER BY rowid LIMIT 16").map_err(internal)?;
    let batches = query
        .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, u64>(1)?)))
        .map_err(internal)?
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(internal)?;
    let choices = batches
        .into_iter()
        .map(|(job, revision)| {
            let members = snapshot(&db, &job, revision)?;
            Ok(json!({"batch":job,"revision":revision,"members":members}))
        })
        .collect::<Result<Vec<Value>, HttpError>>()?;
    Ok(Json(json!(choices)))
}

pub async fn place(
    State(hub): State<Hub>,
    Extension(actor): Extension<Actor>,
    Path(issue): Path<String>,
    Json(input): Json<Placement>,
) -> Result<Json<Value>, HttpError> {
    let mut db = hub.db.lock().unwrap();
    let tx = db.transaction().map_err(internal)?;
    let value = place_in(&tx,&actor,&issue,input)?;
    tx.commit().map_err(internal)?;
    Ok(Json(value))
}

fn place_in(tx: &rusqlite::Transaction<'_>, actor: &Actor, issue: &str, input: Placement)
    -> Result<Value,HttpError>
{
    writable(tx)?;
    authorize(tx, actor, issue)?;
    let held: bool = tx
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM batch_followup_groups WHERE parent=? AND kind<>'Batcher')
            OR coalesce((SELECT next_owner<>'Batcher' FROM batch_deferrals
        WHERE issue=?1 ORDER BY rowid DESC LIMIT 1),0)",
            [&issue],
            |r| r.get(0),
        )
        .map_err(internal)?;
    if held {
        return Err(conflict(
            "accepted version requires rework or a scope decision before placement",
        ));
    }
    if let Some((batch, revision)) = tx
        .query_row(
            "SELECT job,revision FROM batch_placements WHERE issue=? AND removed_revision IS NULL",
            [&issue],
            |r| Ok((r.get::<_, String>(0)?, r.get::<_, u64>(1)?)),
        )
        .optional()
        .map_err(internal)?
    {
        if input.batch.is_some_and(|wanted| wanted != batch)
            || input
                .expected_revision
                .is_some_and(|wanted| wanted.checked_add(1) != Some(revision))
        {
            return Err(conflict("accepted version already has a placement"));
        }
        return Ok(
            json!({"issue":issue,"batch":batch,"revision":revision})
        );
    }
    if input.batch.is_some() != input.expected_revision.is_some()
        || (input.new_batch && input.batch.is_some())
    {
        return Err(conflict("a named batch requires its expected revision"));
    }
    let generated = || format!("batch-{:x}", Sha256::digest(issue.as_bytes()))[..46].to_owned();
    let batch = if input.new_batch {
        generated()
    } else if let Some(batch) = input.batch {
        crate::validate_id(&batch)?;
        batch
    } else if let Some(batch) = tx.query_row(
        "SELECT job FROM batch_drafts WHERE attempt IS NULL AND (SELECT count(*) FROM batch_placements m WHERE m.job=batch_drafts.job AND removed_revision IS NULL)<16 ORDER BY rowid LIMIT 1", [],
        |r| r.get(0),
    ).optional().map_err(internal)? {
        batch
    } else {
        generated()
    };
    if jobs::lookup(&tx, &batch).map_err(internal)?.is_none() {
        let result = jobs::open_in(
            &tx,
            &batch,
            &jobs::OpenJob {
                candidate: None,
                receiver: "ascin.coordination".into(),
                job_type: JOB_TYPE.into(),
            },
            None,
        )
        .map_err(internal)?;
        if !matches!(result, jobs::Opening::Open(_)) {
            return Err(conflict("batch job source bindings unavailable"));
        }
    }
    if jobs::lookup(&tx, &batch)
        .map_err(internal)?
        .is_none_or(|j| j.job_type != JOB_TYPE)
    {
        return Err(conflict(
            "placement requires an Ascin maintenance batch job",
        ));
    }
    tx.execute(
        "INSERT OR IGNORE INTO batch_drafts(job) VALUES(?)",
        [&batch],
    )
    .map_err(internal)?;
    let revision = tx.query_row(
        "UPDATE batch_drafts SET revision=revision+1 WHERE job=?1 AND attempt IS NULL
          AND (SELECT count(*) FROM batch_placements m WHERE m.job=?1 AND removed_revision IS NULL)<16
          AND (?2 IS NULL OR revision=?2) RETURNING revision",
        params![batch, input.expected_revision], |r| r.get::<_,u64>(0),
    ).optional().map_err(internal)?.ok_or_else(|| conflict("batch membership is stale, full or frozen"))?;
    tx.execute(
        "INSERT INTO batch_placements(issue,job,revision) VALUES(?,?,?)",
        params![issue, batch, revision],
    )
    .map_err(internal)?;
    crate::batch_case_records::freeze(tx,&batch,revision,issue).map_err(internal)?;
    Ok(
        json!({"issue":issue,"batch":batch,"revision":revision})
    )
}

pub async fn inspect(
    State(hub): State<Hub>,
    Extension(actor): Extension<Actor>,
    Path(batch): Path<String>,
) -> Result<Json<Value>, HttpError> {
    let db = hub.db.lock().unwrap();
    if !actor.job(&db, &batch).map_err(internal)? {
        return Err(forbidden());
    }
    let (revision, attempt) = db
        .query_row(
            "SELECT revision,attempt FROM batch_drafts WHERE job=?",
            [&batch],
            |r| Ok((r.get::<_, u64>(0)?, r.get::<_, Option<String>>(1)?)),
        )
        .optional()
        .map_err(internal)?
        .ok_or_else(|| (StatusCode::NOT_FOUND, "unknown batch job".into()))?;
    let mut query = db
        .prepare(
            "SELECT revision,issue,reason,next_owner FROM batch_deferrals
        WHERE job=? ORDER BY revision,issue",
        )
        .map_err(internal)?;
    let deferred = query
        .query_map([&batch], |r| {
            Ok(json!({
                "revision":r.get::<_,u64>(0)?,"issue":r.get::<_,String>(1)?,
                "reason":r.get::<_,String>(2)?,"next_owner":r.get::<_,String>(3)?
            }))
        })
        .map_err(internal)?
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(internal)?;
    Ok(Json(
        json!({"job":batch,"revision":revision,"attempt":attempt,
        "issues":snapshot(&db,&batch,revision)?,"deferrals":deferred,"manifests":manifests(&db,&batch)?}),
    ))
}

// A Flow status claim carries only the batch the original caller can already inspect.
pub(crate) fn flow_status(
    db: &Connection,
    job: Option<&str>,
    caller: Option<&str>,
) -> Result<Value, HttpError> {
    let Some(job) = job else { return Ok(Value::Null) };
    let actor = match caller {
        Some("operator") => Actor::Operator,
        Some(caller) if caller.starts_with("participant:") =>
            Actor::Participant(caller["participant:".len()..].to_owned()),
        Some(caller) if caller.starts_with("assignment:") =>
            Actor::Assignment(caller["assignment:".len()..].to_owned()),
        _ => return Ok(Value::Null),
    };
    if !actor.job(db, job).map_err(internal)? {
        return Ok(Value::Null);
    }
    let draft = db.query_row(
        "SELECT revision,attempt FROM batch_drafts WHERE job=?",
        [job],
        |r| Ok((r.get::<_, u64>(0)?, r.get::<_, Option<String>>(1)?)),
    ).optional().map_err(internal)?;
    let Some((revision, attempt)) = draft else { return Ok(Value::Null) };
    let draft = json!({"job":job,"revision":revision,"attempt":attempt,
        "issues":snapshot(db, job, revision)?});
    match attempt {
        Some(attempt) => crate::production_batch::flow_status(db, draft, &attempt),
        None => Ok(json!({"draft":draft,"batch":null,"receipts":{}})),
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Revision {
    expected_revision: u64,
    supersedes: Option<String>,
    defer: Vec<Deferral>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Deferral {
    issue: String,
    reason: String,
    next_owner: String,
}

/// Canceled origins no longer consume open drafts. Active frozen attempts keep
/// their exact membership and outstanding preparation/reconciliation holds.
pub(crate) fn remove_cancelled_placements(db: &Connection, job: &str) -> store::Result<()> {
    let mut query = db.prepare("SELECT DISTINCT d.job FROM batch_drafts d
        JOIN batch_placements p ON p.job=d.job JOIN calls origin ON origin.id=p.issue
        WHERE origin.job=? AND p.removed_revision IS NULL AND (d.attempt IS NULL OR EXISTS(
            SELECT 1 FROM production_batches b WHERE b.id=d.attempt
            AND b.stage IN ('accepted','rejected','recovered')
            AND coalesce(json_extract(b.proof,'$.cancelled_publication.held'),0)=0
            AND NOT (json_type(b.proof,'$.cancelled_publication') IS NULL
                AND b.detail='selected issue cancelled before production dispatch'
                AND (coalesce(json_type(b.proof,'$.publish.id'),'')='text'
                    OR coalesce(json_type(b.proof,'$.accept_combined.report'),'')='text'))
            AND coalesce(json_extract(b.proof,'$.cancelled_preparation.held'),0)=0
            AND NOT (json_type(b.proof,'$.cancelled_preparation') IS NULL
                AND b.detail='selected issue cancelled before production dispatch'
                AND json_type(b.proof,'$.prepare.id')='text'
                AND json_type(b.proof,'$.prepare.state') IS NULL)))")?;
    let drafts = query.query_map([job], |row| row.get::<_,String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    drop(query);
    for draft in drafts {
        let revision: u64 = db.query_row("UPDATE batch_drafts SET revision=revision+1
            WHERE job=? RETURNING revision", [&draft], |row| row.get(0))?;
        db.execute("UPDATE batch_placements SET removed_revision=?1 WHERE job=?2 AND removed_revision IS NULL
            AND issue IN (SELECT id FROM calls WHERE job=?3)", params![revision,draft,job])?;
    }
    Ok(())
}

pub async fn revise(
    State(hub): State<Hub>,
    Extension(actor): Extension<Actor>,
    Path(batch): Path<String>,
    Json(input): Json<Revision>,
) -> Result<Json<Value>, HttpError> {
    if !matches!(actor, Actor::Operator) {
        return Err(forbidden());
    }
    let mut db = hub.db.lock().unwrap();
    let tx = db.transaction().map_err(internal)?;
    writable(&tx)?;
    let mut unique = std::collections::HashSet::new();
    if input.defer.iter().any(|member| !unique.insert(&member.issue)) {
        return Err(conflict("a revised member may appear only once"));
    }
    // Repeating the exact discard is a replay, never another membership revision.
    if !input.defer.is_empty() && input.defer.iter().all(|member| member.next_owner == "Discard") {
        let current: Option<(u64,Option<String>)> = tx.query_row(
            "SELECT revision,attempt FROM batch_drafts WHERE job=?", [&batch],
            |row| Ok((row.get(0)?,row.get(1)?))).optional().map_err(internal)?;
        if let Some(next) = input.expected_revision.checked_add(1) {
            if current == Some((next,None)) {
                let rows: i64 = tx.query_row("SELECT count(*) FROM batch_deferrals WHERE job=? AND revision=?",
                    params![batch,next], |row| row.get(0)).map_err(internal)?;
                let mut matches = rows == input.defer.len() as i64;
                for member in &input.defer {
                    matches &= tx.query_row("SELECT EXISTS(SELECT 1 FROM batch_deferrals WHERE job=?1 AND revision=?2
                        AND issue=?3 AND reason=?4 AND next_owner='Discard')",
                        params![batch,next,member.issue,member.reason], |row| row.get::<_,bool>(0)).map_err(internal)?;
                }
                if matches {
                    return Ok(Json(json!({"job":batch,"revision":next,"issues":snapshot(&tx,&batch,next)?})));
                }
            }
        }
    }
    if input.defer.is_empty() && input.supersedes.is_none() {
        return Err(conflict(
            "an open revision needs a named deferral to change its membership",
        ));
    }
    // Every revised candidate requires another explicit request and fresh verification.
    let revision=tx.query_row("UPDATE batch_drafts SET revision=revision+1,attempt=NULL
        WHERE job=?1 AND revision=?2 AND attempt IS ?3 AND (?3 IS NULL OR EXISTS(SELECT 1 FROM production_batches
            WHERE id=batch_drafts.attempt AND stage IN ('rejected','recovered')
            AND coalesce(json_extract(proof,'$.cancelled_publication.held'),0)=0
            AND NOT (json_type(proof,'$.cancelled_publication') IS NULL
                AND detail='selected issue cancelled before production dispatch'
                AND coalesce(json_type(request,'$.expected_main'),'')='text'
                AND (coalesce(json_type(proof,'$.publish.id'),'')='text'
                    OR coalesce(json_type(proof,'$.accept_combined.report'),'')='text')))) RETURNING revision",
        params![batch,input.expected_revision,input.supersedes],|r|r.get::<_,u64>(0),
    ).optional().map_err(internal)?.ok_or_else(|| conflict("batch revision or completed attempt changed"))?;
    for member in input.defer {
        if member.reason.trim().is_empty()
            || member.reason.len() > 4096
            || !matches!(member.next_owner.as_str(), "Batcher" | "Coder" | "Mediator" | "Discard")
        {
            return Err(conflict(
                "each member needs a reason and next_owner Batcher, Coder, Mediator or Discard",
            ));
        }
        let changed = tx
            .execute(
                "UPDATE batch_placements SET removed_revision=?
            WHERE job=? AND issue=? AND removed_revision IS NULL",
                params![revision, batch, member.issue],
            )
            .map_err(internal)?;
        if changed != 1 {
            return Err(conflict("deferred member does not belong to this revision"));
        }
        tx.execute(
            "INSERT INTO batch_deferrals VALUES(?,?,?,?,?)",
            params![
                batch,
                revision,
                member.issue,
                member.reason,
                member.next_owner
            ],
        )
        .map_err(internal)?;
        if member.next_owner == "Discard" {
            let origin: String = tx.query_row("SELECT job FROM calls WHERE id=?", [&member.issue],
                |row| row.get(0)).map_err(internal)?;
            let shared: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM calls WHERE job=?1
                AND tool='flow.start.v1' AND id<>?2 AND id NOT LIKE 'batch-utility-case-%')",
                params![origin,member.issue], |row| row.get(0)).map_err(internal)?;
            if shared { return Err(conflict("discard requires a case-owned intake job; shared intake still contains other cases")); }
            crate::lifetime::cancel_job_in(&tx,&origin,&actor.label()).map_err(internal)?;
        }
    }
    let issues = snapshot(&tx, &batch, revision)?;
    tx.commit().map_err(internal)?;
    Ok(Json(
        json!({"job":batch,"revision":revision,"issues":issues}),
    ))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SplitUnit {
    issue: String,
    scope: String,
    #[serde(default)]
    dependencies: Vec<String>,
}

// Each unit is an independently reviewed and accepted ordinary job. The split
// groups those exact versions; it does not turn an untested subset into a release.
pub async fn split(
    State(hub): State<Hub>,
    Extension(actor): Extension<Actor>,
    Path(parent): Path<String>,
    Json(units): Json<Vec<SplitUnit>>,
) -> Result<Json<Value>, HttpError> {
    if !matches!(actor, Actor::Operator) {
        return Err(forbidden());
    }
    let mut db = hub.db.lock().unwrap();
    let tx = db.transaction().map_err(internal)?;
    let result = split_in(&tx,&actor,&parent,units)?;
    tx.commit().map_err(internal)?;
    Ok(Json(result))
}

fn split_in(tx: &rusqlite::Transaction<'_>, actor: &Actor, parent: &str, units: Vec<SplitUnit>)
    -> Result<Value,HttpError>
{
    if !(2..=16).contains(&units.len()) {
        return Err(conflict("split requires 2-16 independently accepted units"));
    }
    writable(tx)?;
    let prior = self::units(&tx, &parent)?;
    if !prior.is_empty() {
        if prior.len() == units.len()
            && prior.iter().zip(&units).all(|(a, b)| {
                a["issue"] == b.issue
                    && a["scope"] == b.scope
                    && a["dependencies"] == json!(b.dependencies)
            })
        {
            return Ok(json!({"parent":parent,"units":units.len()}));
        }
        return Err(conflict(
            "this accepted version already has a different split",
        ));
    }
    if tx
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM batch_units WHERE issue=?)",
            [&parent],
            |r| r.get::<_, bool>(0),
        )
        .map_err(internal)?
    {
        return Err(conflict("a split unit cannot be split again"));
    }
    authorize(&tx, &actor, &parent)?;
    let mut earlier = std::collections::HashSet::new();
    for unit in &units {
        if unit.scope.trim().is_empty()
            || unit.scope.len() > 4096
            || unit.issue == parent
            || unit.dependencies.iter().any(|dep| !earlier.contains(dep))
            || !earlier.insert(unit.issue.clone())
        {
            return Err(conflict(
                "units must be distinct and dependencies must precede their dependents",
            ));
        }
        authorize(&tx, &actor, &unit.issue)?;
        let free: bool=tx.query_row("SELECT
            (SELECT parent.owner FROM calls c JOIN jobs parent ON parent.id=c.job WHERE c.id=?1)
            IS (SELECT child.owner FROM calls c JOIN jobs child ON child.id=c.job WHERE c.id=?2)
            AND NOT EXISTS(SELECT 1 FROM batch_placements WHERE issue IN (?1,?2) AND removed_revision IS NULL)
            AND NOT EXISTS(SELECT 1 FROM batch_units WHERE parent=?2 OR issue=?2)
            AND NOT EXISTS(SELECT 1 FROM production_batches b,json_each(b.members) m
                WHERE json_extract(m.value,'$.issue') IN (?1,?2) AND b.stage NOT IN ('rejected','recovered'))",
            params![parent,unit.issue], |r|r.get(0)).map_err(internal)?;
        if !free {
            return Err(conflict(
                "a split requires unplaced accepted units of the same owner",
            ));
        }
        tx.execute(
            "INSERT INTO batch_units VALUES(?,?,?,?)",
            params![
                parent,
                unit.issue,
                unit.scope,
                json!(unit.dependencies).to_string()
            ],
        )
        .map_err(internal)?;
    }
    Ok(json!({"parent":parent,"units":earlier.len()}))
}

pub fn dependencies(db: &Connection, issues: &[String]) -> Result<(), HttpError> {
    let mut earlier = std::collections::HashSet::new();
    for issue in issues {
        let parent: bool = db
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM batch_units WHERE parent=?)",
                [issue],
                |r| r.get(0),
            )
            .map_err(internal)?;
        if parent {
            return Err(conflict(
                "a split parent is delivered through its independently accepted units",
            ));
        }
        let raw = db
            .query_row(
                "SELECT dependencies FROM batch_units WHERE issue=?",
                [issue],
                |r| r.get::<_, String>(0),
            )
            .optional()
            .map_err(internal)?;
        if let Some(raw) = raw {
            let deps: Vec<String> = serde_json::from_str(&raw).map_err(internal)?;
            for dep in deps {
                let delivered: bool = db
                    .query_row(
                        "SELECT EXISTS(SELECT 1 FROM production_batches b,json_each(b.members) m
                    WHERE b.stage='accepted' AND json_extract(m.value,'$.issue')=?)",
                        [&dep],
                        |r| r.get(0),
                    )
                    .map_err(internal)?;
                if !delivered && !earlier.contains(&dep) {
                    return Err(conflict(
                        "batch must deliver dependencies before their dependents",
                    ));
                }
            }
        }
        earlier.insert(issue.clone());
    }
    Ok(())
}

pub fn units(db: &Connection, issue: &str) -> Result<Vec<Value>, HttpError> {
    let mut stmt = db
        .prepare(
            "SELECT u.issue,u.scope,u.dependencies,EXISTS(SELECT 1 FROM production_batches b,
        json_each(b.members) m WHERE b.stage='accepted' AND json_extract(m.value,'$.issue')=u.issue)
        FROM batch_units u WHERE u.parent=? ORDER BY u.rowid",
        )
        .map_err(internal)?;
    let result = stmt
        .query_map([issue], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, bool>(3)?,
            ))
        })
        .map_err(internal)?
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(internal)?;
    result.into_iter().map(|(issue,scope,deps,delivered)| {
        let dependencies:Value=serde_json::from_str(&deps).map_err(internal)?;
        Ok(json!({"issue":issue,"scope":scope,"dependencies":dependencies,"delivered":delivered}))
    }).collect()
}

pub async fn job_manifests(
    State(hub): State<Hub>,
    Extension(actor): Extension<Actor>,
    Path(job): Path<String>,
) -> Result<Json<Value>, HttpError> {
    let db = hub.db.lock().unwrap();
    if !actor.job(&db, &job).map_err(internal)? {
        return Err(forbidden());
    }
    if jobs::lookup(&db, &job).map_err(internal)?.is_none() {
        return Err((StatusCode::NOT_FOUND, "unknown job".into()));
    }
    Ok(Json(manifests(&db, &job)?))
}

pub fn manifests(db: &Connection, job: &str) -> Result<Value, HttpError> {
    let mut stmt = db
        .prepare(
            "SELECT revision,release,sha256 FROM job_release_manifests WHERE job=? ORDER BY rowid",
        )
        .map_err(internal)?;
    let rows = stmt.query_map([job], |r| Ok(json!({
        "revision":r.get::<_,String>(0)?,"release_id":r.get::<_,String>(1)?,"manifest_sha256":r.get::<_,String>(2)?
    }))).map_err(internal)?.collect::<rusqlite::Result<Vec<_>>>().map_err(internal)?;
    Ok(json!(rows))
}

pub fn pin_manifest(
    db: &Connection,
    job: &str,
    revision: &str,
    release: &Value,
) -> Result<(), HttpError> {
    let id = release["release_id"]
        .as_str()
        .ok_or_else(|| conflict("release identity is missing"))?;
    let sha = release["manifest_sha256"]
        .as_str()
        .ok_or_else(|| conflict("manifest digest is missing"))?;
    let saved = crate::release::lookup(db, id)
        .map_err(internal)?
        .ok_or_else(|| conflict("manifest publication is missing"))?;
    if saved["manifest_sha256"] != sha {
        return Err(conflict("manifest digest differs from publication"));
    }
    let changed = db
        .execute(
            "INSERT INTO job_release_manifests VALUES(?,?,?,?)
        ON CONFLICT(job,revision) DO UPDATE SET revision=excluded.revision
        WHERE release=excluded.release AND sha256=excluded.sha256",
            params![job, revision, id, sha],
        )
        .map_err(internal)?;
    if changed != 1 {
        return Err(conflict(
            "job revision already has a different release manifest",
        ));
    }
    Ok(())
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Followup {
    report: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ProposedSplit {
    units: Vec<ProposedUnit>,
    reason: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ProposedUnit {
    key: String,
    scope: String,
    #[serde(default)]
    dependencies: Vec<String>,
}

fn dispatcher(actor: &Actor) -> Result<&str,HttpError> {
    match actor {
        Actor::Participant(id) if id == "flow-route" => Ok(id),
        _ => Err(forbidden()),
    }
}

fn create_group(
    tx: &rusqlite::Transaction<'_>, actor: &Actor, parent: &str, basis: &str,
    kind: &str, detail: &str, units: Vec<ProposedUnit>,
) -> Result<Value,HttpError> {
    let owner = dispatcher(actor)?;
    let id = format!("followup-{:x}",Sha256::digest(json!([parent,basis,kind]).to_string()))[..50].to_owned();
    if tx.query_row("SELECT EXISTS(SELECT 1 FROM batch_followup_groups WHERE id=?)",[&id],|r|r.get::<_,bool>(0))
        .map_err(internal)?
    {
        return Ok(json!({"group":id,"parent":parent}));
    }
    authorize(tx,actor,parent)?;
    if units.is_empty() || units.len()>16 || (kind == "split" && units.len()<2) || detail.trim().is_empty()
        || detail.len() > 4096 || tx.query_row("SELECT EXISTS(SELECT 1 FROM batch_placements WHERE issue=?1 AND removed_revision IS NULL
                                               UNION ALL SELECT 1 FROM batch_followup_groups WHERE parent=?1)",[parent],|r|r.get::<_,bool>(0)).map_err(internal)?
    {
        return Err(conflict("managed follow-up requires an unplaced parent, a reason and bounded units"));
    }
    let job: String = tx.query_row("SELECT job FROM calls WHERE id=?",[parent],|r|r.get(0)).map_err(internal)?;
    tx.execute("INSERT INTO batch_followup_groups(id,parent,dispatcher,kind,details) VALUES(?,?,?,?,?)",
        params![id,parent,owner,kind,detail]).map_err(internal)?;
    let mut prior = std::collections::BTreeMap::<String,String>::new();
    for (position,unit) in units.into_iter().enumerate() {
        crate::validate_id(&unit.key)?;
        if unit.scope.trim().is_empty() || unit.scope.len()>2400 || prior.contains_key(&unit.key) {
            return Err(conflict("managed units must have distinct labels and nonempty bounded scope"));
        }
        let dependencies = unit.dependencies.iter().map(|key| prior.get(key).cloned()
            .ok_or_else(|| conflict("dependencies must precede their managed units"))).collect::<Result<Vec<_>,_>>()?;
        let child = format!("batch-unit-{:x}",Sha256::digest(json!([id,position]).to_string()))[..55].to_owned();
        let request = format!("Follow up on accepted case {parent}. {detail}\n\nUnit scope: {}",unit.scope);
        if request.len()>4096 {
            return Err(conflict("unit brief exceeds the intake limit"));
        }
        match store::admit_as(tx,&Actor::Operator,&child,"flow.start.v1",Some(&job),&json!({"request":request}))
            .map_err(internal)?
        {
            Admission::Accepted(_) => {}
            Admission::Draining => return Err(crate::draining()),
            _ => return Err(conflict("the accepted case no longer has an available managed intake")),
        }
        tx.execute("INSERT INTO batch_followup_children VALUES(?,?,?,?,?)",
            params![id,child,position,unit.scope,json!(dependencies).to_string()]).map_err(internal)?;
        prior.insert(unit.key,child);
    }
    Ok(json!({"group":id,"parent":parent}))
}

pub async fn propose_split(State(hub):State<Hub>,Extension(actor):Extension<Actor>,
    Path(parent):Path<String>,Json(input):Json<Followup>) -> Result<Json<Value>,HttpError>
{
    let owner = dispatcher(&actor)?;
    let mut db = hub.db.lock().unwrap();
    let tx = db.transaction().map_err(internal)?;
    let detail:String = tx.query_row(
        "SELECT json_extract(r.result,'$.detail') FROM occurrences o JOIN calls r ON r.id=o.report
          JOIN calls a ON a.id=o.id
          WHERE o.issue=? AND o.dispatcher=? AND o.report=? AND a.state='succeeded' AND r.state='succeeded'
            AND json_extract(o.request,'$.role')='batcher.flow.v1' AND json_extract(r.result,'$.outcome')='passed'",
        params![parent,owner,input.report],|r|r.get(0)).optional().map_err(internal)?.ok_or_else(forbidden)?;
    let plan: ProposedSplit = serde_json::from_str(&detail).map_err(|_| conflict("Batcher report does not contain a managed split"))?;
    let result = create_group(&tx,&actor,&parent,&input.report,"split",&plan.reason,plan.units)?;
    tx.commit().map_err(internal)?;
    Ok(Json(result))
}

pub async fn followup_child(State(hub):State<Hub>,Extension(actor):Extension<Actor>,
    Path(child):Path<String>) -> Result<Json<Value>,HttpError>
{
    let owner = dispatcher(&actor)?;
    let db = hub.db.lock().unwrap();
    let result = db.query_row(
        "SELECT g.id,g.parent,g.kind FROM batch_followup_children c JOIN batch_followup_groups g ON g.id=c.group_id
          WHERE c.child=? AND g.dispatcher=?",
        params![child,owner],|r|Ok(json!({"group":r.get::<_,String>(0)?,"parent":r.get::<_,String>(1)?,"kind":r.get::<_,String>(2)?})))
        .optional().map_err(internal)?.ok_or_else(|| (StatusCode::NOT_FOUND,"unknown managed follow-up".into()))?;
    Ok(Json(result))
}

pub async fn advance_followup(State(hub):State<Hub>,Extension(actor):Extension<Actor>)
    -> Result<Json<Value>,HttpError>
{
    let owner = dispatcher(&actor)?;
    let mut db = hub.db.lock().unwrap();
    let tx = db.transaction().map_err(internal)?;
    writable(&tx)?;
    // Repair replacement placements left by a pre-upgrade cancellation. This
    // uses the same guarded cleanup as a new cancellation and preserves holds.
    let cancelled = {
        let mut query = tx.prepare("SELECT DISTINCT c.job FROM cancelled_jobs c
            JOIN calls origin ON origin.job=c.job JOIN batch_placements p ON p.issue=origin.id
            JOIN batch_drafts d ON d.job=p.job LEFT JOIN production_batches b ON b.id=d.attempt
            WHERE p.removed_revision IS NULL AND (d.attempt IS NULL OR (
                b.stage IN ('accepted','rejected','recovered')
                AND coalesce(json_extract(b.proof,'$.cancelled_publication.held'),0)=0
            AND NOT (json_type(b.proof,'$.cancelled_publication') IS NULL
                AND b.detail='selected issue cancelled before production dispatch'
                AND (coalesce(json_type(b.proof,'$.publish.id'),'')='text'
                    OR coalesce(json_type(b.proof,'$.accept_combined.report'),'')='text'))
                AND coalesce(json_extract(b.proof,'$.cancelled_preparation.held'),0)=0
                AND NOT (json_type(b.proof,'$.cancelled_preparation') IS NULL
                    AND b.detail='selected issue cancelled before production dispatch'
                    AND json_type(b.proof,'$.prepare.id')='text'
                    AND json_type(b.proof,'$.prepare.state') IS NULL))) LIMIT 64").map_err(internal)?;
        let rows=query.query_map([], |row| row.get::<_,String>(0)).map_err(internal)?
            .collect::<rusqlite::Result<Vec<_>>>().map_err(internal)?;
        rows
    };
    for job in cancelled { remove_cancelled_placements(&tx,&job).map_err(internal)?; }
    let deferred: Option<(String,String,String,i64,String)> = tx.query_row(
        "SELECT d.issue,d.next_owner,d.reason,d.revision,d.job FROM batch_deferrals d
          JOIN production_eligibility e ON e.issue=d.issue
          JOIN calls origin ON origin.id=d.issue
          JOIN occurrences a ON a.id=json_extract(e.member,'$.disposable_occurrence')
          WHERE a.dispatcher=? AND d.next_owner<>'Discard'
            AND NOT EXISTS(SELECT 1 FROM cancelled_jobs WHERE job=origin.job)
            AND NOT EXISTS(SELECT 1 FROM batch_followup_groups g WHERE g.parent=d.issue)
            AND NOT EXISTS(SELECT 1 FROM batch_placements p WHERE p.issue=d.issue AND p.removed_revision IS NULL)
            AND NOT EXISTS(SELECT 1 FROM batch_deferrals later WHERE later.issue=d.issue AND later.rowid>d.rowid)
          ORDER BY d.rowid LIMIT 1",
        [owner],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?))).optional().map_err(internal)?;
    if let Some((issue,kind,reason,revision,batch)) = deferred {
        if kind == "Batcher" {
            let placement = place_in(&tx,&actor,&issue,Placement {batch:None,expected_revision:None,new_batch:true})?;
            let group = format!("relocated-{:x}",Sha256::digest(json!([issue,batch,revision]).to_string()))[..50].to_owned();
            tx.execute("INSERT INTO batch_followup_groups VALUES(?,?,?,?,?,1)",
                params![group,issue,owner,kind,reason]).map_err(internal)?;
            tx.commit().map_err(internal)?;
            return Ok(Json(json!({"group":group,"parent":issue,"placement":placement,"completed":true})));
        }
        let result=create_group(&tx,&actor,&issue,&format!("{batch}-{revision}"),&kind,&reason,
            vec![ProposedUnit {key:"replacement".into(),scope:format!("Address the saved {kind} deferral and independently validate the revised candidate."),dependencies:vec![]}])?;
        tx.commit().map_err(internal)?;
        return Ok(Json(result));
    }
    let ready: Option<(String,String,String)> = tx.query_row(
        "SELECT g.id,g.parent,g.kind FROM batch_followup_groups g WHERE g.dispatcher=? AND g.completed=0
        AND NOT EXISTS(SELECT 1 FROM calls origin JOIN cancelled_jobs c ON c.job=origin.job WHERE origin.id=g.parent)
        AND NOT EXISTS(SELECT 1 FROM batch_followup_children c LEFT JOIN production_eligibility e ON e.issue=c.child
                       WHERE c.group_id=g.id AND e.issue IS NULL)
        ORDER BY g.rowid LIMIT 1",[owner],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?)))
        .optional().map_err(internal)?;
    let Some((group,parent,kind))=ready else {
        tx.commit().map_err(internal)?;
        return Ok(Json(Value::Null));
    };
    let units = {
        let mut query=tx.prepare("SELECT child,scope,dependencies FROM batch_followup_children WHERE group_id=? ORDER BY position").map_err(internal)?;
        let rows = query.query_map([&group],|r|Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?,r.get::<_,String>(2)?)))
            .map_err(internal)?.collect::<Result<Vec<_>,_>>().map_err(internal)?;
        rows.into_iter().map(|(issue,scope,deps)|Ok(SplitUnit {issue,scope,dependencies:serde_json::from_str(&deps).map_err(internal)?}))
            .collect::<Result<Vec<_>,HttpError>>()?
    };
    let children = units.iter().map(|u|u.issue.clone()).collect::<Vec<_>>();
    if kind=="split" {
        split_in(&tx,&actor,&parent,units)?;
    }
    let first = place_in(&tx,&actor,&children[0],Placement {batch:None,expected_revision:None,new_batch:true})?;
    let batch = first["batch"].as_str().ok_or_else(|| internal("missing managed batch placement"))?;
    let mut revision = first["revision"].as_u64().ok_or_else(|| internal("missing managed batch revision"))?;
    for child in &children[1..] {
        let result = place_in(&tx,&actor,child,Placement {batch:Some(batch.to_owned()),expected_revision:Some(revision),new_batch:false})?;
        revision = result["revision"].as_u64().ok_or_else(|| internal("missing managed batch revision"))?;
    }
    tx.execute("UPDATE batch_followup_groups SET completed=1 WHERE id=?",[&group]).map_err(internal)?;
    tx.commit().map_err(internal)?;
    Ok(Json(json!({"group":group,"parent":parent,"batch":batch,"revision":revision,"children":children,"completed":true})))
}

#[cfg(test)]
mod cleanup_tests {
    use super::*;

    #[test]
    fn cancellation_removes_relocated_drafts_but_keeps_frozen_effect_holds() {
        let mut db=Connection::open_in_memory().unwrap();
        db.execute_batch("CREATE TABLE calls(id TEXT,job TEXT);
            CREATE TABLE production_batches(id TEXT,stage TEXT,proof TEXT,detail TEXT DEFAULT '');
            CREATE TABLE batch_drafts(job TEXT PRIMARY KEY,revision INTEGER,attempt TEXT);
            CREATE TABLE batch_placements(issue TEXT,job TEXT,removed_revision INTEGER);
            INSERT INTO calls VALUES('canceled','origin'),('unrelated','another-origin');
            INSERT INTO production_batches(id,stage,proof) VALUES('active','prepare','{}'),
                ('held','rejected','{\"cancelled_preparation\":{\"held\":true}}'),
                ('settled','rejected','{\"cancelled_preparation\":{\"held\":false}}');
            INSERT INTO batch_drafts VALUES('replacement',2,NULL),('active-draft',3,'active'),
                ('held-draft',4,'held'),('settled-draft',5,'settled');
            INSERT INTO batch_placements VALUES('canceled','replacement',NULL),('unrelated','replacement',NULL),
                ('canceled','active-draft',NULL),('canceled','held-draft',NULL),('canceled','settled-draft',NULL);").unwrap();
        {
            let tx=db.transaction().unwrap();
            remove_cancelled_placements(&tx,"origin").unwrap();
            // An interrupted transaction must not partially remove consumers.
        }
        assert_eq!(db.query_row("SELECT count(*) FROM batch_placements WHERE removed_revision IS NOT NULL",[],|r|r.get::<_,i64>(0)).unwrap(),0);
        let tx=db.transaction().unwrap();remove_cancelled_placements(&tx,"origin").unwrap();tx.commit().unwrap();
        assert_eq!(db.query_row("SELECT count(*) FROM batch_placements WHERE removed_revision IS NOT NULL",[],|r|r.get::<_,i64>(0)).unwrap(),2);
        assert_eq!(db.query_row("SELECT revision FROM batch_drafts WHERE job='replacement'",[],|r|r.get::<_,u64>(0)).unwrap(),3);
        assert!(db.query_row("SELECT removed_revision IS NULL FROM batch_placements WHERE issue='unrelated'",[],|r|r.get::<_,bool>(0)).unwrap());
        remove_cancelled_placements(&db,"origin").unwrap();
        assert_eq!(db.query_row("SELECT revision FROM batch_drafts WHERE job='replacement'",[],|r|r.get::<_,u64>(0)).unwrap(),3);
        db.execute("UPDATE production_batches SET proof='{\"cancelled_preparation\":{\"held\":false}}' WHERE id='held'",[]).unwrap();
        remove_cancelled_placements(&db,"origin").unwrap();
        assert_eq!(db.query_row("SELECT removed_revision FROM batch_placements WHERE job='held-draft'",[],|r|r.get::<_,u64>(0)).unwrap(),5);
    }
}
