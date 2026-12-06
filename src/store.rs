use crate::jobs::Job;
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};

pub type Error = Box<dyn std::error::Error + Send + Sync>;
pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug, Deserialize, Serialize)]
pub struct Tool {
    pub id: String,
    pub description: String,
    pub program: String,
    pub args: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub output_binary: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub protocol: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input_schema: Option<serde_json::Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub artifact_field: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub output_schema: Option<crate::schema::Schema>,
}

#[derive(Debug, Serialize)]
pub struct Receipt {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub caller: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub executable_sha256: Option<String>,
    pub id: String,
    pub tool: String,
    pub job: Option<Job>,
    pub state: String,
    pub detail: Option<String>,
    pub artifact_sha256: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub implementation: Option<crate::revisions::Pin>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tool_set: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub result: Option<serde_json::Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub deployment_failure: Option<serde_json::Value>,
}

const MIGRATIONS: [(&str, &str); 49] = [
    ("maintenance.v1", include_str!("maintenance.sql")),
    ("git-sources.v2", include_str!("git_sources.sql")),
    ("authoring.v3", include_str!("authoring.sql")),
    ("provisioning.v4", include_str!("provisioning.sql")),
    ("release.v5", include_str!("release.sql")),
    ("migration.v6", include_str!("migration.sql")),
    ("rollout.v7", include_str!("rollout.sql")),
    ("tool-revisions.v8", include_str!("tool_revisions.sql")),
    ("tool-sets.v9", include_str!("tool_sets.sql")),
    ("launcher-release.v10", include_str!("launcher_release.sql")),
    (
        "maintenance-rollout.v11",
        include_str!("maintenance_rollout.sql"),
    ),
    ("participants.v12", include_str!("participants.sql")),
    ("capabilities.v13", include_str!("capabilities.sql")),
    ("control.v14", include_str!("control.sql")),
    ("events.v15", include_str!("events.sql")),
    ("connectors.v16", include_str!("connectors.sql")),
    ("worker-pools.v17", include_str!("workers.sql")),
    ("bridge.v18", include_str!("bridges.sql")),
    ("chains.v19", include_str!("chains.sql")),
    ("assignment-context.v20", include_str!("contexts.sql")),
    (
        "remote-operations.v21",
        include_str!("remote_operations.sql"),
    ),
    ("session-waits.v22", include_str!("waits.sql")),
    ("compositions.v23", include_str!("compositions.sql")),
    (
        "remote-compositions.v24",
        include_str!("remote_compositions.sql"),
    ),
    ("registry-sources-custody.v25", include_str!("registry.sql")),
    ("source-selection.v26", include_str!("source_selection.sql")),
    ("case-roles.v27", include_str!("case_roles.sql")),
    ("job-sources.v28", include_str!("job_sources.sql")),
    ("occurrences.v29", include_str!("occurrences.sql")),
    ("allowances.v30", include_str!("allowances.sql")),
    ("production-batch.v31", include_str!("production_batch.sql")),
    (
        "publication-preflight.v32",
        include_str!("publication_preflight.sql"),
    ),
    (
        "preflight-artifact.v33",
        include_str!("preflight_artifact.sql"),
    ),
    (
        "originating-thread.v34",
        include_str!("originating_thread.sql"),
    ),
    ("batch-jobs.v35", include_str!("batch_jobs.sql")),
    (
        "batch-units-parent-index.v36",
        include_str!("batch_units_parent_index.sql"),
    ),
    ("job-start-here.v37", include_str!("job_start_here.sql")),
    ("managed-job-start-here.v38", include_str!("managed_job_start_here.sql")),
    ("reviewed-release-schema.v39", include_str!("smoke_reviewed_schema.sql")),
    ("managed-release-components.v40", include_str!("release_components.sql")),
    ("owner-callback-notices.v41", include_str!("owner_callback_notices.sql")),
    ("occurrence-handoffs.v42", include_str!("occurrence_handoffs.sql")),
    ("allowance-pauses.v43", include_str!("allowance_pauses.sql")),
    ("regression-replacements.v44", include_str!("regression_replacements.sql")),
    ("case-records.v45", include_str!("case_records.sql")),
    ("source-sections.v46", include_str!("source_sections.sql")),
    ("batch-case-records.v47", include_str!("batch_case_records.sql")),
    ("bounded-flow-status.v48", include_str!("bounded_status.sql")),
    ("mediator-decision-log.v49", include_str!("mediator_decision_log.sql")),
];

pub fn migration_names(from: usize, to: usize) -> Vec<&'static str> {
    MIGRATIONS[from..to].iter().map(|(name, _)| *name).collect()
}

pub fn initialize(db: &mut Connection, source: &str) -> Result<()> {
    prepare(db, source, true)
}

pub fn prepare(db: &mut Connection, source: &str, recover: bool) -> Result<()> {
    db.execute_batch(
        "PRAGMA journal_mode=WAL;
         PRAGMA synchronous=FULL;
         PRAGMA foreign_keys=ON;
         CREATE TABLE IF NOT EXISTS workspace(path TEXT NOT NULL);
         CREATE TABLE IF NOT EXISTS tools(id TEXT PRIMARY KEY, definition TEXT NOT NULL);
         CREATE TABLE IF NOT EXISTS calls(
             id TEXT PRIMARY KEY, tool TEXT NOT NULL REFERENCES tools(id),
             state TEXT NOT NULL, detail TEXT, artifact_sha256 TEXT
         );",
    )?;
    let tx = db.transaction()?;
    let prior: Option<String> = tx
        .query_row("SELECT path FROM workspace", [], |r| r.get(0))
        .optional()?;
    match prior {
        Some(path) if path != source => {
            return Err("state belongs to another source workspace".into())
        }
        None => {
            tx.execute("INSERT INTO workspace VALUES (?)", [source])?;
        }
        _ => {}
    }

    let seeds: Vec<Tool> = serde_json::from_str(include_str!("../tools.json"))?;
    // Migrations can reference seeded tools and apply declared seed updates
    // before the exact-definition check. Both steps use the same transaction.
    let definitions = seeds
        .iter()
        .map(|tool| Ok((tool, serde_json::to_string(tool)?)))
        .collect::<serde_json::Result<Vec<_>>>()?;
    for (tool, definition) in &definitions {
        tx.execute(
            "INSERT OR IGNORE INTO tools VALUES (?, ?)",
            params![tool.id, definition],
        )?;
    }
    let version = tx.pragma_query_value(None, "user_version", |r| r.get::<_, usize>(0))?;
    if version > MIGRATIONS.len() {
        return Err(format!("unsupported coordination schema {version}").into());
    }
    for (name, sql) in &MIGRATIONS[version..] {
        tx.execute_batch(sql)?;
        if *name == "allowance-pauses.v43" {
            crate::allowances::backfill_pauses(&tx)?;
        }
    }
    tx.execute(
        "INSERT OR IGNORE INTO job_actions VALUES
         ('ascin.case.v1','case.route.v1','',''),
         ('ascin.case.v1','case.assignment-context.read.v1','',''),
         ('ascin.case.v1','case.rehearse.v1','coordination-source','read'),
         ('ascin.case.v1','case.runtime.read.v1','',''),
         ('ascin.development.v1','case.rehearse.v1','coordination-source','read'),
         ('ascin.development.v1','case.runtime.read.v1','','')",
        [],
    )?;
    // Receipt-only operation. The owner HTTP boundary authenticates and completes it
    // within one transaction; no agent role receives this action.
    tx.execute("INSERT OR IGNORE INTO job_actions SELECT id,'owner.test-scope.v1','','' FROM job_types",[])?;
    for (tool, definition) in definitions {
        let stored: String =
            tx.query_row("SELECT definition FROM tools WHERE id=?", [&tool.id], |r| {
                r.get(0)
            })?;
        if stored != definition {
            return Err(format!("changed definition for immutable tool {}", tool.id).into());
        }
    }
    if recover {
        crate::provision_recovery::recover_after_restart(&tx)?;
        tx.execute("UPDATE calls SET state='queued' WHERE state='running' AND id IN(SELECT assignment FROM recoverable_sessions)",[])?;
        tx.execute("UPDATE calls SET state='interrupted', detail='Coordinator exited before recording the outcome' WHERE state='running'", [])?;
        crate::tool_sets::recover_waiting(&tx)?;
    }
    tx.commit()?;
    Ok(())
}

pub fn list(db: &Connection) -> Result<Vec<Tool>> {
    let mut stmt = db.prepare("SELECT definition FROM tools ORDER BY id")?;
    let mut tools = Vec::new();
    for entry in stmt.query_map([], |row| row.get::<_, String>(0))? {
        tools.push(serde_json::from_str(&entry?)?);
    }
    Ok(tools)
}

pub fn receipt(db: &Connection, id: &str) -> rusqlite::Result<Option<Receipt>> {
    db.query_row(
        "SELECT c.id,c.tool,c.state,c.detail,c.artifact_sha256,j.id,j.receiver,j.job_type,j.source_set,j.candidate,c.result,r.id,r.commit_id,coalesce(c.tool_set,c.composition),c.caller,(SELECT digest FROM native_pins WHERE invocation=c.id),
          CASE WHEN c.state='failed' AND c.tool IN ('maintenance.deploy.v1','maintenance.observe.v1')
            THEN (SELECT CASE WHEN json_type(outcome,'$.target_evidence')='object'
                THEN json_extract(outcome,'$.target_evidence') END FROM receiver_attempts WHERE invocation=c.id) END
         FROM calls c LEFT JOIN jobs j ON j.id=c.job LEFT JOIN tool_revisions r ON r.id=c.tool_revision WHERE c.id=?",
        [id],
        |row| {
            Ok(Receipt {
                caller: row.get(14)?, executable_sha256:row.get(15)?,
                id: row.get(0)?,
                tool: row.get(1)?,
                job: if row.get::<_, Option<String>>(5)?.is_some() {
                    Some(Job::from_row(db,row,5)?)
                } else {None},
                result: row.get::<_,Option<String>>(10)?.map(|s| serde_json::from_str(&s)
                      .map_err(|e|rusqlite::Error::FromSqlConversionFailure(10,rusqlite::types::Type::Text,Box::new(e)))).transpose()?,
                deployment_failure: row.get::<_,Option<String>>(16)?.map(|s| serde_json::from_str(&s)
                      .map_err(|e|rusqlite::Error::FromSqlConversionFailure(16,rusqlite::types::Type::Text,Box::new(e)))).transpose()?,
                state: row.get(2)?,
                detail: row.get(3)?,
                artifact_sha256: row.get(4)?,
                tool_set: row.get(13)?,
                implementation: row.get::<_,Option<String>>(11)?.map(|revision| {
                    Ok::<_,rusqlite::Error>(crate::revisions::Pin { revision, commit:row.get(12)? })
                }).transpose()?,

            })
        },
    )
    .optional()
}

pub enum Admission {
    Accepted(Receipt),
    UnknownTool,
    Unselected,
    UnknownJob,
    JobRequired,
    BadInput,
    Draining,
    Forbidden,
    Conflict,
    Retired,
}

pub(crate) fn retired(db: &Connection, id: &str) -> rusqlite::Result<bool> {
    db.query_row("SELECT EXISTS(SELECT 1 FROM retired_call_identities WHERE id=?)", [id], |r| r.get(0))
}

#[cfg(test)]
pub fn admit(
    db: &Connection,
    id: &str,
    tool: &str,
    job: Option<&str>,
    input: &serde_json::Value,
) -> Result<Admission> {
    let tx = db.unchecked_transaction()?;
    let outcome = admit_as(
        &tx,
        &crate::participants::Actor::Operator,
        id,
        tool,
        job,
        input,
    )?;
    if matches!(outcome, Admission::Accepted(_)) {
        tx.commit()?;
    }
    Ok(outcome)
}

pub fn admit_as(
    db: &Connection,
    actor: &crate::participants::Actor,
    id: &str,
    tool: &str,
    job: Option<&str>,
    input: &serde_json::Value,
) -> Result<Admission> {
    if retired(db, id)? {
        let caller: Option<String> = db.query_row("SELECT caller FROM retired_call_identities WHERE id=?", [id], |r| r.get(0))?;
        return Ok(if matches!(actor, crate::participants::Actor::Operator) || caller.as_deref() == Some(actor.label().as_str()) {
            Admission::Retired
        } else { Admission::Forbidden });
    }
    if matches!(tool, "case.route.v1" | crate::case_records::ASSIGNMENT_CONTEXT)
        && !actor.action(db, job.unwrap_or(""), tool, input)?
    {
        return Ok(Admission::Forbidden);
    }
    let prior = receipt(db, id)?;
    let mut grant = None;
    if !matches!(actor, crate::participants::Actor::Operator) {
        if !actor.action(db, job.unwrap_or(""), tool, input)? {
            let job = job.unwrap_or("");
            if !actor.job(db, job)? {
                return Ok(Admission::Forbidden);
            }
            grant = crate::grants::eligible(db, actor, job, tool, input, id)?;
            if grant.is_none() {
                return Ok(Admission::Forbidden);
            }
        }
        if let Some(saved) = &prior {
            if saved.caller.as_deref() != Some(actor.label().as_str()) {
                return Ok(Admission::Forbidden);
            }
        }
    }
    if prior.is_none() && tool == "maintenance.deploy.v1"
        && crate::production_batch::disposable_reserved(db)?
    {
        return Ok(Admission::Draining);
    }
    if prior.is_none() && tool == crate::job_retirement::TOOL
        && !crate::job_retirement::permitted(db, actor, job, input)?
    {
        return Ok(Admission::Forbidden);
    }
    let outcome = admit_linked(db, id, tool, job, input, None)?;
    if let Admission::Accepted(mut receipt) = outcome {
        if prior.is_none() {
            if let Some(grant) = grant {
                db.execute(
                    "UPDATE grants SET used_by=? WHERE id=? AND single_use=1",
                    params![id, grant],
                )?;
            }
            db.execute(
                "UPDATE calls SET caller=? WHERE id=? AND caller IS NULL",
                params![actor.label(), id],
            )?;
            receipt.caller = Some(actor.label());
        }
        return Ok(Admission::Accepted(receipt));
    }
    Ok(outcome)
}

pub(crate) fn admit_linked(
    db: &Connection,
    id: &str,
    tool: &str,
    job: Option<&str>,
    input: &serde_json::Value,
    parent: Option<&str>,
) -> Result<Admission> {
    if crate::production_batch::reserved(tool)
        || (tool == "maintenance.promote.v1" && receipt(db, id)?.is_none())
    {
        return Ok(Admission::Forbidden);
    }
    admit_in(db, id, tool, job, input, parent)
}

pub(crate) fn admit_batch_operation(
    db: &Connection,
    id: &str,
    tool: &str,
    job: &str,
    input: &serde_json::Value,
) -> Result<Admission> {
    debug_assert!(crate::production_batch::reserved(tool));
    admit_in(db, id, tool, Some(job), input, None)
}

fn admit_in(
    db: &Connection,
    id: &str,
    tool: &str,
    job: Option<&str>,
    input: &serde_json::Value,
    parent: Option<&str>,
) -> Result<Admission> {
    if retired(db, id)? { return Ok(Admission::Retired); }
    if let Some(found) = receipt(db, id)? {
        let saved = found.job.as_ref().map(|j| j.id.as_str());
        let same_job = saved == job || (job.is_none() && saved == Some("legacy:queued"));
        let saved_input: String =
            db.query_row("SELECT input FROM calls WHERE id=?", [id], |r| r.get(0))?;
        return Ok(
            if found.tool == tool && same_job && saved_input == input.to_string() {
                Admission::Accepted(found)
            } else {
                Admission::Conflict
            },
        );
    }
    if let Some(job) = job {
        if db.query_row("SELECT EXISTS(SELECT 1 FROM retired_job_identities WHERE id=?)", [job], |row| row.get::<_, bool>(0))? {
            return Ok(Admission::Retired);
        }
    }
    if parent.is_none() && crate::rollout::paused(db)? {
        return Ok(Admission::Draining);
    }
    if tool == crate::rollout::TOOL && !crate::rollout::valid(input) {
        return Ok(Admission::BadInput);
    }
    let Some(job) = job else {
        return Ok(Admission::JobRequired);
    };
    if crate::jobs::lookup(db, job)?.is_none() {
        return Ok(Admission::UnknownJob);
    }
    if db.query_row(
        "SELECT EXISTS(SELECT 1 FROM cancelled_jobs WHERE job=?)",
        [job],
        |r| r.get::<_, bool>(0),
    )? {
        return Ok(Admission::Forbidden);
    }
    if job == "legacy:queued" {
        return Ok(Admission::Forbidden);
    }
    if !db.query_row(
        "SELECT EXISTS(SELECT 1 FROM tools WHERE id=?)",
        [tool],
        |r| r.get::<_, bool>(0),
    )? {
        return Ok(Admission::UnknownTool);
    }
    let protocol: Option<String> = db.query_row(
        "SELECT json_extract(definition,'$.protocol') FROM tools WHERE id=?",
        [tool],
        |r| r.get(0),
    )?;
    if (protocol.is_some() && !input.is_object()) || (protocol.is_none() && !input.is_null()) {
        return Ok(Admission::BadInput);
    }
    let inserted = db.execute(
        "INSERT INTO calls(id,tool,job,state,input) SELECT ?1,tool,job,'queued',?4 FROM job_tool_sources
         WHERE job=?2 AND tool=?3 AND NOT EXISTS(SELECT 1 FROM step_bindings WHERE invocation=?1)
         UNION ALL SELECT ?1,a.tool,?2,'queued',?4 FROM step_bindings s JOIN job_actions a ON a.job_type=s.job_type AND a.tool=?3 WHERE s.invocation=?1",
        params![id, job, tool,input.to_string()],
    )?;
    if inserted == 0 {
        return Ok(Admission::Forbidden);
    }
    if matches!(
        tool,
        crate::tool_sets::PRODUCER | crate::tool_sets::CONSUMER
    ) {
        if tool == crate::tool_sets::CONSUMER && parent.is_none() {
            return Ok(Admission::Forbidden);
        }
        if !crate::tool_sets::valid_input(tool, input) {
            return Ok(Admission::BadInput);
        }
        let Some((set, revision)) = crate::tool_sets::pin(db, job, tool, parent)? else {
            return Ok(Admission::Unselected);
        };
        db.execute(
            "UPDATE calls SET tool_set=?,tool_revision=? WHERE id=?",
            params![set, revision, id],
        )?;
    } else if protocol.as_deref() == Some(crate::revisions::EXECUTION) {
        let definition = crate::revisions::recipe(db, tool)?;
        let valid = if definition.output_schema.is_some() {
            crate::capabilities::validate_input(&definition, input).is_ok()
        } else {
            crate::revisions::valid_input(input)
        };
        if !valid {
            return Ok(Admission::BadInput);
        }
        let pinned_group:Option<String>=db.query_row("SELECT json_extract(r.bindings,'$['||s.step||'].composition') FROM step_bindings s JOIN chain_runs r ON r.id=s.run WHERE s.invocation=?",[id],|r|r.get(0)).optional()?.flatten();
        let selection = if let Some(group) = pinned_group {
            db.query_row("SELECT m.revision,m.composition FROM composition_members m JOIN tool_revisions r ON r.id=m.revision JOIN call_sources s ON s.path=r.repository WHERE s.id=? AND m.tool=? AND m.composition=?",
                params![id,tool,group],|r|Ok((r.get::<_,String>(0)?,r.get::<_,Option<String>>(1)?))).optional()?
        } else {
            db.query_row("SELECT b.revision,b.composition FROM serving_revisions b JOIN call_context j ON j.receiver=b.receiver JOIN call_sources s ON s.id=j.id AND s.path=b.repository WHERE j.id=? AND b.tool=?",
                params![id,tool],|r|Ok((r.get(0)?,r.get(1)?))).optional()?
        };
        let Some((revision, group)) = selection else {
            return Ok(Admission::Unselected);
        };
        db.execute(
            "UPDATE calls SET tool_revision=?,composition=? WHERE id=?",
            params![revision, group, id],
        )?;
    }
    if tool == "source.query.v1" {
        if let Some(rejection) = crate::source_sets::pin(db, id, job, input)? {
            return Ok(rejection);
        }
    }
    crate::workers::pin(db, id, job, tool)?;
    if let Some(rejection) = crate::connectors::pin(db, id, tool, job, input)? {
        return Ok(rejection);
    }
    if matches!(
        tool,
        "receiver.interval.v1" | "toolset.confirm.v1" | "toolset.confirm.v2"
    ) {
        let enrolled: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM receiver_credentials r JOIN jobs j USING(receiver) WHERE j.id=?)",[job],|r|r.get(0))?;
        if tool == "toolset.confirm.v2" && (!enrolled || !id.starts_with("set-confirm-")) {
            return Ok(Admission::Forbidden);
        }
        if tool == "receiver.interval.v1" {
            if !enrolled {
                return Ok(Admission::Unselected);
            }
            if input.as_object().map(|v| v.len()) != Some(1)
                || !input["seconds"]
                    .as_u64()
                    .is_some_and(|v| (1..=86400).contains(&v))
            {
                return Ok(Admission::BadInput);
            }
        } else if !crate::tool_sets::valid_confirmation(input) {
            return Ok(Admission::BadInput);
        }
        if enrolled {
            db.execute("UPDATE calls SET state='remote-queued' WHERE id=?", [id])?;
        }
    }
    if tool == "source.apply.v1" {
        crate::native_tool::pin(db, id)?;
    }
    if tool == "agent.provision.v1" {
        if let Err(rejection) = crate::provision::reserve(db, id, job, input)? {
            return Ok(rejection);
        }
    }
    Ok(Admission::Accepted(
        receipt(db, id)?.ok_or("missing invocation")?,
    ))
}

pub struct Work {
    pub participant: bool,
    pub id: String,
    pub tool: Tool,
    pub source: std::path::PathBuf,
    pub commit: Option<String>,
    pub input: serde_json::Value,
}

#[cfg(test)]
pub fn claim(db: &mut Connection, revisable: bool) -> Result<Option<Work>> {
    claim_inner(db, revisable, None, 1)
}

pub(crate) fn claim_with_storage(db: &mut Connection, revisable: bool, state: &std::path::Path,
                                settings: &crate::runtime_settings::StorageSettings, rehearsal_limit: usize) -> Result<Option<Work>> {
    claim_inner(db, revisable, Some((state, settings)), rehearsal_limit)
}

fn claim_inner(db: &mut Connection, revisable: bool,
               storage: Option<(&std::path::Path, &crate::runtime_settings::StorageSettings)>, rehearsal_limit: usize) -> Result<Option<Work>> {
    let tx = db.transaction()?;
    crate::lifetime::expire(&tx)?;
    // Settle invalid work so it cannot block other jobs on the queue.
    tx.execute(
        "UPDATE calls SET state='failed', detail='Missing job action or source binding'
        WHERE state='queued' AND NOT EXISTS (
        SELECT 1 FROM call_sources s WHERE s.id=calls.id)",
        [],
    )?;
    crate::tool_sets::recover_waiting(&tx)?;
    let claimed = loop {
        let entry: Option<(String, String, String, Option<String>,String)> = tx
            .query_row(
                "SELECT c.id,t.definition,s.path,COALESCE(r.commit_id,s.commit_id),c.input FROM calls c JOIN tools t ON t.id=c.tool
             LEFT JOIN tool_revisions r ON r.id=c.tool_revision JOIN call_sources s ON s.id=c.id
             WHERE c.state='queued' AND c.tool<>'release.activate.v1' AND (c.tool_revision IS NOT NULL)=?2
               AND (c.tool<>'case.rehearse.v1' OR (SELECT count(*) FROM calls running
                    WHERE running.tool='case.rehearse.v1' AND running.state='running')<?3)
               AND (c.detail IS NULL OR c.detail NOT LIKE 'storage admission held:%')
               AND NOT EXISTS (SELECT 1 FROM assignments WHERE invocation=c.id)
               AND (?1=0 OR EXISTS (
                 SELECT 1 FROM assignment_calls ac JOIN calls parent ON parent.id=ac.assignment
                 WHERE ac.invocation=c.id AND parent.state='running'))
             ORDER BY c.rowid LIMIT 1",
                params![crate::rollout::paused(&tx)?,revisable,rehearsal_limit],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?,r.get(4)?)),
            )
            .optional()?;
        if let Some((id, raw, path, commit, input)) = entry {
            let tool: Tool = serde_json::from_str(&raw)?;
            if let Some((state, settings)) = storage {
                if crate::storage::costly(&tool.id) || tool.output_binary.is_some() || tool.program == "cargo" {
                    if let Err(error) = crate::storage::admit(&tx, state, settings, settings.admission_bytes, None) {
                        let detail = error.to_string();
                        let detail = if detail.starts_with("storage admission held:") { detail } else { format!("storage admission held: {detail}") };
                        tx.execute("UPDATE calls SET detail=?1 WHERE id=?2", params![detail,id])?;
                        continue;
                    }
                }
            }
            tx.execute("UPDATE calls SET state='running' WHERE id=?", [&id])?;
            let participant: bool = tx.query_row(
                "SELECT j.owner IS NOT NULL FROM calls c JOIN jobs j ON j.id=c.job WHERE c.id=?",
                [&id],
                |r| r.get(0),
            )?;
            break Some(Work {
                participant,
                id,
                tool,
                source: path.into(),
                input: serde_json::from_str(&input)?,
                commit,
            });
        } else {
            break None;
        }
    };
    tx.commit()?;
    Ok(claimed)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::jobs::{open, OpenJob, Opening};
    use serde_json::Value::Null;

    const BUILD: &str = "coordination.build.v1";
    const CHECK: &str = "coordination.check.v1";
    fn maintenance() -> OpenJob {
        OpenJob {
            receiver: "ascin.coordination".into(),
            job_type: "ascin.maintenance.v1".into(),
            candidate: None,
        }
    }

    #[test]
    fn job_pins_drive_admission_dispatch_and_retries() -> Result<()> {
        let mut db = Connection::open_in_memory()?;
        initialize(&mut db, "original")?;
        db.execute(
            "UPDATE receiver_bindings SET source_set='ascin.build-sources.v1' WHERE job_type='ascin.maintenance.v1'",
            [],
        )?;
        let request = maintenance();
        let Opening::Open(first) = open(&mut db, "first", &request)? else {
            panic!("no binding")
        };
        assert_eq!(first.source_set, "ascin.build-sources.v1");
        assert!(matches!(
            admit(&db, "call", BUILD, None, &Null)?,
            Admission::JobRequired
        ));
        assert!(matches!(
            admit(&db, "call", BUILD, Some("absent"), &Null)?,
            Admission::UnknownJob
        ));
        assert!(matches!(
            admit(&db, "call", "unknown", Some("first"), &Null)?,
            Admission::UnknownTool
        ));
        // Merely registering another tool cannot grant access to it.
        db.execute("INSERT INTO tools VALUES ('another','{}')", [])?;
        assert!(matches!(
            admit(&db, "call", "another", Some("first"), &Null)?,
            Admission::Forbidden
        ));
        db.execute_batch(
            "INSERT INTO source_sets VALUES ('v2');
            UPDATE receiver_bindings SET source_set='v2';",
        )?;
        assert!(matches!(
            open(&mut db, "second", &request)?,
            Opening::Unbound
        ));
        db.execute(
            "INSERT INTO source_members VALUES ('v2','coordination-source','replacement','read')",
            [],
        )?;
        let Opening::Open(reopened) = open(&mut db, "first", &request)? else {
            panic!("lost job")
        };
        assert_eq!(reopened.source_set, first.source_set);
        let Opening::Open(second) = open(&mut db, "second", &request)? else {
            panic!("missing job")
        };
        assert_eq!(second.source_set, "v2");
        admit(&db, "call", BUILD, Some("first"), &Null)?;
        assert!(matches!(
            admit(&db, "call", BUILD, Some("second"), &Null)?,
            Admission::Conflict
        ));
        assert!(matches!(
            admit(&db, "call", CHECK, Some("first"), &Null)?,
            Admission::Conflict
        ));
        assert!(matches!(
            admit(&db, "call", BUILD, Some("first"), &Null)?,
            Admission::Accepted(_)
        ));
        admit(&db, "call2", CHECK, Some("second"), &Null)?;
        let work = claim(&mut db, false)?.unwrap();
        assert_eq!(work.source.to_str(), Some("original"));
        assert_eq!(work.tool.id, BUILD);
        assert_eq!(
            claim(&mut db, false)?.unwrap().source.to_str(),
            Some("replacement")
        );
        initialize(&mut db, "original")?;
        assert_eq!(receipt(&db, "call")?.unwrap().state, "interrupted");
        assert!(claim(&mut db, false)?.is_none());
        assert!(initialize(&mut db, "another source").is_err());
        Ok(())
    }

    #[test]
    fn schema43_regression_contract_upgrade_passes_immutable_seed_check_and_keeps_calls() -> Result<()> {
        let mut db = Connection::open_in_memory()?;
        prepare(&mut db, "schema44-upgrade", false)?;
        let stored: String = db.query_row("SELECT definition FROM tools WHERE id='case.route.v1'", [], |r| r.get(0))?;
        let mut prior: serde_json::Value = serde_json::from_str(&stored)?;
        prior["input_schema"]["properties"].as_object_mut().unwrap().remove("regression_replacement");
        // Serialize as the historical Tool to preserve the immutable seed's exact representation.
        let prior_tool: Tool = serde_json::from_value(prior)?;
        db.execute("UPDATE tools SET definition=? WHERE id='case.route.v1'", [serde_json::to_string(&prior_tool)?])?;
        db.execute("INSERT INTO calls(id,tool,state,input,result) VALUES('saved-route','case.route.v1','succeeded','{\"revision\":3}','{\"retained\":true}')", [])?;
        db.execute_batch("DROP TABLE mediator_log_events; DROP TABLE batch_case_occurrences; DROP TABLE batch_member_manifests; DROP TABLE case_record_revisions; DROP TABLE logical_cases; DELETE FROM job_actions WHERE tool IN ('case.record.read.v1','case.record.update.v1');")?;
        db.pragma_update(None, "user_version", 43)?;
        prepare(&mut db, "schema44-upgrade", false)?;
        assert_eq!(db.pragma_query_value(None, "user_version", |r| r.get::<_, usize>(0))?, MIGRATIONS.len());
        assert_eq!(db.query_row("SELECT definition FROM tools WHERE id='case.route.v1'", [], |r| r.get::<_,String>(0))?, stored);
        assert_eq!(db.query_row("SELECT result FROM calls WHERE id='saved-route'", [], |r| r.get::<_,String>(0))?, "{\"retained\":true}");
        prepare(&mut db, "schema44-upgrade", false)?;
        Ok(())
    }

    #[test]
    fn source_section_contract_migrates_exact_legacy_definition_and_keeps_calls() -> Result<()> {
        let mut db = Connection::open_in_memory()?;
        prepare(&mut db, "source-section-upgrade", false)?;
        let stored: String = db.query_row("SELECT definition FROM tools WHERE id='source.read.v1'", [], |r| r.get(0))?;
        let mut prior: serde_json::Value = serde_json::from_str(&stored)?;
        for key in ["blob", "side", "length", "offset"] {
            prior["input_schema"]["properties"].as_object_mut().unwrap().remove(key);
        }
        let prior: Tool = serde_json::from_value(prior)?;
        db.execute("UPDATE tools SET definition=? WHERE id='source.read.v1'", [serde_json::to_string(&prior)?])?;
        db.execute("INSERT INTO calls(id,tool,state,input,result) VALUES('saved-source','source.read.v1','succeeded','{\"path\":\"README.md\"}','{\"content\":\"retained\"}')", [])?;
        db.execute_batch(include_str!("source_sections.sql"))?;
        assert_eq!(db.query_row("SELECT definition FROM tools WHERE id='source.read.v1'", [], |r| r.get::<_,String>(0))?, stored);
        assert_eq!(db.query_row("SELECT result FROM calls WHERE id='saved-source'", [], |r| r.get::<_,String>(0))?, "{\"content\":\"retained\"}");
        // An unknown registration is deliberately not normalized into authority.
        db.execute("UPDATE tools SET definition=json_set(definition,'$.input_schema.required',json('[\"path\"]')) WHERE id='source.read.v1'", [])?;
        let altered: String = db.query_row("SELECT definition FROM tools WHERE id='source.read.v1'", [], |r| r.get(0))?;
        db.execute_batch(include_str!("source_sections.sql"))?;
        assert_eq!(db.query_row("SELECT definition FROM tools WHERE id='source.read.v1'", [], |r| r.get::<_,String>(0))?, altered);
        Ok(())
    }

    #[test]
    fn legacy_history_and_pending_work_survive_migration() -> Result<()> {
        let mut db = Connection::open_in_memory()?;
        db.execute_batch("CREATE TABLE calls(id TEXT PRIMARY KEY,tool TEXT NOT NULL,state TEXT NOT NULL,detail TEXT,artifact_sha256 TEXT);
            INSERT INTO calls VALUES ('old','coordination.build.v1','succeeded',NULL,'digest'),
                                     ('pending','coordination.check.v1','queued',NULL,NULL);")?;
        initialize(&mut db, "checkout")?;
        let Admission::Accepted(old) = admit(&db, "old", BUILD, None, &Null)? else {
            panic!("lost receipt")
        };
        assert!(old.job.is_none());
        assert_eq!(old.artifact_sha256.as_deref(), Some("digest"));
        assert!(matches!(
            admit(&db, "pending", CHECK, None, &Null)?,
            Admission::Accepted(_)
        ));
        assert!(matches!(
            admit(&db, "fresh", CHECK, Some("legacy:queued"), &Null)?,
            Admission::Forbidden
        ));
        assert_eq!(
            claim(&mut db, false)?.unwrap().source.to_str(),
            Some("checkout")
        );
        Ok(())
    }
    #[test]
    fn rollout_gate_preserves_queued_work_and_admission_retries() -> Result<()> {
        let mut db = Connection::open_in_memory()?;
        initialize(&mut db, "checkout")?;
        db.execute(
            "UPDATE receiver_bindings SET source_set='ascin.build-sources.v1' WHERE job_type='ascin.maintenance.v1'",
            [],
        )?;
        assert!(matches!(
            open(&mut db, "job", &maintenance())?,
            Opening::Open(_)
        ));
        assert!(matches!(
            admit(&db, "accepted", CHECK, Some("job"), &Null)?,
            Admission::Accepted(_)
        ));
        db.execute("INSERT INTO rollout_gate VALUES (1,'accepted','[]',0)", [])?;
        assert!(matches!(
            admit(&db, "new", CHECK, Some("job"), &Null)?,
            Admission::Draining
        ));
        assert!(matches!(
            admit(&db, "accepted", CHECK, Some("job"), &Null)?,
            Admission::Accepted(_)
        ));
        assert!(claim(&mut db, false)?.is_none());
        assert_eq!(receipt(&db, "accepted")?.unwrap().state, "queued");
        initialize(&mut db, "checkout")?;
        assert!(claim(&mut db, false)?.is_none());
        db.execute("DELETE FROM rollout_gate", [])?;
        assert_eq!(claim(&mut db, false)?.unwrap().id, "accepted");
        Ok(())
    }

    #[test]
    fn rehearsal_capacity_preserves_other_native_work() -> Result<()> {
        let mut db = Connection::open_in_memory()?;
        initialize(&mut db, "checkout")?;
        db.execute("UPDATE receiver_bindings SET source_set='ascin.build-sources.v1' WHERE job_type='ascin.maintenance.v1'", [])?;
        assert!(matches!(open(&mut db, "job", &maintenance())?, Opening::Open(_)));
        db.execute("INSERT INTO job_actions VALUES('ascin.maintenance.v1','case.rehearse.v1','coordination-source','read')", [])?;
        let request = serde_json::json!({"program":{},"build":"fixture"});
        admit(&db, "first-rehearsal", "case.rehearse.v1", Some("job"), &request)?;
        admit(&db, "second-rehearsal", "case.rehearse.v1", Some("job"), &request)?;
        admit(&db, "ordinary-check", CHECK, Some("job"), &Null)?;
        assert_eq!(claim_inner(&mut db, false, None, 1)?.unwrap().id, "first-rehearsal");
        assert_eq!(claim_inner(&mut db, false, None, 1)?.unwrap().id, "ordinary-check");
        assert!(claim_inner(&mut db, false, None, 1)?.is_none());
        db.execute("UPDATE calls SET state='succeeded' WHERE id='first-rehearsal'", [])?;
        assert_eq!(claim_inner(&mut db, false, None, 1)?.unwrap().id, "second-rehearsal");
        Ok(())
    }

    #[test]
    fn storage_admission_holds_before_start_and_keeps_retry_and_cancel_contracts() -> Result<()> {
        let root = std::env::temp_dir().join(format!("ascin-admission-{}-{}",std::process::id(),
            std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)?.as_nanos()));
        std::fs::create_dir(&root)?;
        let mut db = Connection::open_in_memory()?;
        initialize(&mut db, "checkout")?;
        db.execute("UPDATE receiver_bindings SET source_set='ascin.build-sources.v1' WHERE job_type='ascin.maintenance.v1'", [])?;
        assert!(matches!(open(&mut db,"job",&maintenance())?,Opening::Open(_)));
        admit(&db,"blocked",CHECK,Some("job"),&Null)?;
        let mut settings = crate::runtime_settings::StorageSettings::default();
        settings.admission_bytes = 1;
        settings.free_space_reserve_bytes = u64::MAX-1;
        assert!(claim_with_storage(&mut db,false,&root,&settings,1)?.is_none());
        let receipt=receipt(&db,"blocked")?.ok_or("missing held receipt")?;
        assert_eq!(receipt.state,"queued");
        assert!(receipt.detail.unwrap().starts_with("storage admission held:"));
        assert_eq!(db.query_row("SELECT started_ms FROM call_lifetimes WHERE invocation='blocked'",[],|r|r.get::<_,Option<i64>>(0))?,None);
        assert!(matches!(admit(&db,"blocked",CHECK,Some("job"),&Null)?,Admission::Accepted(_)));
        crate::storage::resume_held(&db,&root,&settings)?;
        assert!(claim_with_storage(&mut db,false,&root,&settings,1)?.is_none());
        settings.free_space_reserve_bytes = 0;
        crate::storage::resume_held(&db,&root,&settings)?;
        assert_eq!(claim_with_storage(&mut db,false,&root,&settings,1)?.unwrap().id,"blocked");
        admit(&db,"cancellable",CHECK,Some("job"),&Null)?;
        settings.free_space_reserve_bytes = u64::MAX-2;
        assert!(claim_with_storage(&mut db,false,&root,&settings,1)?.is_none());
        crate::lifetime::cancel(&db,"cancellable",false)?;
        assert_eq!(super::receipt(&db,"cancellable")?.unwrap().state,"cancelled");
        std::fs::remove_dir_all(root)?;
        Ok(())
    }
}
