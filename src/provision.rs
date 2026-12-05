use crate::provision_recovery::{self as recovery, Stop};
use crate::runtime_settings::RuntimeSettings;
use crate::store::{self, Admission, Result, Tool};
use crate::Hub;
use rusqlite::{params, Connection, OptionalExtension};
use serde::Deserialize;
use serde_json::{json, Value};
use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::{mpsc, Arc, Mutex};
use std::time::Duration;

type Database = Arc<Mutex<Connection>>;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    role: String,
    instructions: String,
}

pub fn reserve(
    db: &Connection,
    id: &str,
    job: &str,
    input: &Value,
) -> Result<std::result::Result<(), Admission>> {
    let Ok(request) = serde_json::from_value::<Request>(input.clone()) else {
        return Ok(Err(Admission::BadInput));
    };
    if request.instructions.trim().is_empty() || request.instructions.chars().count() > 16000 {
        return Ok(Err(Admission::BadInput));
    }
    let count = db.execute(
        "INSERT INTO assignments(invocation,settings,completion_tool)
        SELECT ?1,s.settings,g.tool FROM role_settings s JOIN agent_roles r USING(id)
        JOIN role_completion g ON g.role=r.id
        JOIN jobs j ON j.job_type=r.job_type AND j.source_set=r.source_set
        WHERE s.id=?2 AND j.id=?3 AND NOT EXISTS(SELECT 1 FROM scoped_roles sr WHERE sr.role=r.id AND json_extract(sr.definition,'$.receiver')<>j.receiver)",
        params![id, request.role, job],
    )?;
    if count == 1 {
        let owner: Option<String> =
            db.query_row("SELECT owner FROM jobs WHERE id=?", [job], |r| r.get(0))?;
        if let Some(p) = owner {
            let mut grants = crate::resolve::granted_tools(db, &p, job)?;
            if let Some(raw)=db.query_row("SELECT definition FROM tools WHERE id='source.query.v1' AND EXISTS(SELECT 1 FROM job_shared_sources WHERE job=?)",[job],|r|r.get::<_,String>(0)).optional()?{
                grants.push(serde_json::from_str(&raw)?);
            }
            if !grants.is_empty() {
                let raw: String = db.query_row(
                    "SELECT settings FROM assignments WHERE invocation=?",
                    [id],
                    |r| r.get(0),
                )?;
                let mut settings: Value = serde_json::from_str(&raw)?;
                let tools = settings["tools"]
                    .as_array_mut()
                    .ok_or("invalid role action list")?;
                for tool in grants {
                    if !tools.iter().any(|t| t["id"] == tool["id"]) {
                        tools.push(tool)
                    }
                }
                db.execute(
                    "UPDATE assignments SET settings=? WHERE invocation=?",
                    params![settings.to_string(), id],
                )?;
            }
        }
    }
    Ok(if count == 1 {
        Ok(())
    } else {
        Err(Admission::Forbidden)
    })
}

pub(crate) fn attach_routing_action(db: &Connection, id: &str) -> Result<()> {
    db.execute(
        "UPDATE assignments SET settings=json_insert(settings,'$.tools[#]',
         json((SELECT definition FROM tools WHERE id='case.route.v1')))
         WHERE invocation=? AND NOT EXISTS(
         SELECT 1 FROM json_each(settings,'$.tools') WHERE json_extract(value,'$.id')='case.route.v1')",
        [id],
    )?;
    Ok(())
}

pub fn lookup(db: &Connection, id: &str, settings: &RuntimeSettings) -> Result<Option<Value>> {
    let raw: Option<(String, Option<String>, Option<String>)> = db
        .query_row(
            "SELECT json_object('id',c.id,'job',c.job,'state',c.state,
        'instructions',json_extract(c.input,'$.instructions'),'settings',json(json_remove(a.settings,'$.worker')),
        'worker_session',json(json_extract(a.settings,'$.worker')),
        'session',a.session,'reported_model',a.reported_model,'reported_effort',a.reported_effort,
        'result',json(c.result),'detail',c.detail,'calls',json((SELECT json_group_array(invocation)
        FROM (SELECT invocation FROM assignment_calls WHERE assignment=c.id ORDER BY rowid)))),
        json_extract(o.request,'$.review_approval'),json_extract(o.request,'$.individual_context')
        FROM assignments a JOIN calls c ON c.id=a.invocation
        LEFT JOIN occurrences o ON o.id=a.invocation WHERE c.id=?",
            [id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()?;
    let Some((raw, review_approval, individual_context)) = raw else {
        return Ok(None);
    };
    let mut assignment: Value = serde_json::from_str(&raw)?;
    if let Some(approval) = review_approval {
        assignment["review_approval"] = serde_json::from_str(&approval)?;
    }
    // Authorized assignment readback has always supplied control instructions
    // to the delivery receiver. Keep the new control envelope on that same
    // receipt-authorized path, separate from the provider's initial prompt.
    if let Some(context) = individual_context {
        assignment["individual_context"] = serde_json::from_str(&context)?;
    }
    assignment["allowance"] = crate::allowances::Budget::read(db, id, settings)?.remaining();
    Ok(Some(assignment))
}

pub fn adapter() -> Result<()> {
    let python = if cfg!(windows) { "python" } else { "python3" };
    let status = Command::new(python)
        .args(["-I", "-c", include_str!("codex_adapter.py")])
        .status()?;
    if !status.success() {
        return Err("Codex adapter exited unsuccessfully".into());
    }
    Ok(())
}

struct Assignment {
    id: String,
    attempt: u64,
    job: String,
    settings: Value,
    instructions: String,
    completion_tool: String,
    tool: Tool,
}

fn role_thread_scope(
    db: &Connection,
    id: &str,
    settings: &Value,
    root: Option<&str>,
) -> Result<Option<String>> {
    let origin = db.query_row(
        "SELECT o.dispatcher,o.worker,j.owner
         FROM occurrences o JOIN calls c ON c.id=o.issue JOIN jobs j ON j.id=c.job
         WHERE o.id=? AND j.owner IS NOT NULL AND c.caller='participant:'||j.owner",
        [id], |r| Ok((r.get::<_, String>(0)?,r.get::<_, String>(1)?,r.get::<_, String>(2)?)),
    ).optional()?;
    let Some((dispatcher, worker, owner)) = origin else {
        return Ok(None);
    };
    let job_id: String = db.query_row("SELECT job FROM calls WHERE id=?", [id], |r| r.get(0))?;
    let job = crate::jobs::lookup(db, &job_id)?.ok_or("missing role job")?;
    let mut statement = db.prepare(
        "SELECT source_set,role,commit_id FROM shared_git_pins WHERE job=? ORDER BY source_set,role",
    )?;
    let shared = statement.query_map([&job_id], |r| {
        Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?, r.get::<_, String>(2)?))
    })?.collect::<rusqlite::Result<Vec<_>>>()?;
    let mut role = settings.clone();
    role.as_object_mut().ok_or("invalid role settings")?
        .retain(|key, _| key != "worker" && key != "sidebar_cleanup" && !key.starts_with("role_thread_"));
    let scope = json!({"dispatcher":dispatcher,"worker":worker,"owner":owner,
        "receiver":job.receiver,"job_type":job.job_type,"source_set":job.source_set,
        "source_commits":job.source_commits,"shared_sources":job.shared_source_sets,
        "shared_commits":shared,"role":role,"project_root":root});
    use sha2::Digest;
    Ok(Some(format!("{:x}", sha2::Sha256::digest(serde_json::to_vec(&scope)?))))
}

#[derive(Debug, PartialEq, Eq)]
enum RoleThread {
    Reserved,
    Waiting,
    Missing,
}

fn reuse_role_thread(
    db: &Connection,
    id: &str,
    project: &str,
    scope: &str,
) -> rusqlite::Result<RoleThread> {
    let candidate: Option<(String, i64, bool, bool)> = db.query_row(
        "SELECT a.session, json_extract(a.settings,'$.role_thread_number'),
                o.issue=current.issue AS same_case,
                (coalesce(json_extract(a.settings,'$.role_thread_busy_until'),0)>unixepoch()
                 OR coalesce(reset.state IN ('remote-queued','remote-running'),0)
                 OR EXISTS (SELECT 1 FROM occurrences pending JOIN calls p ON p.id=pending.id
                   WHERE pending.issue=o.issue AND pending.id<>?1 AND (
                       p.state IN ('queued','running','waiting','handoff','interrupted')
                       OR (p.state='allowance-paused' AND closed.job IS NULL)
                       OR EXISTS (SELECT 1 FROM assignment_calls ac JOIN calls child ON child.id=ac.invocation
                           WHERE ac.assignment=pending.id
                             AND child.state IN ('queued','running','remote-queued','remote-running','waiting','handoff','interrupted'))))) AS busy
         FROM assignments a JOIN occurrences o ON o.id=a.invocation
         JOIN occurrences current ON current.id=?1
         JOIN calls c ON c.id=a.invocation
         JOIN calls origin ON origin.id=o.issue
         LEFT JOIN production_eligibility accepted ON accepted.issue=o.issue
         LEFT JOIN cancelled_jobs closed ON closed.job=origin.job
         LEFT JOIN calls report ON report.id=o.report
         LEFT JOIN calls reset ON reset.id=json_extract(a.settings,'$.role_thread_initial_reset')
         WHERE a.session IS NOT NULL AND json_extract(a.settings,'$.role_thread_project')=?2
           AND json_extract(a.settings,'$.role_thread_scope')=?3
           AND json_type(a.settings,'$.role_thread_number')='integer'
           AND json_extract(a.settings,'$.role_thread_naming')='underscore'
           AND a.invocation<>?1
           AND NOT (json_extract(a.settings,'$.sidebar_cleanup.session') IS a.session
               AND coalesce(json_extract(a.settings,'$.sidebar_cleanup.state'),'')<>'held')
           AND coalesce(json_extract(a.settings,'$.worker.outcome.kind'),'') NOT IN ('policy','unknown')
           AND coalesce(c.detail,'') NOT LIKE '%flagged for possible cybersecurity risk%'
           AND NOT EXISTS(SELECT 1 FROM assignments retired WHERE json_extract(retired.settings,'$.worker.retired_session')=a.session)
           AND ((o.issue=current.issue AND c.state IN ('succeeded','failed'))
                OR (accepted.issue IS NOT NULL AND c.state='succeeded' AND report.state='succeeded'
                 AND json_extract(report.result,'$.outcome')='passed')
                OR (closed.job IS NOT NULL AND c.state IN ('succeeded','failed','cancelled','allowance-paused')))
           AND NOT EXISTS (SELECT 1 FROM assignments other JOIN calls n ON n.id=other.invocation
               WHERE other.invocation NOT IN (a.invocation,?1) AND (
                 (other.rowid>a.rowid AND other.session=a.session)
                 OR (other.session=a.session AND n.state IN ('queued','running','waiting','handoff','interrupted'))
                 OR (json_extract(other.settings,'$.role_thread_reuse')=a.session AND (
                     n.state IN ('queued','running','waiting','handoff','interrupted')
                     OR (other.rowid>a.rowid AND n.state='allowance-paused')))))
         ORDER BY same_case DESC,busy,json_extract(a.settings,'$.role_thread_number'),a.rowid DESC LIMIT 1",
        params![id,project,scope], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?)),
    ).optional()?;
    let Some((session, number, same_case, busy)) = candidate else {
        return Ok(RoleThread::Missing);
    };
    if busy {
        return Ok(RoleThread::Waiting);
    }
    db.execute("UPDATE assignments SET settings=json_set(settings,'$.role_thread_project',?2,
                '$.role_thread_scope',?3,'$.role_thread_number',?4,'$.role_thread_reuse',?5,
                '$.role_thread_same_case',json(?6),'$.role_thread_naming','underscore') WHERE invocation=?1",
                params![id,project,scope,number,session,same_case.to_string()])?;
    Ok(RoleThread::Reserved)
}

const WRITER_RETRY_SECONDS: i64 = 15;

fn defer_for_writer(db: &Connection, id: &str, seconds: i64) -> rusqlite::Result<()> {
    db.execute(
        "UPDATE assignments SET settings=json_set(settings,'$.role_thread_retry_at',unixepoch()+?2)
        WHERE invocation=?1",
        params![id, seconds],
    )?;
    db.execute("UPDATE calls SET state='queued',detail='Waiting for the provider to release a compatible thread writer'
        WHERE id=?1", [id])?;
    Ok(())
}

fn retry_archived_lane(db: &Connection, id: &str, detail: &str) -> rusqlite::Result<bool> {
    let scheduled = db.execute(
        "UPDATE assignments SET settings=json_set(settings,'$.role_thread_archive_failure',?2,
            '$.role_thread_retry_at',unixepoch()+?3)
         WHERE invocation=?1 AND json_type(settings,'$.role_thread_archive_failure') IS NULL
           AND EXISTS(SELECT 1 FROM occurrences WHERE id=?1)",
        params![id, detail, WRITER_RETRY_SECONDS],
    )? == 1;
    if scheduled {
        db.execute(
            "UPDATE calls SET state='queued',detail='Waiting once for the assigned desktop lane to be restored'
             WHERE id=?1",
            [id],
        )?;
    }
    Ok(scheduled)
}

fn writer_busy(db: &Connection, id: &str, session: &str) -> rusqlite::Result<()> {
    db.execute("UPDATE assignments SET settings=json_set(settings,'$.role_thread_busy_until',unixepoch()+?2)
        WHERE invocation=(SELECT invocation FROM assignments WHERE session=?1 ORDER BY rowid DESC LIMIT 1)",
        params![session, WRITER_RETRY_SECONDS])?;
    // Only a pre-turn reservation without an attached session can try another lane.
    let unreserved = db.execute(
        "UPDATE assignments SET settings=json_remove(settings,'$.role_thread_number',
        '$.role_thread_reuse','$.role_thread_same_case') WHERE invocation=?1 AND session IS NULL",
        [id],
    )?;
    defer_for_writer(
        db,
        id,
        if unreserved == 1 {
            0
        } else {
            WRITER_RETRY_SECONDS
        },
    )
}

// Reserve the displayed number in the claim transaction. The new format has its
// own sequence. A retry keeps its original reservation.
fn number_new_role_thread(
    db: &Connection,
    assignment: &str,
    project: &str,
) -> rusqlite::Result<Option<String>> {
    db.query_row(
        "UPDATE assignments AS current SET settings=json_set(settings,
             '$.role_thread_project',?2,'$.role_thread_naming','underscore','$.role_thread_number',(
                 SELECT coalesce(max(json_extract(prior.settings,'$.role_thread_number')),0)+1
                 FROM assignments prior WHERE json_extract(prior.settings,'$.role_thread_project')=?2
                 AND json_extract(prior.settings,'$.role_thread_naming')='underscore'
                 AND json_extract(prior.settings,'$.name')=json_extract(current.settings,'$.name')))
         WHERE invocation=?1 AND session IS NULL AND json_type(settings,'$.role_thread_number') IS NULL
         AND EXISTS(SELECT 1 FROM occurrences WHERE id=?1)
         RETURNING settings",
        params![assignment, project],
        |row| row.get(0),
    )
    .optional()
}

fn claim(db: &mut Connection, state: &Path, storage: &crate::runtime_settings::StorageSettings) -> Result<Option<Assignment>> {
    // Claim reads the rollout gate and then writes lifetimes and assignments.
    // Reserve the writer before taking a snapshot: an independent writer
    // (including the isolated release fixture) can otherwise make the
    // deferred read-to-write upgrade fail with SQLITE_BUSY, even with a timeout.
    let tx = db.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
    if crate::rollout::paused(&tx)? {
        return Ok(None);
    }
    crate::lifetime::expire(&tx)?;
    tx.execute(
        "UPDATE calls SET state='cancelled',detail='Case cancelled before dispatch'
        WHERE state='queued' AND id IN (SELECT o.id FROM occurrences o
            JOIN calls origin ON origin.id=o.issue JOIN cancelled_jobs j ON j.job=origin.job)",
        [],
    )?;
    // Account for elapsed time before starting another attempt on the same logical issue.
    loop {
        let row = tx
        .query_row(
            "SELECT c.id,c.job,a.settings,json_extract(c.input,'$.instructions'),t.definition,a.completion_tool,
                    coalesce(reset.state IN ('remote-queued','remote-running'),0),a.session,
                    EXISTS(SELECT 1 FROM occurrences WHERE id=c.id)
         FROM calls c JOIN assignments a ON c.id=a.invocation JOIN tools t ON t.id=c.tool
         LEFT JOIN occurrences o ON o.id=c.id
         LEFT JOIN calls reset ON reset.id=json_extract(a.settings,'$.role_thread_initial_reset')
         WHERE c.state='queued' AND coalesce(json_extract(a.settings,'$.role_thread_retry_at'),0)<=unixepoch()
           AND (c.detail IS NULL OR c.detail NOT LIKE 'storage admission held:%')
           AND NOT EXISTS (
               SELECT 1 FROM calls running JOIN assignments active ON active.invocation=running.id
               LEFT JOIN occurrences scope ON scope.id=running.id
               WHERE running.state='running' AND coalesce(scope.issue,running.job)=coalesce(o.issue,c.job))
         ORDER BY c.rowid LIMIT 1",
            [],
            |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, String>(3)?,
                    r.get::<_, String>(4)?,
                    r.get(5)?,
                    r.get::<_, bool>(6)?,
                    r.get::<_, Option<String>>(7)?,
                    r.get::<_, bool>(8)?,
                ))
            },
        )
        .optional()?;
        let Some((id, job, settings, instructions, definition, completion_tool, reset_pending,
                  session, occurrence)) =
            row
        else {
            tx.commit()?;
            return Ok(None);
        };
        if let Err(error) = crate::storage::admit(&tx, state, storage, storage.admission_bytes, None) {
            let detail = error.to_string();
            let detail = if detail.starts_with("storage admission held:") { detail } else { format!("storage admission held: {detail}") };
            tx.execute("UPDATE calls SET detail=?1 WHERE id=?2", params![detail,id])?;
            continue;
        }
        if reset_pending {
            defer_for_writer(&tx, &id, WRITER_RETRY_SECONDS)?;
            continue;
        }
        let project = std::env::var("ASCIN_CODEX_PROJECT_ID").unwrap_or_default();
        let project = project.trim();
        let mut settings: Value = serde_json::from_str(&settings)?;
        // Only new Flow occurrences can enter the pilot. Previously pinned session modes survive rollout.
        if settings["worker"]["mode"].is_null() {
            let headless = occurrence && session.is_none() && settings["role_thread_number"].is_null()
                && std::env::var("ASCIN_CODEX_HEADLESS_WORKERS").as_deref() == Ok("1");
            settings["worker"]["mode"] = json!(if headless { "headless" } else { "desktop" });
        }
        let headless = settings["worker"]["mode"] == "headless";
        if headless && session.is_none() && settings["worker"]["replaced"] != true
            && settings["worker"]["fresh_thread"] != true
            && settings["worker"]["reuse"].is_null() && settings["worker"]["reconcile"] != true
        {
            if let Some(scope) = role_thread_scope(&tx,&id,&settings,None)? {
                settings["worker"]["reuse"] = json!(recovery::headless_session(&tx,&id,&scope)?);
                settings["worker"]["scope"] = json!(scope);
            }
        }
        // Persist the selection before launching the provider. A retry keeps the same reservation.
        if !headless && settings.get("role_thread_number").is_none() {
            let root = std::env::var("ASCIN_CODEX_PROJECT_ROOT")
                .ok()
                .filter(|p| !project.is_empty() && !p.is_empty());
            let reuse = std::env::var("ASCIN_CODEX_REUSE_PROJECT_THREADS").as_deref() == Ok("1");
            let scope = if reuse && !project.is_empty() {
                role_thread_scope(&tx, &id, &settings, root.as_deref())?
            } else {
                None
            };
            let selection = if settings["worker"]["fresh_thread"] == true {
                RoleThread::Missing
            } else if let Some(scope) = &scope {
                reuse_role_thread(&tx, &id, project, scope)?
            } else {
                RoleThread::Missing
            };
            if selection == RoleThread::Waiting {
                if recovery::fresh_thread_after_contention(&tx, &id)? {
                    continue;
                }
                defer_for_writer(&tx, &id, WRITER_RETRY_SECONDS)?;
                continue;
            }
            if selection == RoleThread::Reserved
                || number_new_role_thread(&tx, &id, project)?.is_some()
            {
                tx.execute(
                    "UPDATE assignments SET settings=json_set(settings,'$.role_thread_scope',?2,
                '$.role_thread_root',?3) WHERE invocation=?1",
                    params![id, scope, root],
                )?;
                let saved: String = tx.query_row(
                    "SELECT settings FROM assignments WHERE invocation=?",
                    [&id],
                    |r| r.get(0),
                )?;
                let worker = settings["worker"].clone();
                settings = serde_json::from_str(&saved)?;
                settings["worker"] = worker;
            }
        }
        let attempt = recovery::begin(&tx, &id, &mut settings)?;
        tx.execute(
            "UPDATE calls SET state='running',detail=NULL WHERE id=?",
            [&id],
        )?;
        // A new individual handoff already points to its sealed selective catalog.
        // Never append the legacy scope/blob bootstrap (including on replacement).
        let minimal = occurrence && tx.query_row(
            "SELECT json_type(request,'$.individual_context') IS 'object' FROM occurrences WHERE id=?",
            [&id], |row| row.get::<_, bool>(0),
        )?;
        let instructions = if occurrence && !minimal {
            let bound = crate::jobs::lookup(&tx, &job)?.ok_or("missing occurrence job")?;
            format!("{}{}", instructions, crate::jobs::read_first_note(
                &tx, &crate::participants::Actor::Assignment(id.clone()), &bound,
                16000usize.saturating_sub(instructions.len()))?)
        } else { instructions };
        let instructions = if occurrence && !minimal {
            let saved=crate::case_manifest::bind_handoff(&tx,&id,&instructions)?;
            let pointer=format!("\nRead durable case scope first with case.record.read.v1 {{\"section\":\"{}\",\"revision\":1}}; it pins the manifest revision and complete ordered scope.",saved["section"].as_str().ok_or("handoff section missing")?);
            if instructions.len()+pointer.len()>16000 {pointer} else {format!("{instructions}{pointer}")}
        } else {instructions};
        tx.commit()?;
        return Ok(Some(Assignment {
            id,
            attempt,
            job,
            settings,
            instructions,
            completion_tool,
            tool: serde_json::from_str(&definition)?,
        }));
    }
}

fn invoke(
    db: &Database,
    wake: &mpsc::SyncSender<()>,
    revision_wake: &mpsc::SyncSender<()>,
    a: &Assignment,
    tool: &str,
    input: &Value,
    call_id: Option<&str>,
) -> Result<Value> {
    if !a.settings["tools"]
        .as_array()
        .ok_or("missing tools")?
        .iter()
        .any(|t| t["id"] == tool)
    {
        return Err("tool outside assignment".into());
    }
    let id: String;
    let mut waiting = None;
    {
        let mut connection = db.lock().expect("database lock");
        let tx = connection.transaction()?;
        if !recovery::active(&tx, &a.id, a.attempt)? {
            return Err("the worker no longer owns this assignment".into());
        }
        if !matches!(tool, "receipt.inspect.v1" | "artifact.read.v1" | "case.report.v1")
            && crate::occurrences::report_only_halt(&tx, &a.id)?
        {
            return Err("tool outside report-only halt disposition".into());
        }
        use sha2::{Digest, Sha256};
        id = if let Some(call) = call_id.filter(|call| !call.is_empty() && call.len() <= 256) {
            let pin = if tool == "artifact.put.v1" {
                json!([a.id,tool,input])
            } else {
                json!([a.id,a.attempt,call])
            };
            let hash = format!("{:x}", Sha256::digest(serde_json::to_vec(&pin)?));
            format!("agent-{}", &hash[..40])
        } else {
            tx.query_row("SELECT 'agent-' || lower(hex(randomblob(16)))", [], |r| r.get(0))?
        };
        if let Some((owner,saved_tool,saved_input)) = tx.query_row(
            "SELECT a.assignment,c.tool,c.input FROM calls c JOIN assignment_calls a ON a.invocation=c.id WHERE c.id=?",
            [&id], |row| Ok((row.get::<_,String>(0)?,row.get::<_,String>(1)?,row.get::<_,Option<String>>(2)?)),
        ).optional()? {
            let saved_input = saved_input.map(|raw| serde_json::from_str::<Value>(&raw)).transpose()?;
            if owner != a.id || saved_tool != tool || saved_input.unwrap_or(Value::Null) != *input {
                return Err("provider tool call identity changed".into());
            }
            if tx.query_row("SELECT EXISTS(SELECT 1 FROM invocation_waits WHERE id=?)",
                            [&id], |row| row.get::<_,bool>(0))? {
                return Ok(json!({"waiting":id,"poll_ms":100}));
            }
            tx.commit()?;
        } else {
            let target = tx
                .query_row(
                    "SELECT job FROM assignment_context WHERE assignment=?",
                    [&a.id],
                    |r| r.get::<_, String>(0),
                )
                .optional()?
                .unwrap_or_else(|| a.job.clone());
            match store::admit_as(
                &tx,
                &crate::participants::Actor::Assignment(a.id.clone()),
                &id,
                tool,
                Some(&target),
                input,
            )? {
                Admission::Accepted(_) => (),
                _ => return Err("coordination declined this tool invocation".into()),
            }
            tx.execute(
                "INSERT INTO assignment_calls(invocation,assignment) VALUES (?,?)",
                params![id, a.id],
            )?;
            let configured:Option<(String,String)>=tx.query_row("SELECT o.spec,c.caller FROM assignment_wait_options o JOIN calls c ON c.id=o.assignment WHERE o.assignment=?1 AND json_extract(o.spec,'$.tool')=?2",params![a.id,tool],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
            if let Some((raw, principal)) = configured {
                let config: crate::waits::ChildWait = serde_json::from_str(&raw)?;
                let owner = crate::events::saved_actor(&principal)?;
                crate::waits::attach(&tx, &owner, &target, &id, &id, &config.policy)
                    .map_err(|e| e.1)?;
                if config.restore_session {
                    let call_id = call_id
                        .filter(|s| !s.is_empty() && s.len() <= 256)
                        .ok_or("missing provider call ID")?;
                    tx.execute(
                        "INSERT INTO provider_waits VALUES(?,?,?)",
                        params![id, a.id, call_id],
                    )?;
                }
                if config.yield_slot {
                    crate::waits::advance(&tx, &owner, &target, &id, "yield", None).map_err(|e| e.1)?;
                }
                waiting = Some(
                    json!({"waiting":id,"yielded":config.yield_slot,"poll_ms":(config.policy.lease_ms/4).clamp(20,200)}),
                );
            }
                tx.commit()?;
        }
    }
    let _ = wake.try_send(());
    let _ = revision_wake.try_send(());
    if let Some(wait) = waiting {
        return Ok(wait);
    }
    loop {
        let receipt = store::receipt(&db.lock().expect("database lock"), &id)?
            .ok_or("missing child receipt")?;
        if !matches!(
            receipt.state.as_str(),
            "running" | "queued" | "waiting" | "handoff" | "remote-queued" | "remote-running"
        ) {
            return Ok(serde_json::to_value(receipt)?);
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}

fn send(pipe: &mut impl Write, value: &Value) -> Result<()> {
    serde_json::to_writer(&mut *pipe, value)?;
    pipe.write_all(b"\n")?;
    pipe.flush()?;
    Ok(())
}

fn execute(
    db: &Database,
    wake: &mpsc::SyncSender<()>,
    revision_wake: &mpsc::SyncSender<()>,
    a: &Assignment,
    state: &Path,
    settings: &RuntimeSettings,
) -> Result<Value> {
    let budget = crate::allowances::Budget::read(&db.lock().unwrap(), &a.id, settings)?;
    let limits = budget.remaining();
    for (key, reason) in [
        ("seconds", "job time allowance exhausted"),
        ("job_tokens_left", "job token allowance exhausted"),
        ("office_tokens_left", "office token allowance exhausted"),
    ] {
        if limits[key] == 0 {
            return Ok(json!({"allowance_paused":reason,"snapshot":budget.snapshot(reason, None, false)}));
        }
    }
    let cwd = state.join("sessions").join(&a.id);
    fs::create_dir_all(&cwd)?;
    let program = if a.tool.program == "@ascin" {
        // An atomic upgrade can unlink the serving image. On Linux current_exe()
        // then names a nonexistent "(deleted)" pathname; this handle retains the
        // actual serving image for the worker instead of selecting a replacement.
        #[cfg(target_os = "linux")]
        { std::path::PathBuf::from("/proc/self/exe") }
        #[cfg(not(target_os = "linux"))]
        { std::env::current_exe()? }
    } else {
        a.tool.program.clone().into()
    };
    let mut child = Command::new(program)
        .args(&a.tool.args)
        .current_dir(&cwd)
        .env_remove("ASCIN_TOKEN")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(fs::File::create(
            state.join("logs").join(format!("call-{}.log", a.id)),
        )?)
        .spawn()?;
    let outcome = (|| -> Result<Value> {
        let mut output = child.stdin.take().ok_or("adapter stdin")?;
        let reader = BufReader::new(child.stdout.take().ok_or("adapter stdout")?);
        let restore:bool=db.lock().expect("database lock").query_row("SELECT EXISTS(SELECT 1 FROM assignment_wait_options WHERE assignment=? AND json_extract(spec,'$.restore_session')=1)",[&a.id],|r|r.get(0))?;
        let recovery:Option<Value>=db.lock().expect("database lock").query_row("SELECT session,call_id,invocation FROM recoverable_sessions WHERE assignment=?",[&a.id],|r|Ok(json!({"session":r.get::<_,String>(0)?,"call_id":r.get::<_,String>(1)?,"wait":r.get::<_,String>(2)?}))).optional()?;
        let previous: Option<String> = db.lock().expect("database lock").query_row(
            "SELECT session FROM assignments WHERE invocation=?",
            [&a.id],
            |r| r.get(0),
        )?;
        let worker = &a.settings["worker"];
        let headless = worker["mode"] == "headless";
        let reconciling = worker["reconcile"] == true;
        let continuation = previous
            .as_ref()
            .filter(|_| recovery.is_none() && !reconciling)
            .filter(|_| {
                db.lock()
                    .unwrap()
                    .query_row(
                        "SELECT EXISTS(SELECT 1 FROM allowance_extensions WHERE assignment=?)",
                        [&a.id],
                        |r| r.get::<_, bool>(0),
                    )
                    .unwrap_or(false)
            });
        if previous.is_some() && recovery.is_none() && continuation.is_none() && !reconciling {
            return Err("provider recovery lease ended".into());
        }
        let number = a.settings["role_thread_number"].as_i64();
        // Keep the original numbering protocol when resuming a pre-upgrade chat.
        let role_thread_number = if !headless && previous.is_some() && number.is_none() {
            db.lock().unwrap().query_row(
                "SELECT (SELECT count(*) FROM occurrences prior JOIN assignments a ON a.invocation=prior.id
                         WHERE prior.rowid<=current.rowid AND json_extract(a.settings,'$.name')=?2)
                 FROM occurrences current WHERE current.id=?1",
                params![a.id,a.settings["name"].as_str()],
                |row| row.get::<_, i64>(0),
            ).optional()?
        } else {
            number
        };
        let checkpoint = if worker["replaced"] == true {
            let conn = db.lock().unwrap();
            crate::provision_recovery::checkpoint(&conn,&a.id)?
        } else { Value::Null };
        let reconcile = reconciling.then(|| json!({"session":previous,"turn":worker["turn"]}));
        let expected = previous.as_deref().or(worker["reuse"].as_str()).or(a.settings["role_thread_reuse"].as_str());
        // Advertise the optional broker diagnostic only in this provider request.
        // Never mutate the durable role or assignment contract.
        let mut provider_settings = a.settings.clone();
        crate::opportunities::advertise(&mut provider_settings, settings.shared_test_tool_opportunities);
        send(
            &mut output,
            &json!({"settings":provider_settings,"instructions":a.instructions,"restore_session":restore,"recovery":recovery,
                "continuation":continuation,"limits":limits,"role_thread_number":role_thread_number,
                "checkpoint":checkpoint,"reconcile":reconcile}),
        )?;
        let mut current_session = previous.as_deref().map(str::to_owned);
        let mut turn = None;
        let mut started = false;
        let mut completed = None;
        let mut token_pause = None;
        for line in reader.lines() {
            let event: Value = serde_json::from_str(&line?)?;
            let name = event["event"].as_str();
            // Mutations and terminal events are scoped to the current claim. The tool broker
            // checks again in the same transaction that admits a child invocation.
            if !crate::provision_recovery::active(&db.lock().unwrap(),&a.id,a.attempt)? {
                return Err("the worker no longer owns this assignment".into());
            }
            match name {
                Some("session") if !started => {
                    let session = event["session"]
                        .as_str()
                        .filter(|s| !s.is_empty())
                        .ok_or("missing session")?;
                    if expected.is_some_and(|id| id != session) {
                        return Err("session differs from stored assignment".into());
                    }
                    if event["model"] != a.settings["model"] || event["effort"] != a.settings["effort"] {
                        return Err("provider session differs from registered profile".into());
                    }
                    db.lock().expect("database lock").execute("UPDATE assignments SET session=?,reported_model=?,reported_effort=? WHERE invocation=?",
                        params![session,event["model"].as_str(),event["effort"].as_str(),a.id])?;
                    current_session = Some(session.to_owned());
                    started = true;
                    send(&mut output, &json!({"ok":true}))?;
                }
                Some("turn_starting") if started && !reconciling
                    && current_session.as_deref() == event["session"].as_str() =>
                {
                    let conn = db.lock().unwrap();
                    // A held-wait reconnect has its own receipt and may establish another turn.
                    if turn.is_some() && !conn.query_row(
                        "SELECT EXISTS(SELECT 1 FROM provider_waits WHERE assignment=?)",
                        [&a.id], |row| row.get::<_,bool>(0),
                    )? {
                        return Err("a previous turn is still associated with this worker".into());
                    }
                    crate::provision_recovery::change(&conn,&a.id,json!({"phase":"starting","turn":null}))?;
                    turn = None;
                    send(&mut output,&json!({"ok":true}))?;
                }
                Some("turn_started") if started && turn.is_none()
                    && current_session.as_deref() == event["session"].as_str() =>
                {
                    let id = event["turn"].as_str().filter(|id| !id.is_empty() && id.len() <= 256)
                        .ok_or("invalid provider turn ID")?;
                    crate::provision_recovery::change(&db.lock().unwrap(),&a.id,
                        json!({"phase":"active","turn":id,"retry_deadline":null,"outcome":null}))?;
                    turn = Some(id.to_owned());
                    send(&mut output,&json!({"ok":true}))?;
                }
                Some("turn_settled") if started && turn.is_some() && turn.as_deref() == event["turn"].as_str() => {
                    let status = event["status"].as_str().ok_or("missing terminal turn status")?;
                    if !matches!(status,"completed"|"interrupted"|"failed") {
                        return Err("invalid terminal turn status".into());
                    }
                    let outcome = if let Some(kind) = event.get("kind") {
                        let _: Stop = serde_json::from_value(kind.clone())?;
                        json!({"kind":kind,"detail":diagnostic(&event)})
                    } else { Value::Null };
                    crate::provision_recovery::change(&db.lock().unwrap(),&a.id,
                        json!({"phase":"settled","turn_status":status,"outcome":outcome}))?;
                    send(&mut output,&json!({"ok":true}))?;
                }
                Some("reconciled") if reconciling && !started => {
                    let status = event["status"].as_str().ok_or("missing reconciliation status")?;
                    if !matches!(status,"active"|"completed"|"interrupted") {
                        return Err("invalid provider reconciliation result".into());
                    }
                    send(&mut output,&json!({"ok":true}))?;
                    return Ok(json!({"reconciled":status}));
                }
                Some("desktop_opened")
                    if started
                        && previous.is_none()
                        && number.is_some()
                        && a.settings["role_thread_reuse"].is_null() =>
                {
                    db.lock().expect("database lock").execute(
                        "UPDATE assignments SET settings=json_set(settings,'$.role_thread_desktop_opened',json('true'))
                         WHERE invocation=?",
                        [&a.id],
                    )?;
                }
                Some("call" | "collect") if started => {
                    let (tool, work) = if event["event"] == "collect" {
                        let id = event["waiting"].as_str().ok_or("missing wait reference")?;
                        let mut conn = db.lock().expect("database lock");
                        let tx = conn.transaction()?;
                        let (job,tool,principal):(String,String,String)=tx.query_row(
                           "SELECT c.job,c.tool,w.owner FROM assignment_calls ac JOIN calls c ON c.id=ac.invocation JOIN invocation_waits w ON w.id=c.id WHERE ac.assignment=? AND ac.invocation=?",params![a.id,id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?)))?;
                        let owner = crate::events::saved_actor(&principal)?;
                        let data = crate::waits::advance(&tx, &owner, &job, id, "resume", None)
                            .map_err(|e| e.1)?;
                        tx.commit()?;
                        (
                            tool,
                            Ok(data
                                .get("receipt")
                                .cloned()
                                .unwrap_or_else(|| json!({"waiting":id}))),
                        )
                    } else {
                        if turn.is_none() || turn.as_deref() != event["turn"].as_str() {
                            return Err("tool request does not match the admitted provider turn".into());
                        }
                        let tool = event["tool"].as_str().ok_or("missing tool")?;
                        (
                            tool.to_owned(),
                            if tool == crate::opportunities::TOOL {
                                crate::opportunities::capture(db, settings.shared_test_tool_opportunities,
                                    &a.id, a.attempt, &event["input"])
                            } else if tool == "case.record.update.v1"
                                && event["input"]["section"] == crate::opportunities::COMPAT_SECTION
                                && a.settings["tools"].as_array().is_some_and(|t| t.iter().any(|t| t["id"] == tool))
                            {
                                crate::opportunities::compatibility_input(&event["input"]).and_then(|input|
                                    crate::opportunities::capture(db, settings.shared_test_tool_opportunities,
                                        &a.id, a.attempt, input))
                            } else {
                                invoke(
                                    db,
                                    wake,
                                    revision_wake,
                                    a,
                                    tool,
                                    &event["input"],
                                    event["call_id"].as_str(),
                                )
                            },
                        )
                    };
                    let reply = match work {
                        Ok(receipt) => {
                            if receipt["yielded"] == true {
                                completed = Some(json!({"yielded":receipt["waiting"]}));
                            }
                            if tool == a.completion_tool && receipt["state"] == "succeeded" {
                                completed = Some(if tool == "source.apply.v1" {
                                    json!({"candidate":receipt["id"],"commit":receipt["result"]["commit"]})
                                } else {
                                    json!({"invocation":receipt["id"]})
                                });
                            }
                            receipt
                        }
                        Err(err) => json!({"state":"failed","detail":err.to_string()}),
                    };
                    send(&mut output, &reply)?;
                }
                Some("usage") if started => {
                    let tokens = event["tokens"]
                        .as_i64()
                        .filter(|n| *n >= 0)
                        .ok_or("invalid provider usage")?;
                    let mut conn = db.lock().unwrap();
                    let tx = conn.transaction()?;
                    crate::allowances::account(&tx, &a.id, Some(tokens), 0)?;
                    if let Some(turn) = event["turn"].as_str().filter(|id| !id.is_empty() && id.len() <= 256) {
                        let breakdown = event["breakdown"].as_object().filter(|v| v.len() <= 4
                            && v.values().all(|count| count.as_u64().is_some()));
                        if let Some(breakdown) = breakdown.filter(|v| !v.is_empty()) {
                            crate::provision_recovery::change(&tx,&a.id,json!({"usage":{(turn):breakdown}}))?;
                        }
                    }
                    let budget = crate::allowances::Budget::read(&tx, &a.id, settings)?;
                    tx.commit()?;
                    let left = budget.remaining();
                    let pause = if left["office_tokens_left"] == 0 {
                        Some("office token allowance exhausted")
                    } else if left["job_tokens_left"] == 0 {
                        Some("job token allowance exhausted")
                    } else {
                        None
                    };
                    if let Some(reason) = pause {
                        let snapshot = budget.snapshot(reason, None, false);
                        // Retain the exhausted UTC window if interruption crosses midnight.
                        if token_pause.as_ref().map_or(true, |saved: &Value| {
                            saved["detail"] == reason && saved["reopens_at"] == snapshot["reopens_at"]
                        }) {
                            token_pause = Some(snapshot);
                        }
                    }
                    send(&mut output, &json!({"pause":pause}))?;
                }
                Some("allowance_pause") => {
                    let reason = event["detail"]
                        .as_str()
                        .ok_or("expected allowance reason")?;
                    let snapshot = token_pause.filter(|snapshot| snapshot["detail"] == reason);
                    return Ok(completed.unwrap_or_else(|| json!({
                        "allowance_paused":reason, "snapshot":snapshot,
                        "provider_time_limit":limits["seconds"],
                    })));
                }
                Some("done") if started => {
                    return completed.ok_or_else(|| {
                        format!(
                            "assignment requires a successful {} receipt",
                            a.completion_tool
                        )
                        .into()
                    })
                }
                Some("writer_busy") if !started => {
                    if expected.is_some() && event["session"].as_str() == expected {
                        return Ok(json!({"writer_busy":event["session"]}));
                    }
                    return Err("writer conflict did not name the reserved lane".into());
                }
                Some("archived_lane") if !started && recovery.is_none() => {
                    let detail = event["detail"].as_str().ok_or("missing archive diagnostic")?;
                    if let Some(session) = expected.filter(|id| event["session"].as_str() == Some(*id)) {
                        if detail.starts_with(&format!("thread/resume: session {session} is archived.")) {
                            return Ok(json!({"archived_lane":detail}));
                        }
                    }
                    return Err("archive failure did not match the reserved lane".into());
                }
                Some("provider_policy") => {
                    recovery::change(&db.lock().unwrap(), &a.id,
                        json!({"outcome":{"kind":Stop::Policy,"detail":diagnostic(&event)}}))?;
                    send(&mut output, &json!({"ok":true}))?;
                }
                Some("provider_stop") => {
                    let kind: Stop = serde_json::from_value(event["kind"].clone())?;
                    let detail = diagnostic(&event);
                    // Save the policy signal before waiting for the child process to exit.
                    if kind == Stop::Policy {
                        recovery::change(&db.lock().unwrap(), &a.id,
                            json!({"outcome":{"kind":kind,"detail":detail}}))?;
                    }
                    return Ok(json!({"stop":{"kind":kind,"detail":detail}}));
                }
                Some("error") => return Err(diagnostic(&event).into()),
                _ => return Err("invalid provisioning event".into()),
            }
        }
        Err("adapter disconnected before confirming its outcome".into())
    })();
    if outcome.is_err() {
        let _ = child.kill();
    }
    // Once a terminal/reconciliation event has been read, drop the writer to let
    // the adapter finish instead of waiting on its input indefinitely.
    let status = child.wait()?;
    if outcome.is_ok() && !status.success() {
        return Err("adapter exited unsuccessfully".into());
    }
    outcome
}

fn diagnostic(event: &Value) -> String {
    event["detail"].as_str().unwrap_or("The provider did not return a diagnostic.")
        .chars().take(2048).collect()
}

fn settle_attempt(
    db: &Connection,
    a: &Assignment,
    result: Result<Value>,
    elapsed: i64,
    settings: &RuntimeSettings,
) -> Result<()> {
    if !recovery::active(db,&a.id,a.attempt)? {
        // A superseded worker cannot update the newer attempt. A cancelled
        // assignment may still have a call in running state until we settle it.
        let changed = db.execute(
            "UPDATE calls SET state='cancelled',detail='Assignment cancelled during execution'
             WHERE state='running' AND id=?1 AND EXISTS(SELECT 1 FROM assignments
               WHERE invocation=?1 AND json_extract(settings,'$.worker.attempt')=?2)",
            params![a.id,a.attempt],
        )?;
        if changed == 1 {
            crate::provision_wake::assignment_settled(db,&a.id);
        }
        return Ok(());
    }
    crate::allowances::account(db,&a.id,None,elapsed)?;
    let saved: String = db.query_row("SELECT settings FROM assignments WHERE invocation=?", [&a.id], |row| row.get(0))?;
    let saved: Value = serde_json::from_str(&saved)?;
    let worker = &saved["worker"];
    let reply = match result {
        Ok(result) => result,
        Err(error) => json!({"stop":{"kind":"unknown","detail":error.to_string()}}),
    };
    let (status,data,detail) = if worker["outcome"]["kind"] == "policy" {
        ("failed",None,Some(diagnostic(&worker["outcome"])))
    } else if let Some(session) = reply["writer_busy"].as_str() {
        let detail = "The reserved provider thread still has an active writer.";
        if recovery::bounded_retry(db,&a.id,detail)? {
            if worker["mode"] != "headless" {
                if worker["phase"] == "settled" && recovery::safe_checkpoint(db,&a.id)? {
                    crate::provision_wake::recover_writer(db,&a.id,session);
                } else if worker["phase"].is_null() {
                    // A fresh reservation can select another compatible legacy lane.
                    writer_busy(db,&a.id,session)?;
                }
            }
            return Ok(());
        }
        if recovery::replace(db, &a.id, Stop::WriterBusy)?
            || recovery::fresh_thread_after_contention(db, &a.id)?
        {
            return Ok(());
        }
        recovery::change(db,&a.id,json!({"outcome":{"kind":Stop::WriterBusy,"detail":detail}}))?;
        ("failed",None,Some(detail.to_owned()))
    } else if let Some(detail) = reply["archived_lane"].as_str() {
        recovery::change(db,&a.id,json!({"outcome":{"kind":Stop::Archived,"detail":detail}}))?;
        if (worker["mode"] != "headless" && retry_archived_lane(db,&a.id,detail)?)
            || recovery::replace(db,&a.id,Stop::Archived)?
        {
            return Ok(());
        }
        ("failed",None,Some(detail.to_owned()))
    } else if let Some(state) = reply["reconciled"].as_str() {
        match state {
            "active" => {
                if recovery::bounded_retry(db,&a.id,"Waiting to reconcile the original provider turn.")? {
                    return Ok(());
                }
                let detail = "The original provider turn remains active or unavailable.";
                recovery::change(db,&a.id,json!({"outcome":{"kind":Stop::Unknown,"detail":detail}}))?;
                ("failed",None,Some(detail.into()))
            }
            "completed" => match recovery::completion(db,&a.id,&a.completion_tool)? {
                Some(completion) => {
                    recovery::change(db,&a.id,json!({"phase":"settled","reconcile":null,"outcome":null}))?;
                    ("succeeded",Some(completion.to_string()),None)
                }
                None => ("failed",None,Some("The original turn completed without a reconciled report.".into())),
            },
            "interrupted" => {
                recovery::change(db,&a.id,json!({"phase":"settled","reconcile":null,"turn_status":"interrupted"}))?;
                if recovery::replace(db,&a.id,Stop::Disconnected)? {
                    return Ok(());
                }
                ("failed",None,Some("The interrupted turn requires reconciliation of its saved work.".into()))
            }
            _ => return Err("invalid reconciliation status".into()),
        }
    } else if let Some(reason) = reply["allowance_paused"].as_str() {
        if worker["reconcile"] == true {
            // No turn was submitted during reconciliation. Keep the reconciliation
            // flag so an allowance extension cannot replay the original turn.
            recovery::change(db,&a.id,json!({"outcome":null}))?;
        }
        let snapshot = if reply["snapshot"].is_object() {
            reply["snapshot"].clone()
        } else {
            let provider_time = reply["provider_time_limit"].as_i64().map(|limit| (elapsed, limit));
            crate::allowances::Budget::read(db, &a.id, settings)?.snapshot(reason, provider_time, false)
        };
        crate::allowances::record_pause(db, &a.id, &snapshot)?;
        ("allowance-paused",None,Some(reason.to_owned()))
    } else if reply["stop"].is_object() {
        let kind: Stop = serde_json::from_value(reply["stop"]["kind"].clone())?;
        let (kind, detail) = if kind == Stop::Disconnected && worker["phase"] == "starting" {
            (Stop::Unknown, "The previous turn start was not acknowledged.".to_owned())
        } else {
            (kind, diagnostic(&reply["stop"]))
        };
        recovery::change(db,&a.id,json!({"outcome":{"kind":kind,"detail":detail}}))?;
        if kind == Stop::Disconnected && worker["mode"] == "headless"
            && worker["phase"] == "active" && recovery::bounded_retry(db,&a.id,&detail)?
        {
            recovery::change(db,&a.id,json!({"reconcile":true}))?;
            return Ok(());
        }
        if (kind == Stop::Missing || (kind == Stop::Disconnected && worker["phase"] == "settled"))
            && recovery::replace(db,&a.id,kind)?
        {
            return Ok(());
        }
        ("failed",None,Some(detail))
    } else {
        ("succeeded",Some(reply.to_string()),None)
    };
    db.execute("UPDATE calls SET state=?2,result=?3,detail=?4 WHERE id=?1",
               params![a.id,status,data,detail])?;
    crate::provision_wake::assignment_settled(db,&a.id);
    Ok(())
}

pub fn run(hub: Hub, rx: Arc<Mutex<mpsc::Receiver<()>>>) -> Result<()> {
    let mut storage_retry = std::time::Instant::now() - Duration::from_secs(30);
    loop {
        if storage_retry.elapsed() >= Duration::from_secs(30) {
            crate::storage::resume_held(&hub.db.lock().expect("database lock"), &hub.state, &hub.settings.storage)?;
            storage_retry = std::time::Instant::now();
        }
        let next = claim(&mut hub.db.lock().expect("database lock"), &hub.state, &hub.settings.storage)?;
        if let Some(a) = next {
            // A wake can represent several queued assignments. Let another worker
            // claim before this worker enters the provider.
            let _ = hub.provision_wake.try_send(());
            let started = std::time::Instant::now();
            let result = execute(
                &hub.db, &hub.wake, &hub.revision_wake, &a, &hub.state, &hub.settings,
            );
            let mut conn = hub.db.lock().unwrap();
            let tx = conn.transaction()?;
            settle_attempt(&tx, &a, result, started.elapsed().as_secs() as i64, &hub.settings)?;
            tx.commit()?;
            let _ = hub.wake.try_send(());
        } else if rx.lock().expect("provisioning wake lock").recv_timeout(Duration::from_secs(1))
            == Err(mpsc::RecvTimeoutError::Disconnected)
        {
            return Ok(());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn claim_waits_for_an_independent_writer() -> Result<()> {
        use std::time::{SystemTime, UNIX_EPOCH};

        let root = std::env::temp_dir().join(format!(
            "ascin-provision-claim-{}-{}",
            std::process::id(),
            SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos()
        ));
        fs::create_dir(&root)?;
        let path = root.join("coordination.sqlite");
        let mut db = Connection::open(&path)?;
        store::initialize(&mut db, "claim-fixture")?;
        db.busy_timeout(Duration::from_secs(5))?;

        // The release integration writes isolated fixture records via a separate
        // connection while the provisioner polls. Hold a WAL writer reservation
        // long enough for the claim to contend with it.
        let mut writer = Connection::open(&path)?;
        let tx = writer.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let observed = std::thread::scope(|scope| -> Result<_> {
            let (ready, waiting) = mpsc::channel();
            let connection = &mut db;
            let state = &root;
            let worker = scope.spawn(move || {
                ready.send(()).unwrap();
                claim(connection, state, &crate::runtime_settings::StorageSettings::default())
            });
            waiting.recv()?;
            std::thread::sleep(Duration::from_millis(200));
            tx.commit()?;
            worker.join().expect("claim worker panicked")
        });
        drop(writer);
        drop(db);
        fs::remove_dir_all(root)?;
        assert!(observed?.is_none());
        Ok(())
    }

    fn role_thread_db() -> rusqlite::Result<Connection> {
        let db = Connection::open_in_memory()?;
        db.execute_batch(
            "CREATE TABLE calls(id TEXT PRIMARY KEY, state TEXT, result TEXT, job TEXT, detail TEXT);
             CREATE TABLE assignments(invocation TEXT PRIMARY KEY, settings TEXT, session TEXT);
             CREATE TABLE occurrences(id TEXT PRIMARY KEY, issue TEXT, report TEXT);
             CREATE TABLE production_eligibility(issue TEXT PRIMARY KEY);
             CREATE TABLE cancelled_jobs(job TEXT PRIMARY KEY);
             CREATE TABLE assignment_calls(invocation TEXT PRIMARY KEY, assignment TEXT);",
        )?;
        Ok(db)
    }

    #[test]
    fn only_one_assignment_can_reserve_an_accepted_role_thread() -> Result<()> {
        let db = role_thread_db()?;
        db.execute_batch(
            "INSERT INTO calls(id,state,result,job) VALUES ('old-case','succeeded',NULL,'old-job'),
                ('old','succeeded',NULL,NULL), ('pass','succeeded','{\"outcome\":\"passed\"}',NULL),
                ('first','running',NULL,NULL), ('second','queued',NULL,NULL);
             INSERT INTO assignments VALUES
               ('old','{\"role_thread_project\":\"ascin\",\"role_thread_scope\":\"same\",\"role_thread_number\":1}','thread'),
               ('first','{}',NULL), ('second','{}',NULL);
             INSERT INTO occurrences VALUES ('old','old-case','pass'), ('first','first-case',NULL), ('second','second-case',NULL);",
        )?;
        assert_eq!(
            reuse_role_thread(&db, "first", "ascin", "same")?,
            RoleThread::Missing
        );
        db.execute("INSERT INTO production_eligibility VALUES('old-case')", [])?;
        assert_eq!(
            reuse_role_thread(&db, "first", "ascin", "same")?,
            RoleThread::Missing
        );
        db.execute(
            "UPDATE assignments SET settings=json_set(settings,'$.role_thread_naming','underscore') WHERE invocation='old'",
            [],
        )?;
        assert_eq!(
            reuse_role_thread(&db, "first", "ascin", "narrower")?,
            RoleThread::Missing
        );
        assert_eq!(
            reuse_role_thread(&db, "first", "unrelated", "same")?,
            RoleThread::Missing
        );
        assert_eq!(
            reuse_role_thread(&db, "first", "ascin", "same")?,
            RoleThread::Reserved
        );
        assert_eq!(
            reuse_role_thread(&db, "second", "ascin", "same")?,
            RoleThread::Missing
        );
        let reservation: (String, i64) = db.query_row(
            "SELECT json_extract(settings,'$.role_thread_reuse'),json_extract(settings,'$.role_thread_number')
             FROM assignments WHERE invocation='first'", [], |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        assert_eq!(reservation, ("thread".into(), 1));
        Ok(())
    }

    #[test]
    fn closed_cases_release_settled_threads_in_number_order() -> Result<()> {
        let db = role_thread_db()?;
        db.execute_batch(
            "INSERT INTO calls(id,state,result,job) VALUES
                ('case-10','succeeded',NULL,'job-10'), ('case-2','succeeded',NULL,'job-2'),
                ('ten','succeeded',NULL,NULL), ('two','succeeded',NULL,NULL),
                ('pending','remote-running',NULL,NULL), ('next','running',NULL,NULL), ('following','queued',NULL,NULL);
             INSERT INTO assignments VALUES
                ('two',json_object('role_thread_project','ascin','role_thread_scope','same',
                    'role_thread_number',2,'role_thread_naming','underscore'),'thread-2'),
                ('ten',json_object('role_thread_project','ascin','role_thread_scope','same',
                    'role_thread_number',10,'role_thread_naming','underscore'),'thread-10'),
                ('next','{}',NULL), ('following','{}',NULL);
             INSERT INTO occurrences VALUES ('two','case-2',NULL), ('ten','case-10',NULL),
                ('next','next-case',NULL), ('following','following-case',NULL);
             INSERT INTO assignment_calls VALUES ('pending','two');",
        )?;
        assert_eq!(
            reuse_role_thread(&db, "next", "ascin", "same")?,
            RoleThread::Missing
        );
        db.execute_batch(
            "INSERT INTO cancelled_jobs VALUES ('job-2'), ('job-10');
             UPDATE calls SET state='running' WHERE id='ten';",
        )?;
        assert_eq!(
            reuse_role_thread(&db, "next", "ascin", "same")?,
            RoleThread::Waiting
        );
        db.execute_batch(
            "UPDATE calls SET state='allowance-paused' WHERE id='two';
             UPDATE calls SET state='succeeded' WHERE id IN ('ten','pending');",
        )?;
        assert_eq!(
            reuse_role_thread(&db, "next", "ascin", "same")?,
            RoleThread::Reserved
        );
        assert_eq!(
            reuse_role_thread(&db, "following", "ascin", "same")?,
            RoleThread::Reserved
        );
        let lane = |id| {
            db.query_row(
                "SELECT json_extract(settings,'$.role_thread_reuse') FROM assignments WHERE invocation=?",
                [id],
                |row| row.get::<_, String>(0),
            )
        };
        assert_eq!(lane("next")?, "thread-2");
        assert_eq!(lane("following")?, "thread-10");
        writer_busy(&db, "next", "thread-2")?;
        writer_busy(&db, "following", "thread-10")?;
        assert_eq!(
            reuse_role_thread(&db, "next", "ascin", "same")?,
            RoleThread::Waiting
        );
        db.execute("UPDATE assignments SET settings=json_remove(settings,'$.role_thread_busy_until') WHERE invocation='ten'", [])?;
        assert_eq!(
            reuse_role_thread(&db, "next", "ascin", "same")?,
            RoleThread::Reserved
        );
        assert_eq!(lane("next")?, "thread-10");
        db.execute("UPDATE assignments SET settings=json_remove(settings,'$.role_thread_busy_until') WHERE invocation='two'", [])?;
        assert_eq!(
            reuse_role_thread(&db, "following", "ascin", "same")?,
            RoleThread::Reserved
        );
        assert_eq!(lane("following")?, "thread-2");
        Ok(())
    }

    #[test]
    fn same_case_keeps_its_lane_and_continuation_keeps_its_session() -> Result<()> {
        let db = role_thread_db()?;
        db.execute_batch(
            "INSERT INTO calls(id,state,result,job) VALUES ('case','succeeded',NULL,'job'), ('old','succeeded',NULL,NULL),
                ('next','queued',NULL,NULL), ('reset','remote-queued',NULL,NULL);
             INSERT INTO assignments VALUES
               ('old',json_object('role_thread_project','ascin','role_thread_scope','same',
                   'role_thread_number',1,'role_thread_naming','underscore','role_thread_initial_reset','reset'),'thread'),
               ('next','{}',NULL);
             INSERT INTO occurrences VALUES ('old','case',NULL), ('next','case',NULL);",
        )?;
        assert_eq!(
            reuse_role_thread(&db, "next", "ascin", "same")?,
            RoleThread::Waiting
        );
        db.execute("UPDATE calls SET state='succeeded' WHERE id='reset'", [])?;
        assert_eq!(
            reuse_role_thread(&db, "next", "ascin", "same")?,
            RoleThread::Reserved
        );
        let state: String = db.query_row(
            "SELECT settings FROM assignments WHERE invocation='next'",
            [],
            |r| r.get(0),
        )?;
        let settings: Value = serde_json::from_str(&state)?;
        assert_eq!(settings["role_thread_same_case"], true);
        db.execute(
            "UPDATE assignments SET session='thread' WHERE invocation='next'",
            [],
        )?;
        writer_busy(&db, "next", "thread")?;
        let state: (String, String, String) = db.query_row(
            "SELECT calls.state,session,json_extract(settings,'$.role_thread_reuse')
             FROM assignments JOIN calls ON id=invocation WHERE invocation='next'",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )?;
        assert_eq!(state, ("queued".into(), "thread".into(), "thread".into()));
        Ok(())
    }

    #[test]
    fn fresh_role_thread_numbers_start_per_project_and_survive_retries() -> Result<()> {
        let db = Connection::open_in_memory()?;
        db.execute_batch(
            "CREATE TABLE assignments(invocation TEXT PRIMARY KEY, settings TEXT, session TEXT);
             CREATE TABLE occurrences(id TEXT PRIMARY KEY);
             INSERT INTO assignments VALUES
                ('earlier',json_object('name','Coder','role_thread_project','ascin','role_thread_number',8),'original-thread'),
                ('first',json_object('name','Coder'),NULL),
                ('second',json_object('name','Coder'),NULL),
                ('scoper',json_object('name','Scoper'),NULL),
                ('other',json_object('name','Coder'),NULL),
                ('direct',json_object('name','Coder'),NULL);
             INSERT INTO occurrences SELECT invocation FROM assignments WHERE invocation<>'direct';",
        )?;
        let reserve = |id, project| -> Result<Option<i64>> {
            let Some(raw) = number_new_role_thread(&db, id, project)? else {
                return Ok(None);
            };
            let settings: Value = serde_json::from_str(&raw)?;
            assert_eq!(settings["role_thread_project"], project);
            assert_eq!(settings["role_thread_naming"], "underscore");
            Ok(settings["role_thread_number"].as_i64())
        };
        assert_eq!(reserve("earlier", "ascin")?, None);
        assert_eq!(reserve("direct", "ascin")?, None);
        assert_eq!(reserve("first", "ascin")?, Some(1));
        assert_eq!(reserve("first", "different")?, None);
        assert_eq!(reserve("second", "ascin")?, Some(2));
        assert_eq!(reserve("scoper", "ascin")?, Some(1));
        assert_eq!(reserve("other", "different")?, Some(1));
        let pinned = db.query_row(
            "SELECT json_extract(settings,'$.role_thread_project'),json_extract(settings,'$.role_thread_number')
             FROM assignments WHERE invocation='first'",
            [],
            |row| Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?)),
        )?;
        assert_eq!(pinned, ("ascin".into(), 1));
        Ok(())
    }
}
