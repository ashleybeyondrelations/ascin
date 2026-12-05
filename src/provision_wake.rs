use crate::{participants::Actor, store};
use rusqlite::{params, Connection, OptionalExtension};
use serde_json::json;
use sha2::{Digest, Sha256};

const TOOL: &str = "provisioning.wake-provisioner.v1";
const JOB: &str = "provisioning-desktop-release";
const DISPATCHER: &str = "provisioning-desktop";

// Pick the active assignment record for each lane. Production occurrences may
// live under a member's issue, so resolve the attempt from the pinned context.
const LANES: &str = "
WITH context AS (
    SELECT o.*, json_extract(request,'$.role') role,
      CASE WHEN json_valid(json_extract(request,'$.instructions'))
           THEN json_extract(request,'$.instructions') END instructions
    FROM occurrences o
), lanes AS (
    SELECT a.rowid seq,a.invocation,a.session,c.state,origin.job,
      json_extract(a.settings,'$.role_thread_desktop_opened') desktop_opened,
      json_extract(a.settings,'$.role_thread_project') desktop_project,
      json_extract(a.settings,'$.role_thread_naming') desktop_naming,
      json_extract(a.settings,'$.worker.phase') phase,
      o.role,
      (o.role='production-acceptor.flow.v1' OR coalesce(parent.role,'')='production-acceptor.flow.v1') production_role,
      closed.job IS NOT NULL closed, e.issue IS NOT NULL accepted,
      CASE
        WHEN o.role='production-acceptor.flow.v1'
          THEN json_extract(o.instructions,'$.production.batch')
        WHEN o.role IN ('batch-implementer.flow.v1','batch-implementer.flow.v2','batch-reviewer.flow.v1','batch-migrator.flow.v1','batch-migrator.flow.v2',
                        'batch-test-acceptor.flow.v1','batch-test-acceptor.flow.v2','batch-test-deployer.flow.v1','batch-installer.flow.v1','batch-migration-mediator.flow.v1')
          THEN json_extract(o.instructions,'$.batch')
        WHEN parent.role='production-acceptor.flow.v1'
          THEN json_extract(parent.instructions,'$.production.batch')
      END batch
    FROM assignments a JOIN context o ON o.id=a.invocation
    LEFT JOIN context parent ON parent.id=o.parent
    JOIN calls c ON c.id=a.invocation JOIN calls origin ON origin.id=o.issue
    LEFT JOIN cancelled_jobs closed ON closed.job=origin.job
    LEFT JOIN production_eligibility e ON e.issue=o.issue
    WHERE a.session IS NOT NULL AND c.tool='agent.provision.v1'
       AND ((json_extract(a.settings,'$.role_thread_project')=?1
             AND json_extract(a.settings,'$.role_thread_naming')='underscore')
            OR (json_type(a.settings,'$.role_thread_project') IS NULL
                AND json_extract(a.settings,'$.worker.phase')='settled'))
       AND json_extract(a.settings,'$.worker.outcome.kind') IS NOT 'policy'
       AND (?6 IS NOT NULL OR (coalesce(json_extract(a.settings,'$.worker.outcome.kind'),'') NOT IN ('unknown','disconnected')
           AND coalesce(json_extract(a.settings,'$.worker.reconcile'),0)=0))
)
SELECT l.invocation,l.session,coalesce(json_extract(b.request,'$.batch_job'),l.job),l.batch
FROM lanes l LEFT JOIN production_batches b ON b.id=l.batch
LEFT JOIN cancelled_jobs batch_closed ON batch_closed.job=json_extract(b.request,'$.batch_job')
WHERE ((l.invocation=?6 AND l.desktop_project=?1 AND l.desktop_naming='underscore'
    AND (l.desktop_opened=1 OR ?7=1))
  OR (?6 IS NULL
      AND ((l.batch IS NULL AND (l.closed OR l.accepted))
        OR (json_type(b.request,'$.batch_job')='text' AND
           (b.stage IN ('accepted','recovered','cleanup')
             OR (b.stage IN ('publication-readiness','publish','promote','production-runtime','observe','accepting')
                 AND l.role<>'batch-installer.flow.v1' AND NOT l.production_role)
             OR (b.stage='rejected' AND batch_closed.job IS NOT NULL))))
      AND (?4 IS NULL OR coalesce(json_extract(b.request,'$.batch_job'),l.job)=?4) AND (?5 IS NULL OR l.batch=?5)))
  AND (l.state IN ('succeeded','failed','cancelled','expired')
    OR (l.invocation=?6 AND l.state='allowance-paused')
    OR (?7=1 AND l.invocation=?6 AND l.state='queued'))
  AND (?6 IS NOT NULL OR l.phase IS NULL OR l.phase='settled')
  AND NOT EXISTS (SELECT 1 FROM assignment_calls ac JOIN calls c ON c.id=ac.invocation
    WHERE ac.assignment=l.invocation AND c.state IN
       ('queued','running','waiting','handoff','remote-queued','remote-running','interrupted'))
  AND NOT EXISTS (SELECT 1 FROM assignments newer JOIN calls c ON c.id=newer.invocation
    WHERE (newer.rowid>l.seq AND newer.session=l.session)
      OR (newer.invocation<>l.invocation AND (newer.session=l.session
        OR json_extract(newer.settings,'$.role_thread_reuse')=l.session
        OR json_extract(newer.settings,'$.worker.reuse')=l.session)
        AND c.state IN ('queued','running','waiting','handoff','remote-queued','remote-running','interrupted','allowance-paused')))
  AND NOT EXISTS (SELECT 1 FROM calls sent,json_each(sent.input,'$.assignments') member
    WHERE sent.job=?2 AND sent.tool=?3 AND member.value=l.invocation AND ?6 IS NOT NULL AND ?7=0)
ORDER BY l.invocation";

fn queue(
    db: &Connection,
    project: &str,
    case: Option<&str>,
    batch: Option<&str>,
    first_open: Option<&str>,
    recovery: bool,
) -> store::Result<()> {
    let rows = {
        let mut query = db.prepare(LANES)?;
        let rows = query
            .query_map(
                params![project.trim(), JOB, TOOL, case, batch, first_open, recovery],
                |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
            )?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        rows
    };
    if rows.is_empty() {
        return Ok(());
    }
    let (assignments, threads): (Vec<_>, Vec<_>) = rows.into_iter().unzip();
    let key = if recovery { json!(["writer-recovery", assignments, threads]) } else { json!(assignments) };
    let digest = format!("{:x}", Sha256::digest(serde_json::to_vec(&key)?));
    let id = format!("lane-wake-{}", &digest[..40]);
    let input = json!({"request_id":id,"threads":threads,"assignments":assignments});
    let actor = Actor::Participant(DISPATCHER.into());
    if !matches!(
        store::admit_as(db, &actor, &id, TOOL, Some(JOB), &input)?,
        store::Admission::Accepted(_)
    ) {
        return Err("the registered Provisioner wake was not admitted".into());
    }
    if let Some(assignment) = first_open {
        db.execute(
            "UPDATE assignments SET settings=json_set(settings,'$.role_thread_initial_reset',?2)
             WHERE invocation=?1",
            params![assignment, id],
        )?;
    }
    Ok(())
}

fn project() -> Option<String> {
    if std::env::var("ASCIN_CODEX_WAKE_RELEASE").as_deref() != Ok("1") {
        return None;
    }
    std::env::var("ASCIN_CODEX_PROJECT_ID")
        .ok()
        .filter(|s| !s.trim().is_empty())
}

fn enqueue(
    db: &Connection,
    project: &str,
    case: Option<&str>,
    batch: Option<&str>,
    first_open: Option<&str>,
    recovery: bool,
) {
    let result = (|| -> store::Result<()> {
        db.execute_batch("SAVEPOINT queue_lane_wake")?;
        if let Err(error) = queue(db, project, case, batch, first_open, recovery) {
            db.execute_batch("ROLLBACK TO queue_lane_wake; RELEASE queue_lane_wake")?;
            return Err(error);
        }
        db.execute_batch("RELEASE queue_lane_wake")?;
        Ok(())
    })();
    if let Err(error) = result {
        eprintln!("desktop release queue: {error}");
    }
}

pub(crate) fn settled(db: &Connection, case: &str, batch: Option<&str>) {
    if let Some(project) = cleanup_project() {
        if let Err(error) = schedule(db, &project, Some(case), batch) {
            eprintln!("sidebar cleanup scheduling: {error}");
        }
    }
}

pub(crate) fn assignment_case(db: &Connection, issue: &str) {
    if cleanup_project().is_none() {
        return;
    }
    if let Ok(Some(case)) = db
        .query_row("SELECT job FROM calls WHERE id=?", [issue], |row| {
            row.get::<_, Option<String>>(0)
        })
        .optional()
        .map(Option::flatten)
    {
        settled(db, &case, None);
    }
}

pub(crate) fn assignment_settled(db: &Connection, assignment: &str) {
    if let Some(project) = project() {
        // Never ask the legacy helper to restore a lane we are archiving.
        let selected = lanes(db, &project, None, None)
            .map(|rows| rows.iter().any(|lane| lane.0 == assignment));
        if matches!(selected, Ok(false)) {
            enqueue(db, &project, None, None, Some(assignment), false);
        }
    }
    if let Ok(Some(issue)) = db
        .query_row(
            "SELECT issue FROM occurrences WHERE id=?",
            [assignment],
            |row| row.get::<_, String>(0),
        )
        .optional()
    {
        assignment_case(db, &issue);
    }
}

// The broker calls this after a verified terminal turn and before reclaiming its writer.
pub(crate) fn recover_writer(db: &Connection, assignment: &str, session: &str) {
    let Some(project) = project() else { return; };
    let eligible = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM assignments a JOIN calls c ON c.id=a.invocation
         WHERE a.invocation=?1 AND a.session=?2 AND c.state='queued'
           AND json_extract(a.settings,'$.worker.phase')='settled'
           AND json_extract(a.settings,'$.worker.outcome.kind') IS NOT 'policy'
           AND json_type(a.settings,'$.worker.desktop_recovery') IS NULL)",
        params![assignment,session], |row| row.get::<_,bool>(0),
    );
    if matches!(eligible, Ok(true)) {
        enqueue(db,&project,None,None,Some(assignment),true);
        let _ = crate::provision_recovery::change(db,assignment,json!({"desktop_recovery":true}));
    }
}

// Sidebar cleanup is distinct from the legacy desktop detach/restore wake.
// Both the event path and the restart scan derive work from durable barriers.
fn cleanup_project() -> Option<String> {
    project().or_else(|| {
        (std::env::var("ASCIN_CODEX_HEADLESS_WORKERS").as_deref() == Ok("1"))
            .then(|| std::env::var("ASCIN_CODEX_PROJECT_ID").unwrap_or_default())
    })
}

type Lane = (String, String, String, Option<String>);

fn query_lanes(db: &Connection, project: &str, case: Option<&str>, batch: Option<&str>, sql: &str) -> store::Result<Vec<Lane>> {
    let mut statement = db.prepare(sql)?;
    let rows = statement.query_map(
        params![project.trim(), JOB, TOOL, case, batch, Option::<&str>::None, false],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
    )?.collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(rows)
}

fn lanes(db: &Connection, project: &str, case: Option<&str>, batch: Option<&str>) -> store::Result<Vec<Lane>> {
    query_lanes(db, project, case, batch, LANES)
}

// Only the managed Codex adapter's assignment sessions qualify. No display
// name search, owner callback target, or arbitrary thread ID is accepted.
fn verified_lane(db: &Connection, lane: &Lane, project: &str, strict: bool) -> store::Result<bool> {
    if std::env::var("ASCIN_CODEX_PROVISIONER_THREAD").as_deref() == Ok(lane.1.as_str()) {
        return Ok(false);
    }
    Ok(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM assignments a JOIN calls c ON c.id=a.invocation
          JOIN tools t ON t.id=c.tool
          WHERE a.invocation=?1 AND a.session=?2
          AND json_extract(t.definition,'$.program')='@ascin'
          AND (json_extract(a.settings,'$.worker.mode')='headless'
               OR (json_extract(a.settings,'$.role_thread_project')=?3
                   AND json_extract(a.settings,'$.role_thread_naming')='underscore'))
          AND (?4=0 OR (NOT EXISTS(SELECT 1 FROM recoverable_sessions WHERE assignment=a.invocation)
          AND NOT EXISTS(SELECT 1 FROM calls reset
              WHERE reset.id=json_extract(a.settings,'$.role_thread_initial_reset')
                AND reset.state NOT IN ('succeeded','failed','cancelled','expired'))))
          AND NOT EXISTS(SELECT 1 FROM calls owner
              WHERE owner.tool IN ('flow.start.v1','flow.owner-scope-notice.v1','flow.owner-scope-inbox.v1')
                AND (json_extract(owner.input,'$.originating_thread.thread')=a.session
                     OR json_extract(owner.input,'$.enrollment.thread')=a.session)))",
        params![lane.0, lane.1, project.trim(), strict], |r| r.get(0),
    )?)
}

fn update_cleanup(db: &Connection, lane: &Lane, state: &str, reason: &str) -> store::Result<()> {
    let id = format!("{:x}", Sha256::digest(serde_json::to_vec(&json!([lane.0,lane.1]))?));
    let barrier: String = db.query_row(
        "SELECT json_object('issue',o.issue,'cancelled',EXISTS(SELECT 1 FROM cancelled_jobs WHERE job=?2),
             'individual_acceptance',json_extract(e.member,'$.disposable_acceptance'),
             'batch_acceptance',json_extract(b.proof,'$.accept_combined.report'))
         FROM occurrences o LEFT JOIN production_eligibility e ON e.issue=o.issue
         LEFT JOIN production_batches b ON b.id=?3 WHERE o.id=?1",
        params![lane.0, lane.2, lane.3], |r| r.get(0),
    )?;
    db.execute(
        "UPDATE assignments SET settings=json_set(settings,'$.sidebar_cleanup',
           json_object('id',?3,'session',?2,'job',?4,'batch',?5,'state',?6,'reason',?7,
                       'barrier',json(?8),'retry_at',unixepoch()+CASE WHEN ?6='pending' THEN 0 ELSE 30 END))
         WHERE invocation=?1 AND session=?2",
        params![lane.0,lane.1,id,lane.2,lane.3,state,reason,barrier],
    )?;
    Ok(())
}

fn schedule(db: &Connection, project: &str, case: Option<&str>, batch: Option<&str>) -> store::Result<()> {
    let eligible = lanes(db, project, case, batch)?;
    // The same barrier selection before the state/hold predicates identifies
    // workers that must remain visible rather than being archived now.
    let (barrier, _) = LANES.split_once("\n  AND (l.state IN")
        .ok_or("sidebar cleanup selector lost barrier boundary")?;
    for lane in query_lanes(db, project, case, batch, barrier)? {
        if !verified_lane(db, &lane, project, false)? {
            continue;
        }
        let ready = eligible.contains(&lane) && verified_lane(db,&lane,project,true)?;
        let existing: Option<String> = db.query_row(
            "SELECT CASE WHEN json_extract(settings,'$.sidebar_cleanup.session')=session
              THEN json_extract(settings,'$.sidebar_cleanup.state') END
             FROM assignments WHERE invocation=?1", [&lane.0], |r| r.get(0),
        )?;
        if existing.is_none() {
            if ready {
                update_cleanup(db, &lane, "pending", "settled lifecycle barrier")?;
            } else {
                update_cleanup(db, &lane, "held", "assignment, turn, continuation or child-operation hold")?;
            }
        }
    }
    Ok(())
}

fn next(db: &Connection, project: &str) -> store::Result<Option<Lane>> {
    schedule(db, project, None, None)?;
    for lane in lanes(db, project, None, None)? {
        if verified_lane(db,&lane,project,true)? && db.query_row(
            "SELECT json_extract(settings,'$.sidebar_cleanup.state') NOT IN ('archived','policy-held')
              AND json_extract(settings,'$.sidebar_cleanup.retry_at')<=unixepoch()
             FROM assignments WHERE invocation=?1", [&lane.0], |r| r.get::<_,bool>(0),
        )? {
            // Persist the reservation before acquiring the provider writer.
            // Do not overwrite uncertainty left by a prior request.
            let held: bool = db.query_row(
                "SELECT json_extract(settings,'$.sidebar_cleanup.state')='held'
                 FROM assignments WHERE invocation=?1", [&lane.0], |r| r.get(0),
            )?;
            if held {
                update_cleanup(db,&lane,"pending","hold settled; rechecking exact session")?;
            }
            return Ok(Some(lane));
        }
    }
    Ok(None)
}

fn cleanup_error(db: &Connection, lane: &Lane, reason: &str) -> store::Result<()> {
    let uncertain: bool = db.query_row(
        "SELECT coalesce(json_extract(settings,'$.sidebar_cleanup.state')='uncertain',0)
         FROM assignments WHERE invocation=?1", [&lane.0], |r| r.get(0),
    )?;
    update_cleanup(db,lane,if uncertain { "uncertain" } else { "failed" },reason)
}

fn archive(db: &std::sync::Mutex<Connection>, lane: &Lane, project: &str) -> store::Result<()> {
    use std::io::{BufRead, BufReader, Write};
    use std::process::{Command, Stdio};
    let desktop_project: Option<String> = {
        let db = db.lock().unwrap();
        db.query_row(
            "SELECT case when json_extract(settings,'$.worker.mode')='headless' then NULL
              else json_extract(settings,'$.role_thread_project') end FROM assignments WHERE invocation=?1",
            [&lane.0], |r| r.get(0),
        )?
    };
    let python = if cfg!(windows) { "python" } else { "python3" };
    let mut child = Command::new(python)
        .args(["-I", "-c", include_str!("codex_adapter.py"), "--sidebar-cleanup"])
        .env_remove("ASCIN_TOKEN").stdin(Stdio::piped()).stdout(Stdio::piped())
        .spawn()?;
    let result = (|| -> store::Result<()> {
        let mut input = child.stdin.take().ok_or("cleanup stdin")?;
        let mut output = BufReader::new(child.stdout.take().ok_or("cleanup stdout")?);
        writeln!(input, "{}", json!({"session":lane.1,"project":desktop_project}))?;
        input.flush()?;
        let mut line = String::new();
        output.read_line(&mut line)?;
        let reply: serde_json::Value = serde_json::from_str(&line)?;
        let db = db.lock().unwrap();
        // The adapter holds the provider writer here. Recheck assignment and
        // all admitted operations before authorizing the one archive RPC.
        if crate::rollout::paused(&db)? || !lanes(&db,project,None,None)?.contains(lane) || !verified_lane(&db,lane,project,true)? {
            // Preserve a previous unknown archive effect until it has been
            // reconciled; a changed hold is not proof that it did not happen.
            let uncertain: bool = db.query_row(
                "SELECT coalesce(json_extract(settings,'$.sidebar_cleanup.state')='uncertain',0)
                 FROM assignments WHERE invocation=?1", [&lane.0], |r| r.get(0),
            )?;
            if !uncertain {
                update_cleanup(&db,lane,"held","assignment or reuse hold changed")?;
            }
            return Ok(());
        }
        if reply["session"].as_str() != Some(lane.1.as_str()) {
            return Err("cleanup provider returned a different session".into());
        }
        if reply["state"] == "ready" {
            update_cleanup(&db,lane,"uncertain","archive requested; reconcile exact provider state")?;
            writeln!(input, "{}", json!({"archive":lane.1}))?;
            input.flush()?;
            line.clear();
            output.read_line(&mut line)?;
        }
        let reply: serde_json::Value = serde_json::from_str(&line)?;
        if reply["session"].as_str() != Some(lane.1.as_str()) {
            return Err("cleanup provider returned a different session".into());
        }
        match reply["state"].as_str() {
            Some("archived") => update_cleanup(&db,lane,"archived","provider confirmed archival")?,
            Some("held") => {
                let reason = reply["reason"].as_str().unwrap_or("provider hold");
                let state = if reason == "provider policy hold" { "policy-held" } else { "held" };
                update_cleanup(&db,lane,state,reason)?;
            },
            _ => return Err("archive confirmation missing; reconcile on retry".into()),
        }
        Ok(())
    })();
    // Closing the pipe or killing on failure relinquishes the provider writer.
    if result.is_err() { let _ = child.kill(); }
    let _ = child.wait();
    if let Err(error) = result {
        let db = db.lock().unwrap();
        cleanup_error(&db,lane,&error.to_string())?;
    }
    Ok(())
}

pub(crate) fn run(hub: crate::Hub) {
    let Some(project) = cleanup_project() else { return; };
    loop {
        let candidate = {
            let db = hub.db.lock().unwrap();
            if matches!(crate::rollout::paused(&db), Ok(false)) {
                next(&db, &project)
            } else { Ok(None) }
        };
        match candidate {
            Ok(Some(lane)) => {
                if let Err(error) = archive(&hub.db, &lane, &project) {
                    let db = hub.db.lock().unwrap();
                    let _ = cleanup_error(&db,&lane,&error.to_string());
                    eprintln!("sidebar cleanup: {error}");
                }
            }
            Ok(None) => (),
            Err(error) => eprintln!("sidebar cleanup scan: {error}"),
        }
        std::thread::sleep(std::time::Duration::from_secs(5));
    }
}
