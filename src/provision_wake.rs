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
      closed.job IS NOT NULL closed, e.issue IS NOT NULL accepted,
      CASE
        WHEN o.role='production-acceptor.flow.v1'
          THEN json_extract(o.instructions,'$.production.batch')
        WHEN o.role IN ('batch-implementer.flow.v1','batch-implementer.flow.v2','batch-reviewer.flow.v1','batch-migrator.flow.v1','batch-migrator.flow.v2',
                        'batch-test-acceptor.flow.v1','batch-test-deployer.flow.v1','batch-installer.flow.v1')
          THEN json_extract(o.instructions,'$.batch')
        WHEN parent.role='production-acceptor.flow.v1'
          THEN json_extract(parent.instructions,'$.production.batch')
      END batch
    FROM assignments a JOIN context o ON o.id=a.invocation
    LEFT JOIN context parent ON parent.id=o.parent
    JOIN calls c ON c.id=a.invocation JOIN calls origin ON origin.id=o.issue
    LEFT JOIN cancelled_jobs closed ON closed.job=origin.job
    LEFT JOIN production_eligibility e ON e.issue=o.issue
    WHERE a.session IS NOT NULL AND json_extract(a.settings,'$.role_thread_project')=?1
       AND json_extract(a.settings,'$.role_thread_naming')='underscore'
)
SELECT l.invocation,l.session,coalesce(json_extract(b.request,'$.batch_job'),l.job),l.batch
FROM lanes l LEFT JOIN production_batches b ON b.id=l.batch
LEFT JOIN cancelled_jobs batch_closed ON batch_closed.job=json_extract(b.request,'$.batch_job')
WHERE ((l.invocation=?6 AND l.desktop_opened=1)
  OR (?6 IS NULL
      AND ((l.batch IS NULL AND (l.closed OR l.accepted))
        OR (json_type(b.request,'$.batch_job')='text' AND
           (b.stage IN ('accepted','recovered') OR (b.stage='rejected' AND batch_closed.job IS NOT NULL))))
      AND coalesce(json_extract(b.request,'$.batch_job'),l.job)=?4 AND (?5 IS NULL OR l.batch=?5)))
  AND (l.state IN ('succeeded','failed','cancelled','expired')
    OR ((l.closed OR l.invocation=?6) AND l.state='allowance-paused'))
  AND NOT EXISTS (SELECT 1 FROM assignment_calls ac JOIN calls c ON c.id=ac.invocation
    WHERE ac.assignment=l.invocation AND c.state IN
       ('queued','running','waiting','handoff','remote-queued','remote-running','interrupted'))
  AND NOT EXISTS (SELECT 1 FROM assignments newer JOIN calls c ON c.id=newer.invocation
    WHERE (newer.rowid>l.seq AND newer.session=l.session)
      OR (newer.invocation<>l.invocation AND json_extract(newer.settings,'$.role_thread_reuse')=l.session
        AND c.state IN ('queued','running','waiting','handoff','interrupted','allowance-paused')))
  AND NOT EXISTS (SELECT 1 FROM calls sent,json_each(sent.input,'$.assignments') member
    WHERE sent.job=?2 AND sent.tool=?3 AND member.value=l.invocation)
ORDER BY l.invocation";

fn queue(
    db: &Connection,
    project: &str,
    case: Option<&str>,
    batch: Option<&str>,
    first_open: Option<&str>,
) -> store::Result<()> {
    let rows = {
        let mut query = db.prepare(LANES)?;
        let rows = query
            .query_map(
                params![project.trim(), JOB, TOOL, case, batch, first_open],
                |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
            )?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        rows
    };
    if rows.is_empty() {
        return Ok(());
    }
    let (assignments, threads): (Vec<_>, Vec<_>) = rows.into_iter().unzip();
    let digest = format!("{:x}", Sha256::digest(serde_json::to_vec(&assignments)?));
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
) {
    let result = (|| -> store::Result<()> {
        db.execute_batch("SAVEPOINT queue_lane_wake")?;
        if let Err(error) = queue(db, project, case, batch, first_open) {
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
    if let Some(project) = project() {
        enqueue(db, &project, Some(case), batch, None);
    }
}

pub(crate) fn assignment_case(db: &Connection, issue: &str) {
    if project().is_none() {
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
    let Some(project) = project() else {
        return;
    };
    enqueue(db, &project, None, None, Some(assignment));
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
