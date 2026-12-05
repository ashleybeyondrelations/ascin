//! Durable worker claims and recovery checkpoints in each assignment's settings.
use crate::store::Result;
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

pub(crate) const RETRY_SECONDS: i64 = 15;
const RECOVERY_SECONDS: i64 = 45;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Stop {
    WriterBusy,
    Archived,
    Missing,
    Disconnected,
    Policy,
    Unknown,
}

pub(crate) fn active(db: &Connection, id: &str, attempt: u64) -> Result<bool> {
    Ok(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM assignments a JOIN calls c ON c.id=a.invocation
         LEFT JOIN occurrences o ON o.id=a.invocation JOIN calls origin ON origin.id=coalesce(o.issue,c.id)
         WHERE c.id=?1 AND c.state='running' AND json_extract(a.settings,'$.worker.attempt')=?2
         AND NOT EXISTS(SELECT 1 FROM cancelled_jobs WHERE job IN (c.job,origin.job))
         AND NOT EXISTS(SELECT 1 FROM call_lifetimes WHERE invocation IN (c.id,origin.id) AND cancel_requested))",
        params![id, attempt], |r| r.get(0),
    )?)
}

pub(crate) fn headless_session(db: &Connection, id: &str, scope: &str) -> Result<Option<String>> {
    Ok(db.query_row(
        "SELECT a.session FROM assignments a JOIN occurrences o ON o.id=a.invocation
         JOIN occurrences current ON current.id=?1 AND current.issue=o.issue
         JOIN calls c ON c.id=a.invocation
         WHERE a.invocation<>?1 AND c.state='succeeded' AND a.session IS NOT NULL
           AND json_extract(a.settings,'$.worker.mode')='headless'
           AND NOT (json_extract(a.settings,'$.sidebar_cleanup.session') IS a.session
               AND coalesce(json_extract(a.settings,'$.sidebar_cleanup.state'),'')<>'held')
           AND json_extract(a.settings,'$.worker.scope')=?2
           AND json_extract(a.settings,'$.worker.phase')='settled'
           AND json_type(a.settings,'$.worker.outcome') IS NULL
           AND NOT EXISTS(SELECT 1 FROM assignments other JOIN calls n ON n.id=other.invocation
             WHERE other.invocation NOT IN (a.invocation,?1) AND (
                (other.rowid>a.rowid AND other.session=a.session)
                OR json_extract(other.settings,'$.worker.retired_session')=a.session
                OR (n.state IN ('queued','running','allowance-paused','waiting','handoff','interrupted')
                    AND (other.session=a.session OR json_extract(other.settings,'$.worker.reuse')=a.session))))
         ORDER BY a.rowid DESC LIMIT 1",
        params![id,scope], |r| r.get(0),
    ).optional()?)
}

pub(crate) fn begin(db: &Connection, id: &str, settings: &mut Value) -> Result<u64> {
    if settings["worker"].is_null() {
        settings["worker"] = json!({});
    }
    let attempt = settings["worker"]["attempt"].as_u64().unwrap_or(0) + 1;
    settings["worker"]["attempt"] = json!(attempt);
    if settings["worker"]["mode"] == "headless" && settings["worker"]["phase"].is_null() {
        settings["worker"]["phase"] = json!("ready");
    }
    db.execute(
        "UPDATE assignments SET settings=?2 WHERE invocation=?1",
        params![id, settings.to_string()],
    )?;
    Ok(attempt)
}

pub(crate) fn change(db: &Connection, id: &str, patch: Value) -> Result<()> {
    db.execute(
        "UPDATE assignments SET settings=json_set(settings,'$.worker',
            json_patch(coalesce(json_extract(settings,'$.worker'),'{}'),json(?2))) WHERE invocation=?1",
        params![id,patch.to_string()],
    )?;
    Ok(())
}

pub(crate) fn safe_checkpoint(db: &Connection, id: &str) -> Result<bool> {
    // Artifacts and source checks remain in the occurrence. An operation with
    // a live, uncertain or non-replayable effect needs reconciliation instead.
    let ordinary_safe: bool = db.query_row(
        "SELECT NOT EXISTS(SELECT 1 FROM assignment_calls a JOIN calls c ON c.id=a.invocation
         WHERE a.assignment=?1 AND c.tool<>'case.record.update.v1' AND (
            c.state NOT IN ('succeeded','failed','cancelled','expired')
            OR c.tool NOT IN ('source.read.v1','source.query.v1','artifact.read.v1','artifact.put.v1',
                'case.check.v1','receipt.inspect.v1','scratch.read.v1','case.report.v1',
                'case.record.read.v1','case.assignment-context.read.v1')))",
        [id], |r| r.get(0),
    )?;
    if !ordinary_safe {
        return Ok(false);
    }
    let mut updates=db.prepare("SELECT c.id,c.state FROM assignment_calls a JOIN calls c ON c.id=a.invocation WHERE a.assignment=? AND c.tool='case.record.update.v1'")?;
    for update in updates.query_map([id], |r| {
        Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
    })? {
        let (call, state) = update?;
        if state != "succeeded" || !settled_record_update(db, id, &call)? {
            return Ok(false);
        }
    }
    Ok(true)
}

/// A conditional write is replayable only with its exact immutable outcome already retained.
fn settled_record_update(db: &Connection, assignment: &str, call: &str) -> Result<bool> {
    use sha2::{Digest, Sha256};
    let (input,result,case):(String,String,String)=db.query_row(
        "SELECT c.input,c.result,COALESCE((SELECT case_id FROM batch_case_occurrences WHERE occurrence=o.id),o.issue)
         FROM calls c JOIN assignment_calls ac ON ac.invocation=c.id JOIN occurrences o ON o.id=ac.assignment
         WHERE c.id=?1 AND ac.assignment=?2",params![call,assignment],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?)))?;
    let (Ok(input), Ok(result)) = (
        serde_json::from_str::<Value>(&input),
        serde_json::from_str::<Value>(&result),
    ) else {
        return Ok(false);
    };
    let Some(section) = input["section"].as_str() else {
        return Ok(false);
    };
    let Some(expected) = input["expected_revision"].as_u64() else {
        return Ok(false);
    };
    if result["case"] != case || result["section"] != section {
        return Ok(false);
    };
    if result["conflict"] == true {
        let Some(current) = result["current_revision"].as_u64() else {
            return Ok(false);
        };
        if current == expected || result["expected_revision"] != expected {
            return Ok(false);
        };
        let has_write: bool = db.query_row(
            "SELECT EXISTS(SELECT 1 FROM case_record_revisions WHERE receipt=?)",
            [call],
            |r| r.get(0),
        )?;
        return Ok(!has_write
            && (current == 0
                || crate::case_records::read(db, &case, section, Some(current))?.is_some()));
    }
    let Some(next) = expected.checked_add(1) else {
        return Ok(false);
    };
    let Some(record) = crate::case_records::read(db, &case, section, Some(next))? else {
        return Ok(false);
    };
    Ok(result["revision"] == next
        && result["receipt"] == call
        && record["receipt"] == call
        && record["writer"] == assignment
        && record["occurrence"] == assignment
        && record["content"] == input["content"]
        && result["sha256"]
            == format!(
                "{:x}",
                Sha256::digest(input["content"].to_string().as_bytes())
            ))
}

pub(crate) fn checkpoint(db: &Connection, id: &str) -> Result<Value> {
    let mut statement = db.prepare(
        "SELECT c.id,c.tool,c.state FROM assignment_calls a JOIN calls c ON c.id=a.invocation
         WHERE a.assignment=?1 AND c.state IN ('succeeded','failed')
         ORDER BY CASE c.tool WHEN 'artifact.put.v1' THEN 0 WHEN 'case.check.v1' THEN 0
                    WHEN 'case.report.v1' THEN 0 ELSE 1 END, c.rowid DESC LIMIT 32",
    )?;
    let rows = statement
        .query_map([id], |row| {
            Ok(
                json!({"id":row.get::<_,String>(0)?,"tool":row.get::<_,String>(1)?,
                  "state":row.get::<_,String>(2)?}),
            )
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(json!(rows))
}

pub(crate) fn completion(db: &Connection, id: &str, tool: &str) -> Result<Option<Value>> {
    if tool != "case.report.v1" || !safe_checkpoint(db, id)? {
        return Ok(None);
    }
    Ok(db
        .query_row(
            "SELECT json_object('invocation',r.id) FROM occurrences o JOIN calls r ON r.id=o.report
            WHERE o.id=?1 AND r.tool=?2 AND r.state='succeeded'",
            params![id, tool],
            |r| r.get::<_, String>(0),
        )
        .optional()?
        .map(|raw| serde_json::from_str(&raw))
        .transpose()?)
}

pub(crate) fn bounded_retry(db: &Connection, id: &str, detail: &str) -> Result<bool> {
    let now: i64 = db.query_row("SELECT unixepoch()", [], |r| r.get(0))?;
    let deadline: Option<i64> = db.query_row(
        "SELECT json_extract(settings,'$.worker.retry_deadline') FROM assignments WHERE invocation=?",
        [id], |r| r.get(0),
    )?;
    let deadline = deadline.unwrap_or(now + RECOVERY_SECONDS);
    if now >= deadline {
        return Ok(false);
    }
    change(db, id, json!({"retry_deadline":deadline}))?;
    db.execute(
        "UPDATE assignments SET settings=json_set(settings,'$.role_thread_retry_at',?2)
                  WHERE invocation=?1",
        params![id, (now + RETRY_SECONDS).min(deadline)],
    )?;
    db.execute(
        "UPDATE calls SET state='queued',detail=?2 WHERE id=?1",
        params![id, detail],
    )?;
    Ok(true)
}

/// A refused pre-turn reservation can be discarded without touching its busy writer.
pub(crate) fn fresh_thread_after_contention(db: &Connection, id: &str) -> Result<bool> {
    let changed = db.execute(
        "UPDATE assignments SET settings=json_remove(
             json_set(settings,'$.worker.fresh_thread',json('true')),
             '$.worker.retry_deadline','$.worker.reuse','$.role_thread_number',
             '$.role_thread_reuse','$.role_thread_same_case','$.role_thread_retry_at')
         WHERE invocation=?1 AND session IS NULL
           AND json_extract(settings,'$.worker.retry_deadline') <= unixepoch()
           AND coalesce(json_extract(settings,'$.worker.phase'),'ready')='ready'
           AND json_extract(settings,'$.worker.turn') IS NULL
           AND json_extract(settings,'$.worker.outcome') IS NULL
           AND coalesce(json_extract(settings,'$.worker.reconcile'),0)=0
           AND coalesce(json_extract(settings,'$.worker.fresh_thread'),0)=0
           AND NOT EXISTS(SELECT 1 FROM assignment_calls WHERE assignment=?1)
           AND NOT EXISTS(SELECT 1 FROM recoverable_sessions WHERE assignment=?1)",
        [id],
    )?;
    if changed == 1 {
        db.execute("UPDATE calls SET state='queued',detail='Opening a fresh worker after writer contention'
                    WHERE id=?", [id])?;
    }
    Ok(changed == 1)
}

pub(crate) fn replace(db: &Connection, id: &str, kind: Stop) -> Result<bool> {
    if !matches!(kind, Stop::Missing | Stop::Archived | Stop::Disconnected | Stop::WriterBusy)
        || !safe_checkpoint(db, id)?
    {
        return Ok(false);
    }
    let row: (Option<String>, Value) = db.query_row(
        "SELECT session,settings FROM assignments WHERE invocation=?",
        [id],
        |r| {
            Ok((
                r.get(0)?,
                serde_json::from_str::<Value>(&r.get::<_, String>(1)?)
                    .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?,
            ))
        },
    )?;
    let (session, settings) = row;
    let retired = session
        .as_deref()
        .or(settings["worker"]["reuse"].as_str())
        .or(settings["role_thread_reuse"].as_str());
    if !matches!(
        settings["worker"]["phase"].as_str(),
        None | Some("ready" | "settled")
    ) || settings["worker"]["replaced"] == true
        || settings["worker"]["outcome"]["kind"] == "policy"
        || (kind == Stop::Archived && settings["worker"]["mode"] != "headless")
    {
        return Ok(false);
    }
    let locked_continuation = kind == Stop::WriterBusy;
    if locked_continuation {
        let worker = &settings["worker"];
        let now: i64 = db.query_row("SELECT unixepoch()", [], |r| r.get(0))?;
        if session.is_none()
            || worker["phase"] != "settled"
            || worker["turn"].as_str().is_none()
            || !matches!(worker["turn_status"].as_str(), Some("completed" | "interrupted" | "failed"))
            || worker["reconcile"] == true
            || !worker["outcome"].is_null()
            || !worker["retry_deadline"].as_i64().is_some_and(|deadline| deadline <= now)
            || !db.query_row(
                "SELECT EXISTS(SELECT 1 FROM occurrences WHERE id=?1 AND report IS NULL)
                   AND NOT EXISTS(SELECT 1 FROM recoverable_sessions WHERE assignment=?1)",
                [id], |r| r.get::<_, bool>(0),
            )?
        {
            return Ok(false);
        }
    }
    change(
        db,
        id,
        json!({"replaced":true,"retired_session":retired,"reuse":null,"turn":null,
                       "phase":"ready","reconcile":null,"retry_deadline":null,
                       "previous_failure":settings["worker"]["outcome"],
                       "fresh_thread":locked_continuation || settings["worker"]["fresh_thread"] == true}),
    )?;
    db.execute("UPDATE assignments SET session=NULL,settings=json_remove(settings,
        '$.role_thread_reuse','$.role_thread_number','$.role_thread_project','$.role_thread_scope',
        '$.role_thread_naming','$.role_thread_root','$.role_thread_same_case','$.role_thread_retry_at',
        '$.role_thread_initial_reset','$.role_thread_desktop_opened') WHERE invocation=?1", [id])?;
    db.execute("UPDATE calls SET state='queued',detail='Continuing from retained case receipts on a replacement worker'
        WHERE id=?", [id])?;
    Ok(true)
}

pub(crate) fn recover_after_restart(db: &Connection) -> Result<()> {
    db.execute(
        "UPDATE calls SET state='failed',detail='Provider policy stop recorded before the restart'
         WHERE state='running' AND id IN (SELECT invocation FROM assignments
             WHERE json_extract(settings,'$.worker.outcome.kind')='policy')",
        [],
    )?;
    // A ready claim has no admitted turn. If it already reserved a session,
    // reopen that exact session before starting the first turn.
    db.execute(
        "UPDATE assignments SET settings=CASE WHEN session IS NULL THEN settings
                  ELSE json_set(settings,'$.worker.reuse',session) END, session=NULL
         WHERE json_extract(settings,'$.worker.mode')='headless'
           AND json_extract(settings,'$.worker.phase')='ready'
           AND invocation IN (SELECT id FROM calls WHERE state='running')
           AND NOT EXISTS(SELECT 1 FROM recoverable_sessions WHERE assignment=assignments.invocation)", [],
    )?;
    db.execute(
        "UPDATE calls SET state='queued',detail='Resuming worker preparation before turn start'
         WHERE state='running' AND id IN (SELECT invocation FROM assignments
            WHERE json_extract(settings,'$.worker.mode')='headless'
              AND json_extract(settings,'$.worker.phase')='ready')
           AND NOT EXISTS(SELECT 1 FROM recoverable_sessions WHERE assignment=calls.id)",
        [],
    )?;
    db.execute(
        "UPDATE assignments SET settings=json_set(settings,'$.worker.reconcile',json('true'))
         WHERE json_extract(settings,'$.worker.mode') IN ('headless','desktop')
           AND json_extract(settings,'$.worker.phase') IN ('starting','active','settled')
           AND invocation IN (SELECT id FROM calls WHERE state='running')
           AND NOT EXISTS(SELECT 1 FROM recoverable_sessions WHERE assignment=assignments.invocation)", [],
    )?;
    db.execute(
        "UPDATE calls SET state='queued',detail='Reconciling the previous worker after restart'
         WHERE state='running' AND id IN (SELECT invocation FROM assignments
            WHERE json_extract(settings,'$.worker.reconcile')=1)",
        [],
    )?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fixture() -> Connection {
        let db = Connection::open_in_memory().unwrap();
        db.execute_batch(
            "CREATE TABLE assignments(invocation TEXT PRIMARY KEY,settings TEXT,session TEXT);
             CREATE TABLE calls(id TEXT PRIMARY KEY,state TEXT,detail TEXT,job TEXT,tool TEXT);
             CREATE TABLE occurrences(id TEXT PRIMARY KEY,issue TEXT,report TEXT);
             CREATE TABLE cancelled_jobs(job TEXT PRIMARY KEY);
             CREATE TABLE call_lifetimes(invocation TEXT PRIMARY KEY,cancel_requested INTEGER);
             CREATE TABLE assignment_calls(invocation TEXT PRIMARY KEY,assignment TEXT);
             CREATE TABLE recoverable_sessions(assignment TEXT PRIMARY KEY);
             INSERT INTO calls VALUES('worker','running',NULL,'job','assignment');
             INSERT INTO calls VALUES('issue','succeeded',NULL,'job','case');
             INSERT INTO occurrences VALUES('worker','issue',NULL);",
        )
        .unwrap();
        db
    }

    fn save_worker(db: &Connection, phase: &str, outcome: Value) {
        let settings =
            json!({"worker":{"mode":"headless","phase":phase,"attempt":1,"outcome":outcome}});
        db.execute(
            "INSERT INTO assignments VALUES('worker',?,'old-thread')",
            [settings.to_string()],
        )
        .unwrap();
    }

    fn state(db: &Connection) -> (String, Value) {
        db.query_row(
            "SELECT c.state,a.settings FROM calls c JOIN assignments a ON a.invocation=c.id",
            [],
            |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
        )
        .map(|(state, settings)| {
            (
                state,
                serde_json::from_str::<Value>(&settings).unwrap()["worker"].clone(),
            )
        })
        .unwrap()
    }

    #[test]
    fn durable_record_reads_and_proven_writes_allow_fenced_replacement() {
        let db = fixture();
        save_worker(&db, "settled", Value::Null);
        db.execute_batch("ALTER TABLE calls ADD COLUMN input TEXT; ALTER TABLE calls ADD COLUMN result TEXT;
            CREATE TABLE batch_case_occurrences(occurrence TEXT,case_id TEXT);
            CREATE TABLE case_record_revisions(case_id TEXT,section TEXT,revision INTEGER,content TEXT,writer TEXT,occurrence TEXT,source_pin TEXT,receipt TEXT);
            INSERT INTO calls(id,state,job,tool) VALUES('read','succeeded','job','case.record.read.v1');
            INSERT INTO assignment_calls VALUES('read','worker');").unwrap();
        assert!(safe_checkpoint(&db, "worker").unwrap());
        db.execute("UPDATE calls SET state='running' WHERE id='read'", [])
            .unwrap();
        assert!(!safe_checkpoint(&db, "worker").unwrap());
        db.execute("UPDATE calls SET state='succeeded' WHERE id='read'", [])
            .unwrap();
        let section = "draft/tester.flow.v1/note";
        let input = json!({"section":section,"expected_revision":0,"content":{"text":"retained"}});
        db.execute("INSERT INTO calls(id,state,job,tool,input,result) VALUES('write','succeeded','job','case.record.update.v1',?,'{}')",[input.to_string()]).unwrap();
        db.execute("INSERT INTO assignment_calls VALUES('write','worker')", [])
            .unwrap();
        assert!(!safe_checkpoint(&db, "worker").unwrap()); // A success label alone is insufficient.
        let result = crate::case_records::put_validated(
            &db,
            "issue",
            section,
            0,
            &input["content"],
            "worker",
            Some("worker"),
            "pin",
            "write",
        )
        .unwrap();
        db.execute(
            "UPDATE calls SET result=? WHERE id='write'",
            [result.to_string()],
        )
        .unwrap();
        assert!(safe_checkpoint(&db, "worker").unwrap());
        let conflict = crate::case_records::put_validated(
            &db,
            "issue",
            section,
            0,
            &json!({"text":"lost"}),
            "worker",
            Some("worker"),
            "pin",
            "conflict",
        )
        .unwrap();
        db.execute("INSERT INTO calls(id,state,job,tool,input,result) VALUES('conflict','succeeded','job','case.record.update.v1',?,?)",params![input.to_string(),conflict.to_string()]).unwrap();
        db.execute(
            "INSERT INTO assignment_calls VALUES('conflict','worker')",
            [],
        )
        .unwrap();
        assert!(safe_checkpoint(&db, "worker").unwrap());
        db.execute(
            "UPDATE calls SET result=json_set(result,'$.current_revision',99) WHERE id='conflict'",
            [],
        )
        .unwrap();
        assert!(!safe_checkpoint(&db, "worker").unwrap());
        db.execute(
            "UPDATE calls SET result=? WHERE id='conflict'",
            [conflict.to_string()],
        )
        .unwrap();
        assert!(replace(&db, "worker", Stop::Missing).unwrap());
        assert!(!active(&db, "worker", 1).unwrap());
        let (_, worker) = state(&db);
        let mut settings = json!({"worker":worker});
        assert_eq!(begin(&db, "worker", &mut settings).unwrap(), 2);
        db.execute("UPDATE calls SET state='running' WHERE id='worker'", [])
            .unwrap();
        assert!(!active(&db, "worker", 1).unwrap());
        assert!(active(&db, "worker", 2).unwrap());
        assert_eq!(
            crate::case_records::read(&db, "issue", section, Some(1))
                .unwrap()
                .unwrap()["content"],
            input["content"]
        );
        assert_eq!(
            checkpoint(&db, "worker").unwrap().as_array().unwrap().len(),
            3
        );
    }

    #[test]
    fn headless_reuse_respects_an_older_claim_and_the_case_boundary() -> Result<()> {
        let db = fixture();
        db.execute_batch(
            "INSERT INTO calls VALUES
                ('reserved','running',NULL,'job','assignment'),
                ('settled','succeeded',NULL,'job','assignment'),
                ('other-case','succeeded',NULL,'other','case'),
                ('other','queued',NULL,'other','assignment');
             INSERT INTO occurrences VALUES
                ('reserved','issue',NULL), ('settled','issue',NULL), ('other','other-case',NULL);
             INSERT INTO assignments VALUES
                ('reserved','{\"worker\":{\"reuse\":\"thread\"}}',NULL),
                ('settled','{\"worker\":{\"mode\":\"headless\",\"phase\":\"settled\",\"scope\":\"scope\"}}','thread');",
        )?;
        assert_eq!(headless_session(&db, "worker", "scope")?, None);
        db.execute("UPDATE calls SET state='failed' WHERE id='reserved'", [])?;
        assert_eq!(headless_session(&db, "worker", "scope")?.as_deref(), Some("thread"));
        assert_eq!(headless_session(&db, "other", "scope")?, None);
        Ok(())
    }

    #[test]
    fn restart_preserves_policy_and_never_replays_unacknowledged_start() {
        let policy = fixture();
        save_worker(&policy, "active", json!({"kind":"policy"}));
        recover_after_restart(&policy).unwrap();
        assert_eq!(state(&policy).0, "failed");
        assert_eq!(state(&policy).1["outcome"]["kind"], "policy");
        assert!(!replace(&policy, "worker", Stop::Missing).unwrap());

        let lost_reply = fixture();
        save_worker(&lost_reply, "starting", Value::Null);
        recover_after_restart(&lost_reply).unwrap();
        assert_eq!(state(&lost_reply).0, "queued");
        assert_eq!(state(&lost_reply).1["reconcile"], true);
        assert!(!replace(&lost_reply, "worker", Stop::Disconnected).unwrap());

        let ready = fixture();
        save_worker(&ready, "ready", Value::Null);
        recover_after_restart(&ready).unwrap();
        assert_eq!(state(&ready).0, "queued");
        assert_eq!(state(&ready).1["reuse"], "old-thread");
        assert!(state(&ready).1["reconcile"].is_null());
    }

    #[test]
    fn replacement_requires_reconciled_effects_and_fences_old_claims() {
        let db = fixture();
        save_worker(&db, "settled", json!({"kind":"missing"}));
        assert!(active(&db, "worker", 1).unwrap());
        db.execute_batch(
            "INSERT INTO calls VALUES('effect','running',NULL,'job','artifact.put.v1');
             INSERT INTO assignment_calls VALUES('effect','worker');",
        )
        .unwrap();
        assert!(!replace(&db, "worker", Stop::Missing).unwrap());
        db.execute("UPDATE calls SET state='succeeded' WHERE id='effect'", [])
            .unwrap();
        assert!(replace(&db, "worker", Stop::Missing).unwrap());
        assert_eq!(state(&db).1["retired_session"], "old-thread");
        assert!(!active(&db, "worker", 1).unwrap());

        let saved = state(&db).1;
        let mut settings = json!({"worker":saved});
        assert_eq!(begin(&db, "worker", &mut settings).unwrap(), 2);
        db.execute("UPDATE calls SET state='running' WHERE id='worker'", [])
            .unwrap();
        assert!(!active(&db, "worker", 1).unwrap());
        assert!(active(&db, "worker", 2).unwrap());
        assert!(!replace(&db, "worker", Stop::Missing).unwrap());
    }

    #[test]
    fn busy_writer_recovery_only_reassigns_a_pristine_worker_after_timeout() {
        let db = fixture();
        db.execute_batch("INSERT INTO assignments VALUES('worker',
              json_object('role_thread_reuse','occupied','role_thread_number',9,
                'worker',json_object('mode','desktop','attempt',4,'retry_deadline',unixepoch()+45)),NULL)").unwrap();
        assert!(!fresh_thread_after_contention(&db, "worker").unwrap());
        db.execute("UPDATE assignments SET settings=json_set(settings,'$.worker.retry_deadline',unixepoch()-1)", []).unwrap();
        let ready: String = db.query_row("SELECT settings FROM assignments", [], |r| r.get(0)).unwrap();
        for patch in [
            json!({"phase":"starting"}), json!({"phase":"active"}), json!({"phase":"settled"}),
            json!({"reconcile":true}), json!({"outcome":{"kind":"policy"}}), json!({"turn":"claimed"}),
        ] {
            db.execute("UPDATE assignments SET settings=?", [&ready]).unwrap();
            change(&db, "worker", patch).unwrap();
            assert!(!fresh_thread_after_contention(&db, "worker").unwrap());
        }
        db.execute("UPDATE assignments SET settings=?,session='occupied'", [&ready]).unwrap();
        assert!(!fresh_thread_after_contention(&db, "worker").unwrap());
        db.execute_batch("UPDATE assignments SET session=NULL;
            INSERT INTO assignment_calls VALUES('prior-effect','worker')").unwrap();
        assert!(!fresh_thread_after_contention(&db, "worker").unwrap());
        db.execute_batch("DELETE FROM assignment_calls; INSERT INTO recoverable_sessions VALUES('worker')").unwrap();
        assert!(!fresh_thread_after_contention(&db, "worker").unwrap());
        db.execute_batch("DELETE FROM recoverable_sessions").unwrap();
        assert!(fresh_thread_after_contention(&db, "worker").unwrap());
        assert!(!fresh_thread_after_contention(&db, "worker").unwrap());
        let (status, worker) = state(&db);
        assert_eq!(status, "queued");
        assert_eq!(worker["fresh_thread"], true);
        let saved: String = db.query_row("SELECT settings FROM assignments", [], |r| r.get(0)).unwrap();
        let saved: Value = serde_json::from_str(&saved).unwrap();
        assert!(saved["role_thread_number"].is_null() && saved["role_thread_reuse"].is_null());
    }

    #[test]
    fn locked_continuation_replaces_one_settled_worker_with_its_saved_receipts() {
        let db = fixture();
        save_worker(&db, "settled", Value::Null);
        change(&db, "worker", json!({"mode":"desktop","turn":"old-turn","turn_status":"interrupted"})).unwrap();
        assert!(!replace(&db, "worker", Stop::WriterBusy).unwrap());
        db.execute_batch("UPDATE assignments SET settings=json_set(settings,'$.worker.retry_deadline',unixepoch()-1);
             INSERT INTO calls VALUES('patch','succeeded',NULL,'job','artifact.put.v1');
             INSERT INTO calls VALUES('check','running',NULL,'job','case.check.v1');
             INSERT INTO assignment_calls VALUES('patch','worker'),('check','worker');").unwrap();
        assert!(!replace(&db, "worker", Stop::WriterBusy).unwrap());
        db.execute("UPDATE calls SET state='succeeded' WHERE id='check'", []).unwrap();
        for guard in [json!({"phase":"active"}), json!({"reconcile":true}),
                      json!({"outcome":{"kind":"policy"}}), json!({"outcome":{"kind":"unknown"}})] {
            change(&db, "worker", guard).unwrap();
            assert!(!replace(&db, "worker", Stop::WriterBusy).unwrap());
            change(&db, "worker", json!({"phase":"settled","reconcile":null,"outcome":null})).unwrap();
        }
        assert!(replace(&db, "worker", Stop::WriterBusy).unwrap());
        assert!(!active(&db, "worker", 1).unwrap());
        let (queued, worker) = state(&db);
        assert_eq!(queued, "queued");
        assert_eq!(worker["fresh_thread"], true);
        assert_eq!(worker["retired_session"], "old-thread");
        recover_after_restart(&db).unwrap();
        let mut settings = json!({"worker":worker});
        assert_eq!(begin(&db, "worker", &mut settings).unwrap(), 2);
        db.execute("UPDATE calls SET state='running' WHERE id='worker'", []).unwrap();
        assert!(!active(&db, "worker", 1).unwrap());
        assert!(active(&db, "worker", 2).unwrap());
        assert_eq!(checkpoint(&db, "worker").unwrap(), json!([
            {"id":"check","tool":"case.check.v1","state":"succeeded"},
            {"id":"patch","tool":"artifact.put.v1","state":"succeeded"}
        ]));
        assert!(!replace(&db, "worker", Stop::WriterBusy).unwrap());
        assert!(!fresh_thread_after_contention(&db, "worker").unwrap());
    }

    #[test]
    fn writer_timeout_is_persisted_across_polls() {
        let db = fixture();
        save_worker(&db, "settled", Value::Null);
        assert!(bounded_retry(&db, "worker", "Writer busy").unwrap());
        let first = state(&db).1["retry_deadline"].clone();
        assert!(first.is_number());
        assert!(bounded_retry(&db, "worker", "Writer busy").unwrap());
        assert_eq!(state(&db).1["retry_deadline"], first);
        db.execute(
            "UPDATE assignments SET settings=json_set(settings,'$.worker.retry_deadline',unixepoch()-1)",
            [],
        ).unwrap();
        assert!(!bounded_retry(&db, "worker", "Writer busy").unwrap());
    }
}
