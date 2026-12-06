//! Native dispatch for registered project utilities. Execution remains outside Core.
use crate::{
    artifacts, capabilities, git, revisions,
    store::{Result, Work},
};
use rusqlite::{Connection, OptionalExtension};
use serde::Deserialize;
use serde_json::{json, Value};
use std::{
    fs,
    io::{Read, Seek, SeekFrom},
    path::Path,
    process::{Command, Stdio},
    sync::Mutex,
    thread,
    time::Duration,
};

pub const REHEARSE: &str = "case.rehearse.v1";
pub const STATUS: &str = "case.runtime.read.v1";

fn case_scope(db: &Connection, work: &Work, requested: Option<&str>) -> Result<String> {
    let assigned: Option<String> = db.query_row(
        "SELECT coalesce(b.case_id,o.issue) FROM assignment_calls a JOIN occurrences o ON o.id=a.assignment
         LEFT JOIN batch_case_occurrences b ON b.occurrence=o.id WHERE a.invocation=?",
        [&work.id], |r| r.get(0)).optional()?;
    if let Some(case) = assigned {
        if requested.is_some_and(|other| other != case) {
            return Err("case outside assignment".into());
        }
        return Ok(case);
    }
    let case = requested.ok_or("supply a case ID for a direct runtime read")?;
    let exists: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM calls WHERE id=?)",
        [case],
        |r| r.get(0),
    )?;
    if !exists {
        return Err("unknown case".into());
    }
    let job =
        &db.query_row::<String, _, _>("SELECT job FROM calls WHERE id=?", [&work.id], |r| {
            r.get(0)
        })?;
    if !capabilities::accessible(db, job, case)? {
        return Err("case outside job authority".into());
    }
    Ok(case.to_owned())
}

fn status(db: &Connection, work: &Work) -> Result<Value> {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Request {
        case: Option<String>,
    }
    let input: Request = serde_json::from_value(work.input.clone())?;
    let case = case_scope(db, work, input.case.as_deref())?;
    let mut query = db.prepare("SELECT c.id,c.state,json_extract(o.request,'$.role'),
        (SELECT count(*) FROM assignment_calls a WHERE a.assignment=c.id)
        FROM occurrences o JOIN calls c ON c.id=o.id LEFT JOIN batch_case_occurrences b ON b.occurrence=o.id
        WHERE coalesce(b.case_id,o.issue)=? ORDER BY o.rowid DESC LIMIT 16")?;
    let roles = query.query_map([&case], |r| Ok(json!({"assignment":r.get::<_,String>(0)?,
        "state":r.get::<_,String>(1)?,"role":r.get::<_,Option<String>>(2)?,"tool_calls":r.get::<_,u64>(3)?})))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let batch: Option<Value> = db.query_row("SELECT id,stage,detail,
        json_extract(proof,'$.awaiting_utility'),json_extract(proof,'$.source') FROM production_batches
        WHERE json_extract(proof,'$.generation.id')=? ORDER BY rowid DESC LIMIT 1", [&case],
        |r| Ok(json!({"id":r.get::<_,String>(0)?,"stage":r.get::<_,String>(1)?,
            "detail":r.get::<_,String>(2)?.chars().take(512).collect::<String>(),
            "awaiting_utility":r.get::<_,Option<String>>(3)?,"source":r.get::<_,Option<String>>(4)?}))).optional()?;
    let flow: Option<String> = db
        .query_row(
            "SELECT summary FROM compact_flow_status WHERE issue=?",
            [&case],
            |r| r.get(0),
        )
        .optional()?;
    Ok(json!({"case":case,"roles":roles,"batch":batch,
        "flow":flow.map(|text| serde_json::from_str::<Value>(&text)).transpose()?}))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Rehearsal {
    program: Value,
    build: String,
    #[serde(default)]
    arguments: Value,
}

fn rehearse(db: &Mutex<Connection>, state: &Path, work: &Work) -> Result<Value> {
    let input: Rehearsal = serde_json::from_value(work.input.clone())?;
    let (program, artifact, commit) = {
        let guard = db.lock().expect("database lock");
        let program = artifacts::read(&guard, state, &work.id, &input.program)?;
        if program.len() > 65536 {
            return Err("rehearsal program exceeds 64 KiB".into());
        }
        let job = &guard.query_row::<String, _, _>(
            "SELECT job FROM calls WHERE id=?",
            [&work.id],
            |r| r.get(0),
        )?;
        let assignment: Option<String> = guard
            .query_row(
                "SELECT assignment FROM assignment_calls WHERE invocation=?",
                [&work.id],
                |r| r.get(0),
            )
            .optional()?;
        let indexed = assignment
            .map(|id| crate::case_manifest::readable_receipt(&guard, &id, &input.build))
            .transpose()?
            .unwrap_or(false);
        if !capabilities::accessible(&guard, job, &input.build)? && !indexed {
            return Err("build outside job authority".into());
        }
        let (artifact, source): (String, String) = guard.query_row(
            "SELECT coalesce(c.artifact_sha256,json_extract(c.result,'$.manifest.artifact_sha256')),
                    coalesce(json_extract(c.result,'$.manifest.source.commit'),s.commit_id)
             FROM calls c LEFT JOIN call_sources s ON s.id=c.id
             WHERE c.id=? AND c.tool IN ('coordination.preflight-build.v1','coordination.build.v1',
                 'release.publish.v1','release.publish.v2') AND c.state='succeeded' LIMIT 1", [&input.build],
            |r| Ok((r.get(0)?,r.get(1)?)))?;
        (program, artifact, source)
    };
    let binary = state.join("artifacts").join(&artifact);
    artifacts::verified(&binary, &artifact)?;
    let profile = crate::release::runtime_profile()?;
    git::with_checkout(
        &state.join("work"),
        &work.id,
        &work.source,
        &commit,
        |tree| {
            let packet = json!({"source":tree,"commit":commit,"binary":fs::canonicalize(&binary)?,
            "artifact_sha256":artifact,"script":program,"arguments":input.arguments,"profile":profile});
            let mut reply = fs::OpenOptions::new()
                .read(true)
                .write(true)
                .create_new(true)
                .open(tree.join(".git/rehearsal-result.json"))?;
            let mut child = Command::new("/usr/bin/python3")
                .args([
                    "-IB",
                    "-c",
                    concat!(
                        include_str!("container_isolation.py"),
                        "\n",
                        include_str!("release_podman_check.py"),
                        "\n",
                        include_str!("driver.py")
                    ),
                ])
                .env_clear()
                .envs(std::env::vars().filter(|(name, _)| {
                    matches!(
                        name.as_str(),
                        "PATH"
                            | "HOME"
                            | "XDG_RUNTIME_DIR"
                            | "DBUS_SESSION_BUS_ADDRESS"
                            | "USER"
                            | "LOGNAME"
                    )
                }))
                .stdin(Stdio::piped())
                .stdout(Stdio::from(reply.try_clone()?))
                .stderr(Stdio::from(fs::File::create(
                    state.join("logs").join(format!("call-{}.log", work.id)),
                )?))
                .spawn()?;
            serde_json::to_writer(child.stdin.take().ok_or("missing utility stdin")?, &packet)?;
            loop {
                if child.try_wait()?.is_some() {
                    break;
                }
                let active: bool = db.lock().expect("database lock").query_row(
                    "SELECT state='running' FROM calls WHERE id=?",
                    [&work.id],
                    |r| r.get(0),
                )?;
                if !active {
                    // Let the controller's existing finally blocks remove its
                    // exact container and release its image mount.
                    let _ = Command::new("kill")
                        .args(["-TERM", &child.id().to_string()])
                        .status();
                    for _ in 0..30 {
                        if child.try_wait()?.is_some() {
                            break;
                        }
                        thread::sleep(Duration::from_secs(1));
                    }
                    let _ = child.kill();
                    let _ = child.wait();
                    return Err("rehearsal invocation cancelled".into());
                }
                thread::sleep(Duration::from_secs(1));
            }
            if !child.wait()?.success() {
                return Err("registered rehearsal controller failed".into());
            }
            // Podman progress can precede the final bounded utility result.
            reply.seek(SeekFrom::Start(0))?;
            let mut output = Vec::new();
            reply.take(131073).read_to_end(&mut output)?;
            if output.len() > 131072 {
                return Err("rehearsal result exceeds its bound".into());
            }
            let line = output
                .split(|byte| *byte == b'\n')
                .rfind(|line| !line.is_empty())
                .ok_or("missing rehearsal result")?;
            let mut result: Value = serde_json::from_slice(line)?;
            if let Some(error) = result["error"].as_str() {
                return Err(error.to_owned().into());
            }
            result["program"] = input.program.clone();
            result["build"] = input.build.clone().into();
            Ok(result)
        },
    )
}

pub fn run(db: &Mutex<Connection>, state: &Path, work: &Work) -> Result<()> {
    let result = match work.tool.id.as_str() {
        REHEARSE => rehearse(db, state, work)?,
        STATUS => status(&db.lock().expect("database lock"), work)?,
        _ => return Err("unknown project utility".into()),
    };
    revisions::completed(&db.lock().expect("database lock"), &work.id, &result)
}
