use crate::authoring::ToolRequest;
use crate::store::{self, Result, Tool};
use rusqlite::{params, Connection};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::fs::{self, File};
use std::io;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::{mpsc::Receiver, Arc, Mutex};

fn archive(binary: &Path, directory: &Path, id: &str) -> Result<String> {
    let staged = directory.join(format!("call-{id}.tmp"));
    fs::copy(binary, &staged)?;
    let mut file = File::open(&staged)?;
    let mut hash = Sha256::new();
    io::copy(&mut file, &mut hash)?;
    drop(file);
    let digest = format!("{:x}", hash.finalize());
    let artifact = directory.join(&digest);
    if artifact.exists() {
        fs::remove_file(staged)?;
    } else {
        fs::rename(staged, artifact)?;
    }
    Ok(digest)
}

fn execute(
    state: &Path,
    source: &Path,
    id: &str,
    tool: Tool,
    target: PathBuf,
) -> Result<Option<String>> {
    let log = File::create(state.join("logs").join(format!("call-{id}.log")))?;
    let status = Command::new(tool.program)
        .args(tool.args)
        .current_dir(source)
        .env("CARGO_TARGET_DIR", &target)
        .env_remove("ASCIN_TOKEN")
        .stdin(Stdio::null())
        .stdout(log.try_clone()?)
        .stderr(log)
        .status()?;
    if !status.success() {
        return Err(format!("process returned {status}; see logs/call-{id}.log").into());
    }
    match tool.output_binary {
        Some(name) => {
            let binary = target
                .join("release")
                .join(format!("{name}{}", std::env::consts::EXE_SUFFIX));
            Ok(Some(archive(&binary, &state.join("artifacts"), id)?))
        }
        None => Ok(None),
    }
}

fn json_tool(tool: &Tool, worktree: &Path, request: &ToolRequest) -> Result<Value> {
    let program = if tool.program == "@ascin" {
        std::env::current_exe()?
    } else {
        PathBuf::from(&tool.program)
    };
    let mut child = Command::new(program)
        .args(&tool.args)
        .current_dir(worktree)
        .env_remove("ASCIN_TOKEN")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    let written = serde_json::to_writer(child.stdin.take().ok_or("missing tool stdin")?, request);
    let output = child.wait_with_output()?;
    if !output.status.success() {
        return Err(format!(
            "tool failed: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        )
        .into());
    }
    written?;
    Ok(serde_json::from_slice(&output.stdout)?)
}

pub fn run(db: Arc<Mutex<Connection>>, wake: Receiver<()>, state_dir: PathBuf) -> Result<()> {
    loop {
        let next = store::claim(&mut *db.lock().expect("database lock"))?;
        if let Some(work) = next {
            let result = if work.tool.protocol.as_deref() == Some("release.v1") {
                crate::release::run(&db, &state_dir, &work).map(|reply| (None, Some(reply)))
            } else if work.tool.protocol.as_deref() == Some("migration.v1") {
                crate::migration::run(&db, &state_dir, &work).map(|reply| (None, Some(reply)))
            } else {
                execute_worktree(
                    &state_dir,
                    work.source,
                    work.commit,
                    &work.id,
                    work.tool,
                    work.input,
                )
            };
            let (state, detail, digest, reply) = match result {
                Ok((digest, reply)) => ("succeeded", None, digest, reply),
                Err(err) => ("failed", Some(err.to_string()), None, None),
            };
            db.lock().expect("database lock").execute(
                "UPDATE calls SET state=?,detail=?,artifact_sha256=?,result=? WHERE id=?",
                params![state, detail, digest, reply.map(|v| v.to_string()), work.id],
            )?;
        } else if wake.recv().is_err() {
            return Ok(());
        }
    }
}

fn execute_worktree(
    state_dir: &Path,
    source: PathBuf,
    commit: Option<String>,
    id: &str,
    tool: Tool,
    input: Value,
) -> Result<(Option<String>, Option<Value>)> {
    let target = state_dir.join("build");
    match commit {
        Some(oid) => {
            crate::git::with_checkout(&state_dir.join("checkouts"), id, &source, &oid, |path| {
                match tool.protocol.as_deref() {
                    Some("json-stdio.v1") => {
                        let reply = json_tool(
                            &tool,
                            path,
                            &ToolRequest {
                                repository: source.clone(),
                                commit: oid.clone(),
                                input,
                            },
                        )?;
                        Ok((None, Some(reply)))
                    }
                    Some(_) => Err("unsupported invocation protocol".into()),
                    None => execute(state_dir, path, id, tool, target.join(&oid))
                        .map(|digest| (digest, None)),
                }
            })
        }
        None if tool.protocol.is_some() => Err("source tool requires a pinned job".into()),
        None => execute(state_dir, &source, id, tool, target).map(|digest| (digest, None)),
    }
}
