use crate::store::{self, Result, Tool};
use rusqlite::{params, Connection};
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

pub fn run(db: Arc<Mutex<Connection>>, wake: Receiver<()>, state_dir: PathBuf) -> Result<()> {
    loop {
        let next = store::claim(&mut *db.lock().expect("database lock"))?;
        if let Some(store::Work {
            id,
            tool,
            source,
            commit,
        }) = next
        {
            let target = state_dir.join("build");
            let result = match commit {
                Some(oid) => crate::git::with_checkout(
                    &state_dir.join("checkouts"),
                    &id,
                    &source,
                    &oid,
                    |path| execute(&state_dir, path, &id, tool, target.join(&oid)),
                ),
                None => execute(&state_dir, &source, &id, tool, target),
            };
            let (state, detail, digest) = match result {
                Ok(digest) => ("succeeded", None, digest),
                Err(err) => ("failed", Some(err.to_string()), None),
            };
            db.lock().expect("database lock").execute(
                "UPDATE calls SET state=?,detail=?,artifact_sha256=? WHERE id=?",
                params![state, detail, digest, id],
            )?;
        } else if wake.recv().is_err() {
            return Ok(());
        }
    }
}
