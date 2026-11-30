use crate::store::Result;
use rusqlite::{params, Connection, OptionalExtension};
use serde::Deserialize;
use serde_json::{json, Value};
use std::{
    fs,
    path::{Path, PathBuf},
    process::{Command, Stdio},
    sync::{mpsc, Arc, Mutex},
    thread,
    time::Duration,
};

pub(crate) const TOOL: &str = "release.activate.v1";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Input {
    pub release_id: String,
}

fn id(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 64
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-')
}

pub fn valid(input: &Value) -> bool {
    serde_json::from_value::<Input>(input.clone()).is_ok_and(|input| id(&input.release_id))
}

pub fn paused(db: &Connection) -> rusqlite::Result<bool> {
    db.query_row("SELECT EXISTS(SELECT 1 FROM rollout_gate)", [], |r| {
        r.get(0)
    })
}

fn pending(db: &Connection) -> Result<Option<(String, String)>> {
    crate::lifetime::expire(db)?;
    let entry = db.query_row(
        "SELECT id,json_extract(input,'$.release_id') FROM calls WHERE tool=?1 AND state IN ('handoff','queued')
         ORDER BY state='handoff' DESC,rowid LIMIT 1",
        [TOOL], |r| Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?)),
    ).optional()?;
    if let Some((id, _)) = &entry {
        db.execute(
            "UPDATE calls SET state='handoff' WHERE id=? AND state='queued'",
            [id],
        )?;
    }
    Ok(entry)
}

fn driver(root: &Path, args: &[&str]) -> Result<()> {
    let mut command = Command::new("python3");
    command.arg("-B");
    let bootstrap = root.join("bootstrap/launcher_bootstrap.py");
    if bootstrap.is_file() {
        command.arg(bootstrap).arg(root).args(["exec", "rollout"]);
    } else {
        command.arg(root.join("launcher/rollout_host.py")).arg(root);
    }
    let output = command
        .args(args)
        .env_remove("ASCIN_TOKEN")
        .stdin(Stdio::null())
        .output()?;
    if !output.status.success() {
        return Err(String::from_utf8_lossy(&output.stderr)
            .trim()
            .to_string()
            .into());
    }
    Ok(())
}

fn settle(
    db: &mut Connection,
    id: &str,
    status: &str,
    detail: Option<String>,
    evidence: Option<Value>,
) -> Result<()> {
    let tx = db.transaction()?;
    tx.execute(
        "UPDATE calls SET state=?,detail=?,result=? WHERE id=? AND state='handoff'",
        params![status, detail, evidence.map(|e| e.to_string()), id],
    )?;
    tx.execute("DELETE FROM rollout_gate WHERE invocation=?", [id])?;
    tx.commit()?;
    Ok(())
}

pub fn run(
    db: Arc<Mutex<Connection>>,
    wake: mpsc::SyncSender<()>,
    provision: mpsc::SyncSender<()>,
    revisions: mpsc::SyncSender<()>,
    state: PathBuf,
    root: Option<PathBuf>,
) -> Result<()> {
    let mut started = None;
    loop {
        let entry = pending(&db.lock().expect("database lock"))?;
        if let Some((id, release)) = entry {
            let journal = root
                .as_ref()
                .and_then(|root| fs::read(root.join("journal.json")).ok())
                .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok())
                .unwrap_or(Value::Null);
            let transaction = &journal["transactions"][&id];
            let phase = transaction["phase"].as_str();
            if matches!(phase, Some("confirmed" | "aborted"))
                && transaction["managed"] == true
                && transaction["approval"]["release_id"].as_str() == Some(&release)
            {
                let success = phase == Some("confirmed");
                if success {
                    let selected = root
                        .as_ref()
                        .zip(transaction["target"]["dataset_id"].as_str())
                        .map(|(root, id)| root.join("datasets").join(id));
                    if selected.as_deref() != Some(state.as_path())
                        || journal["selected"] != transaction["target"]
                    {
                        thread::sleep(Duration::from_millis(200));
                        continue;
                    }
                }

                let evidence = json!({"release_id": release, "transaction_id": id,
                    "approval_sha256":transaction["approval_sha256"], "signer_sha256":transaction["signer_sha256"],
                    "target":transaction["target"], "previous":transaction["previous"],
                    "launcher_digest":transaction["launcher_digest"], "migration":transaction["migration"],"probe":transaction["probe"],
                    "interruption_ms":transaction["interruption_ms"]});
                settle(
                    &mut db.lock().expect("database lock"),
                    &id,
                    if success { "succeeded" } else { "failed" },
                    transaction["detail"].as_str().map(str::to_owned),
                    Some(evidence),
                )?;
                let _ = wake.try_send(());
                let _ = provision.try_send(());
                let _ = revisions.try_send(());
                let _ = revisions.try_send(());
                started = None;
            } else if started.as_ref() != Some(&id) {
                let prepared = root
                    .as_ref()
                    .ok_or_else(|| "hub has no enrolled host launcher".into())
                    .and_then(|root| {
                        driver(
                            root,
                            &[
                                "prepare",
                                &id,
                                &release,
                                state.to_str().ok_or("invalid state path")?,
                            ],
                        )
                    });
                match prepared {
                    Ok(()) => {
                        db.lock().expect("database lock").execute(
                            "INSERT OR IGNORE INTO rollout_gate(singleton,invocation,active,closed_unix_ms)
                             SELECT 1,?,json_group_array(id),CAST(unixepoch('subsec')*1000 AS INTEGER)
                             FROM calls WHERE state='running'",
                            [&id],
                        )?;
                        match driver(root.as_ref().unwrap(), &["schedule", &id]) {
                            Ok(()) => started = Some(id),
                            Err(err) => eprintln!(
                                "rollout {id} is durable and awaiting host recovery: {err}"
                            ),
                        }
                    }
                    Err(err) if transaction["managed"] == true => {
                        // A host can already have stopped the previous hub. Recovery owns this decision.
                        if matches!(phase, Some("drained" | "selected")) {
                            started = Some(id);
                        } else {
                            eprintln!("rollout {id} awaiting host recovery: {err}");
                        }
                    }
                    Err(err) if paused(&db.lock().expect("database lock"))? => {
                        eprintln!("rollout {id} remains gated pending host recovery: {err}");
                        started = Some(id);
                    }
                    Err(err) => settle(
                        &mut db.lock().expect("database lock"),
                        &id,
                        "failed",
                        Some(err.to_string()),
                        None,
                    )?,
                }
            }
        }
        thread::sleep(Duration::from_millis(200));
    }
}
