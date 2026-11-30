use crate::{
    artifacts, release, revisions,
    store::{Admission, Result, Work},
};
use rusqlite::{params, Connection};
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File, OpenOptions},
    io::{self, Read},
    path::{Path, PathBuf},
    process::Command,
    sync::Mutex,
};

fn root() -> Result<PathBuf> {
    Ok(std::env::var_os("ASCIN_HOST_ROOT")
        .ok_or("no enrolled host")?
        .into())
}

pub(crate) fn install(
    dir: &Path,
    name: &str,
    id: &str,
    reader: &mut impl Read,
    digest: &str,
    executable: bool,
) -> Result<()> {
    fs::create_dir_all(dir)?;
    let final_path = dir.join(name);
    if final_path.exists() {
        artifacts::verified(&final_path, digest)?;
        return Ok(());
    }
    let nonce = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)?
        .as_nanos();
    let temp = dir.join(format!(".stage-{id}-{nonce}"));
    let mut file = OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(&temp)?;
    let result = (|| -> Result<()> {
        io::copy(reader, &mut file)?;
        artifacts::verified(&temp, digest)?;
        #[cfg(unix)]
        if executable {
            use std::os::unix::fs::PermissionsExt;
            file.set_permissions(fs::Permissions::from_mode(0o755))?;
        }
        file.sync_all()?;
        match fs::hard_link(&temp, &final_path) {
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
                artifacts::verified(&final_path, digest)?;
            }
            other => other?,
        }
        File::open(dir)?.sync_all()?;
        Ok(())
    })();
    fs::remove_file(temp)?;
    result
}
fn install_bytes(dir: &Path, name: &str, id: &str, data: &[u8]) -> Result<String> {
    let digest = format!("{:x}", Sha256::digest(data));
    install(dir, name, id, &mut &data[..], &digest, false)?;
    Ok(digest)
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Stage {
    publication: String,
}
pub fn stage(db: &Mutex<Connection>, state: &Path, work: &Work) -> Result<()> {
    let stage: Stage = serde_json::from_value(work.input.clone())?;
    let root = root()?;
    let (publication, record) = {
        let db = db.lock().expect("database lock");
        let job: String =
            db.query_row("SELECT job FROM calls WHERE id=?", [&work.id], |r| r.get(0))?;
        if !crate::capabilities::accessible(&db, &job, &stage.publication)? {
            return Err("release outside job authority".into());
        }
        let receipt = crate::store::receipt(&db, &stage.publication)?.ok_or("unknown release")?;
        let record = release::lookup(&db, &stage.publication)?;
        (receipt, record)
    };
    let (digest, dir) = if let Some(record) = &record {
        let hash = record["manifest_sha256"]
            .as_str()
            .ok_or("missing manifest")?;
        if !record["validations"].as_array().is_some_and(|v| {
            v.iter()
                .any(|v| v["state"] == "succeeded" && v["evidence"]["manifest_sha256"] == hash)
        }) {
            return Err("smoke validation required".into());
        }
        (
            record["manifest"]["artifact_sha256"]
                .as_str()
                .ok_or("missing artifact")?,
            "artifacts",
        )
    } else if publication.tool == "launcher.build.v1" && publication.state == "succeeded" {
        (
            publication
                .artifact_sha256
                .as_deref()
                .ok_or("missing launcher artifact")?,
            "launcher-artifacts",
        )
    } else {
        return Err("expected a coordinator publication or launcher build".into());
    };
    if digest.len() != 64 || !digest.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err("invalid digest".into());
    }
    let mut src = File::open(state.join("artifacts").join(digest))?;
    install(
        &root.join(dir),
        digest,
        &work.id,
        &mut src,
        digest,
        dir == "artifacts",
    )?;
    let mut result = json!({"publication":stage.publication,"artifact_sha256":digest});
    if let Some(record) = record {
        let manifest = record["manifest_sha256"]
            .as_str()
            .ok_or("missing manifest")?;
        let bytes = serde_json::to_vec(&record)?;
        result["manifest_sha256"] = json!(manifest);
        result["release_evidence_sha256"] = json!(install_bytes(
            &root.join("releases"),
            &format!("{:x}.json", Sha256::digest(&bytes)),
            &work.id,
            &bytes
        )?);
    }
    revisions::completed(&db.lock().expect("database lock"), &work.id, &result)
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Delivery {
    document: String,
    signature: String,
}
pub fn deliver(db: &Mutex<Connection>, state: &Path, work: &Work) -> Result<()> {
    let req: Delivery = serde_json::from_value(work.input.clone())?;
    let root = root()?;
    if req.document.len() > 8192
        || req.signature.len() != 128
        || !req.signature.bytes().all(|b| b.is_ascii_hexdigit())
    {
        return Err("invalid approval envelope".into());
    }
    let approval: Value = serde_json::from_str(&req.document)?;
    let transaction = approval["transaction_id"]
        .as_str()
        .ok_or("missing transaction ID")?;
    if crate::validate_id(transaction).is_err()
        || transaction.starts_with("dep-")
        || transaction.starts_with("agent-")
    {
        return Err("invalid approved transaction ID".into());
    }
    let signature = (0..128)
        .step_by(2)
        .map(|i| u8::from_str_radix(&req.signature[i..i + 2], 16))
        .collect::<std::result::Result<Vec<_>, _>>()?;
    let temp = state.join("checks").join(&work.id);
    fs::create_dir_all(&temp)?;
    let body = temp.join("document");
    let sig = temp.join("signature");
    fs::write(&body, &req.document)?;
    fs::write(&sig, &signature)?;
    let valid = Command::new("openssl")
        .args(["pkeyutl", "-verify", "-pubin", "-inkey"])
        .arg(root.join("approval.pub"))
        .args(["-rawin", "-in"])
        .arg(&body)
        .arg("-sigfile")
        .arg(&sig)
        .output()?
        .status
        .success();
    if !valid {
        return Err("invalid owner signature".into());
    }
    if approval["action"] == "launcher.activate.v1" {
        let output = Command::new("/usr/bin/python3")
            .arg("-IB")
            .arg(root.join("bootstrap/launcher_bootstrap.py"))
            .arg(&root)
            .arg("upgrade")
            .arg(body)
            .arg(sig)
            .output()?;
        if !output.status.success() {
            return Err(String::from_utf8_lossy(&output.stderr).into_owned().into());
        }
        return revisions::completed(
            &db.lock().expect("database lock"),
            &work.id,
            &json!({"transaction":transaction,"launcher":approval["launcher_sha256"]}),
        );
    }
    let release = approval["release_id"]
        .as_str()
        .ok_or("missing release ID")?;
    if !matches!(approval["action"].as_str(), Some("activate" | "rollback")) {
        return Err("expected managed activation or rollback".into());
    }
    let accessible = {
        let db = db.lock().expect("database lock");
        let job: String =
            db.query_row("SELECT job FROM calls WHERE id=?", [&work.id], |r| r.get(0))?;
        crate::capabilities::accessible(&db, &job, release)?
    };
    if !accessible {
        return Err("release outside job authority".into());
    }
    let dir = root.join("approvals");
    install_bytes(
        &dir,
        &format!("{transaction}.json"),
        &work.id,
        req.document.as_bytes(),
    )?;
    install_bytes(&dir, &format!("{transaction}.sig"), &work.id, &signature)?;
    let mut db = db.lock().expect("database lock");
    let tx = db.transaction()?;
    let (job, caller): (String, Option<String>) =
        tx.query_row("SELECT job,caller FROM calls WHERE id=?", [&work.id], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })?;
    if !crate::capabilities::accessible(&tx, &job, release)? {
        return Err("release outside job authority".into());
    }
    let accepted = crate::store::admit_linked(
        &tx,
        transaction,
        crate::rollout::TOOL,
        Some(&job),
        &json!({"release_id":release}),
        None,
    )?;
    if !matches!(accepted, Admission::Accepted(_)) {
        return Err("activation admission declined".into());
    }
    tx.execute(
        "UPDATE calls SET caller=coalesce(caller,?) WHERE id=?",
        params![caller, transaction],
    )?;
    revisions::completed(
        &tx,
        &work.id,
        &json!({"activation":transaction,"release_id":release}),
    )?;
    tx.commit()?;
    Ok(())
}
