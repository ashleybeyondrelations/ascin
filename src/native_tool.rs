//! Keep the source utility executable and the project tree it edits independently pinned.
use crate::{artifacts, store::Result};
use rusqlite::{params, Connection, OptionalExtension};
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File},
    path::{Path, PathBuf},
};

pub fn enroll(db: &Connection, state: &Path) -> Result<()> {
    db.execute_batch("CREATE TEMP TABLE native_runtime(directory TEXT NOT NULL,digest TEXT)")?;
    db.execute(
        "INSERT INTO native_runtime(directory) VALUES(?)",
        [state.join("artifacts").to_str()],
    )?;
    Ok(())
}

pub fn pin(db: &Connection, id: &str) -> Result<()> {
    let (dir, prior): (String, Option<String>) =
        db.query_row("SELECT directory,digest FROM native_runtime", [], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })?;
    let dir = PathBuf::from(dir);
    let digest = match prior {
        Some(digest) => digest,
        None => {
            #[cfg(target_os = "linux")]
            let binary = PathBuf::from("/proc/self/exe");
            #[cfg(not(target_os = "linux"))]
            let binary = std::env::current_exe()?;
            let mut hash = Sha256::new();
            std::io::copy(&mut File::open(&binary)?, &mut hash)?;
            let digest = format!("{:x}", hash.finalize());
            let path = dir.join(&digest);
            if !path.exists() {
                let temp = dir.join(format!("native-{id}.tmp"));
                fs::copy(binary, &temp)?;
                File::open(&temp)?.sync_all()?;
                fs::rename(temp, &path)?;
                File::open(&dir)?.sync_all()?;
            }
            artifacts::verified(&path, &digest)?;
            db.execute("UPDATE native_runtime SET digest=?", [&digest])?;
            digest
        }
    };
    db.execute("INSERT INTO native_pins VALUES(?,?)", params![id, digest])?;
    Ok(())
}

pub fn resolve(db: &Connection, state: &Path, id: &str) -> Result<PathBuf> {
    let pin: String = db
        .query_row(
            "SELECT digest FROM native_pins WHERE invocation=?",
            [id],
            |r| r.get(0),
        )
        .optional()?
        .ok_or("pre-upgrade Apply has no executable pin; open a fresh invocation")?;
    if pin.len() != 64 || !pin.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err("invalid executable pin".into());
    }
    let path = state.join("artifacts").join(&pin);
    artifacts::verified(&path, &pin)?;
    Ok(path)
}
