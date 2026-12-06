//! Immutable content storage and bounded admission-time orphan reclamation.
use crate::{runtime_settings::StorageSettings, store::Result};
use rusqlite::Connection;
use serde::Serialize;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{
    collections::HashSet,
    fs::{self, File, OpenOptions},
    io::{self, Read},
    path::{Path, PathBuf},
};

fn digest_name(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn record(state: &Path, name: &str, value: &Value) -> Result<()> {
    let stamp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)?
        .as_nanos();
    let staged = state.join(format!(".{name}-{}-{stamp}.tmp", std::process::id()));
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(&staged)?;
    let result = (|| -> Result<()> {
        serde_json::to_writer(&mut file, value)?;
        file.sync_all()?;
        fs::rename(&staged, state.join(name))?;
        File::open(state)?.sync_all()?;
        Ok(())
    })();
    if result.is_err() {
        let _ = fs::remove_file(staged);
    }
    result
}

fn verify_regular(path: &Path, digest: &str) -> Result<File> {
    if !digest_name(digest) || !fs::symlink_metadata(path)?.is_file() {
        return Err("immutable artifact must be a regular file with a SHA-256 identity".into());
    }
    crate::artifacts::verified(path, digest)
}

/// Copy writable or untrusted inputs; publish only verified read-only bytes.
pub(crate) fn install(
    dir: &Path,
    name: &str,
    reader: &mut impl Read,
    digest: &str,
    executable: bool,
) -> Result<()> {
    if name.is_empty()
        || name.contains('/')
        || name.contains('\\')
        || matches!(name, "." | "..")
        || !digest_name(digest)
    {
        return Err("invalid immutable artifact destination".into());
    }
    fs::create_dir_all(dir)?;
    if !fs::symlink_metadata(dir)?.is_dir() || fs::canonicalize(dir)? != dir {
        return Err("immutable artifact directory must be canonical and not a symlink".into());
    }
    let destination = dir.join(name);
    if destination.try_exists()? {
        verify_regular(&destination, digest)?;
        return Ok(());
    }
    let nonce = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)?
        .as_nanos();
    let temp = dir.join(format!(".stage-immutable-{}-{nonce}", std::process::id()));
    let mut file = OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(&temp)?;
    let result = (|| -> Result<()> {
        io::copy(reader, &mut file)?;
        verify_regular(&temp, digest)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            file.set_permissions(fs::Permissions::from_mode(if executable {
                0o555
            } else {
                0o444
            }))?;
        }
        file.sync_all()?;
        match fs::hard_link(&temp, &destination) {
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                verify_regular(&destination, digest)?;
            }
            other => other?,
        }
        File::open(dir)?.sync_all()?;
        Ok(())
    })();
    drop(file);
    let removed = fs::remove_file(temp);
    result?;
    removed?;
    Ok(())
}

/// Sharing is restricted to verified digest-named, read-only inputs in one trust
/// domain. A writable build, database, workspace or VM overlay is always copied.
pub(crate) fn share(
    source: &Path,
    dir: &Path,
    name: &str,
    digest: &str,
    executable: bool,
    same_trust: bool,
) -> Result<()> {
    let mut input = verify_regular(source, digest)?;
    fs::create_dir_all(dir)?;
    let destination = dir.join(name);
    if !digest_name(digest)
        || name.is_empty()
        || name.contains('/')
        || name.contains('\\')
        || matches!(name, "." | "..")
    {
        return Err("invalid shared artifact destination".into());
    }
    if destination.try_exists()? {
        verify_regular(&destination, digest)?;
        return Ok(());
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        let source_meta = input.metadata()?;
        let target_meta = fs::symlink_metadata(dir)?;
        let source_named = source
            .file_name()
            .and_then(|v| v.to_str())
            .is_some_and(|v| v == digest || v.strip_prefix("import-") == Some(digest));
        if same_trust
            && source_named
            && source_meta.permissions().mode() & 0o222 == 0
            && (!executable || source_meta.permissions().mode() & 0o111 != 0)
            && target_meta.is_dir()
            && fs::canonicalize(dir)? == dir
            && source_meta.dev() == target_meta.dev()
            && source_meta.uid() == target_meta.uid()
        {
            match fs::hard_link(source, &destination) {
                Ok(()) => {
                    verify_regular(&destination, digest)?;
                    File::open(dir)?.sync_all()?;
                    return Ok(());
                }
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                    verify_regular(&destination, digest)?;
                    return Ok(());
                }
                // Unsupported links and filesystem/trust boundaries use an independent copy.
                Err(_) => (),
            }
        }
    }
    install(dir, name, &mut input, digest, executable)
}

pub(crate) fn archive(source: &Path, directory: &Path) -> Result<String> {
    let mut hash = Sha256::new();
    io::copy(&mut File::open(source)?, &mut hash)?;
    let digest = format!("{:x}", hash.finalize());
    // A compiler output remains writable and must never share an inode with a consumer.
    install(directory, &digest, &mut File::open(source)?, &digest, true)?;
    Ok(digest)
}

#[derive(Default, Debug, Serialize)]
pub(crate) struct Reclamation {
    pub files: usize,
    pub logical_bytes: u64,
    pub returned_bytes: u64,
    pub hold: Option<String>,
}

fn table_exists(db: &Connection, name: &str) -> Result<bool> {
    Ok(db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name=?1 UNION ALL SELECT 1 FROM sqlite_temp_master WHERE name=?1)", [name], |row| row.get(0))?)
}

fn protect_json(value: &Value, protected: &mut HashSet<String>) {
    match value {
        Value::String(value) if digest_name(value) => {
            protected.insert(value.clone());
        }
        Value::Array(values) => {
            for value in values {
                protect_json(value, protected);
            }
        }
        Value::Object(values) => {
            for value in values.values() {
                protect_json(value, protected);
            }
        }
        _ => (),
    }
}

fn protect_manifest(
    state: &Path,
    settings: &StorageSettings,
    protected: &mut HashSet<String>,
) -> Result<()> {
    let manifest = state.join("storage-consumers.json");
    match fs::read(&manifest) {
        Ok(bytes) => {
            if bytes.len() > 1024 * 1024 {
                return Err("storage consumer manifest exceeds 1 MiB".into());
            }
            let value: Value = serde_json::from_slice(&bytes)?;
            if value["version"] != 1 || !value["consumers"].is_array() {
                return Err("invalid storage consumer manifest".into());
            }
            for consumer in value["consumers"].as_array().unwrap() {
                if ["consumer", "reason", "release_event"]
                    .iter()
                    .any(|field| !consumer[field].as_str().is_some_and(|s| !s.is_empty()))
                {
                    return Err("storage hold requires consumer, reason and release event".into());
                }
            }
            protect_json(&value, protected);
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => (),
        Err(error) => return Err(error.into()),
    }
    if let Some(root) = std::env::var_os("ASCIN_HOST_ROOT") {
        let path = PathBuf::from(root).join("journal.json");
        let bytes = fs::read(&path)?;
        if bytes.len() > 16 * 1024 * 1024 {
            return Err("host journal exceeds bounded storage inspection".into());
        }
        let journal: Value = serde_json::from_slice(&bytes)?;
        // Protect the exact current installation, pending cutover, and its latest
        // confirmed predecessor. Historical journal entries do not pin a cache forever.
        protect_json(&journal["selected"], protected);
        let generation = journal["selected"]["generation"].as_u64().unwrap_or(0);
        let mut prior: Option<&Value> = None;
        if let Some(transactions) = journal["transactions"].as_object() {
            for (id, transaction) in transactions {
                if journal["pending"].as_str() == Some(id) {
                    protect_json(transaction, protected);
                }
                let candidate = &transaction["previous"];
                if candidate["generation"].as_u64().is_some_and(|n| {
                    n < generation
                        && prior
                            .and_then(|v| v["generation"].as_u64())
                            .is_none_or(|old| n > old)
                }) {
                    prior = Some(candidate);
                }
            }
        }
        let age = fs::metadata(&path)?
            .modified()?
            .elapsed()
            .unwrap_or_default()
            .as_secs();
        if settings.rollback_count > 0 && age < settings.rollback_seconds {
            if let Some(prior) = prior {
                protect_json(prior, protected);
            }
        }
    }
    Ok(())
}

/// Caller holds Core's DB mutex. Do not sweep while any other running producer
/// could be between immutable publication and committing its receipt/reference.
pub(crate) fn reclaim(
    db: &Connection,
    state: &Path,
    settings: &StorageSettings,
    exclude_running: Option<&str>,
) -> Result<Reclamation> {
    let mut result = Reclamation::default();
    if !settings.cleanup_enabled {
        result.hold = Some("automatic cleanup disabled".into());
        return Ok(result);
    }
    let running: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM calls WHERE state='running' AND (?1 IS NULL OR id<>?1))",
        [exclude_running],
        |row| row.get(0),
    )?;
    if running {
        result.hold = Some("running producer may be publishing an artifact".into());
        return Ok(result);
    }
    let mut protected = HashSet::new();
    for (table, query) in [
        (
            "calls",
            "SELECT artifact_sha256 FROM calls WHERE artifact_sha256 IS NOT NULL",
        ),
        ("native_pins", "SELECT digest FROM native_pins"),
        (
            "native_runtime",
            "SELECT digest FROM native_runtime WHERE digest IS NOT NULL",
        ),
        (
            "live_transfer_blobs",
            "SELECT sha256 FROM live_transfer_blobs",
        ),
    ] {
        if table_exists(db, table)? {
            let mut statement = db.prepare(query)?;
            for digest in statement.query_map([], |row| row.get::<_, String>(0))? {
                protected.insert(digest?);
            }
        }
    }
    for (table, query) in [
        (
            "case_record_revisions",
            "SELECT content FROM case_record_revisions",
        ),
        ("logical_cases", "SELECT initial_request FROM logical_cases"),
        ("instances", "SELECT fields FROM instances"),
        (
            "production_batches",
            "SELECT members FROM production_batches UNION ALL SELECT proof FROM production_batches",
        ),
    ] {
        if table_exists(db, table)? {
            let mut statement = db.prepare(query)?;
            for value in statement.query_map([], |row| row.get::<_, String>(0))? {
                protect_json(&serde_json::from_str::<Value>(&value?)?, &mut protected);
            }
        }
    }
    protect_manifest(state, settings, &mut protected)?;
    let dir = state.join("artifacts");
    let before = fs2::available_space(state)?;
    let cursor_path = state.join("storage-reclaim-cursor.json");
    let cursor = match fs::read(&cursor_path) {
        Ok(bytes) => serde_json::from_slice::<Value>(&bytes)?
            .get("after")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned(),
        Err(error) if error.kind() == io::ErrorKind::NotFound => String::new(),
        Err(error) => return Err(error.into()),
    };
    let entries = match fs::read_dir(&dir) {
        Ok(entries) => entries,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(result),
        Err(error) => return Err(error.into()),
    };
    let limit = settings.reclaim_max_files.saturating_mul(64);
    let mut seen = cursor.is_empty();
    let mut window = Vec::new();
    for entry in entries {
        let entry = entry?;
        if !seen {
            if entry.file_name().to_string_lossy() == cursor {
                seen = true;
            }
            continue;
        }
        window.push(entry);
        if window.len() >= limit {
            break;
        }
    }
    if !seen || window.is_empty() {
        window = fs::read_dir(&dir)?
            .take(limit)
            .collect::<io::Result<Vec<_>>>()?;
    }
    let mut after = None;
    for entry in window {
        if result.files >= settings.reclaim_max_files {
            break;
        }
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        after = Some(name.to_owned());
        let digest = name.strip_prefix("import-").unwrap_or(name);
        let abandoned_stage = name.strip_prefix(".stage-immutable-").is_some_and(|tail| {
            !tail.is_empty() && tail.bytes().all(|b| b.is_ascii_digit() || b == b'-')
        });
        if (!digest_name(digest) && !abandoned_stage)
            || protected.contains(digest)
            || !entry.file_type()?.is_file()
        {
            continue;
        }
        // An unreferenced filename cannot prove that canceled job data was
        // backed up. Flow must ask this data owner to export/verify it first.
        result.hold = Some("Flow must run owner backup/cleanup for explicitly canceled job data".into());
    }
    result.returned_bytes = fs2::available_space(state)?.saturating_sub(before);
    if let Some(after) = after {
        // One tiny cursor prevents a retained prefix from starving later orphans.
        record(
            state,
            "storage-reclaim-cursor.json",
            &serde_json::json!({"version":1,"after":after}),
        )?;
    }
    if result.hold.is_some() {
        let receipt = serde_json::json!({"version":1,"policy":"cancel-and-backup-v2",
            "schema":db.query_row("PRAGMA user_version", [], |row| row.get::<_,i64>(0))?,
            "outcome":"owner-cleanup-required","result":result});
        record(state, "storage-cleanup.json", &receipt)?;
    }
    Ok(result)
}

pub(crate) fn costly(tool: &str) -> bool {
    matches!(
        tool,
        "agent.provision.v1"
            | "coordination.compile.v1"
            | "coordination.preflight-build.v1"
            | "coordination.build.v1"
            | "coordination.check.v1"
            | "launcher.build.v1"
            | "migration.rehearse.v1"
            | "case.check.v1"
            | "case.rehearse.v1"
            | "tool.validate.v1"
            | "toolset.validate.v1"
            | "toolset.validate.v2"
            | "release.validate.v1"
            | "release.schema.v1"
            | "release.rehearse.v1"
            | "environment.create.v1"
            | "disposable.reserve.v1"
    )
}

pub(crate) fn resume_held(db: &Connection, state: &Path, settings: &StorageSettings) -> Result<()> {
    let held: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM calls WHERE state='queued' AND detail LIKE 'storage admission held:%')", [], |row| row.get(0))?;
    if held && admit(db, state, settings, settings.admission_bytes, None).is_ok() {
        db.execute("UPDATE calls SET detail=NULL WHERE state='queued' AND detail LIKE 'storage admission held:%'", [])?;
    }
    Ok(())
}

pub(crate) fn admit(
    db: &Connection,
    state: &Path,
    settings: &StorageSettings,
    estimate: u64,
    exclude_running: Option<&str>,
) -> Result<Reclamation> {
    let producers: u64 = db.query_row(
        "SELECT count(*) FROM calls WHERE state='running' AND (?1 IS NULL OR id<>?1)",
        [exclude_running],
        |row| row.get(0),
    )?;
    let reserved = settings
        .admission_bytes
        .checked_mul(producers)
        .and_then(|n| n.checked_add(estimate))
        .ok_or("storage budget overflows")?;
    let needed = settings
        .free_space_reserve_bytes
        .checked_add(reserved)
        .ok_or("storage budget overflows")?;
    let mut result = Reclamation::default();
    if fs2::available_space(state)? < needed {
        result = reclaim(db, state, settings, exclude_running)?;
    }
    let available = fs2::available_space(state)?;
    if available < needed {
        return Err(format!("storage admission held: need {needed} free bytes ({reserved} current/concurrent work plus {} reserve), have {available}; reclaimed {} bytes; {}; release inactive consumers or increase available space", settings.free_space_reserve_bytes,result.returned_bytes,result.hold.as_deref().unwrap_or("bounded orphan reclamation exhausted")).into());
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{SystemTime, UNIX_EPOCH};
    fn fixture() -> Result<PathBuf> {
        let path = std::env::temp_dir().join(format!(
            "ascin-storage-{}-{}",
            std::process::id(),
            SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos()
        ));
        fs::create_dir(&path)?;
        Ok(path)
    }
    #[test]
    fn immutable_sharing_copies_writable_and_untrusted_inputs() -> Result<()> {
        let root = fixture()?;
        let source = root.join("build-output");
        fs::write(&source, b"binary")?;
        let digest = archive(&source, &root.join("artifacts"))?;
        let stored = root.join("artifacts").join(&digest);
        share(
            &stored,
            &root.join("checks"),
            "candidate",
            &digest,
            true,
            true,
        )?;
        share(
            &stored,
            &root.join("untrusted"),
            "candidate",
            &digest,
            true,
            false,
        )?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            assert_ne!(fs::metadata(&source)?.ino(), fs::metadata(&stored)?.ino());
            assert_eq!(
                fs::metadata(&stored)?.ino(),
                fs::metadata(root.join("checks/candidate"))?.ino()
            );
            assert_ne!(
                fs::metadata(&stored)?.ino(),
                fs::metadata(root.join("untrusted/candidate"))?.ino()
            );
        }
        fs::write(&source, b"changed")?;
        verify_regular(&stored, &digest)?;
        fs::remove_file(&stored)?;
        verify_regular(&root.join("checks/candidate"), &digest)?;
        assert!(share(
            &source,
            &root.join("bad"),
            "db.sqlite",
            &digest,
            false,
            true
        )
        .is_err());
        fs::remove_dir_all(root)?;
        Ok(())
    }
    #[test]
    fn reclamation_preserves_references_producers_and_budget() -> Result<()> {
        let root = fixture()?;
        let db = Connection::open_in_memory()?;
        db.execute_batch("CREATE TABLE calls(id TEXT,state TEXT,artifact_sha256 TEXT);")?;
        let live = format!("{:x}", Sha256::digest(b"live"));
        let orphan = format!("{:x}", Sha256::digest(b"orphan"));
        install(
            &root.join("artifacts"),
            &live,
            &mut &b"live"[..],
            &live,
            false,
        )?;
        install(
            &root.join("artifacts"),
            &orphan,
            &mut &b"orphan"[..],
            &orphan,
            false,
        )?;
        db.execute("INSERT INTO calls VALUES('kept','succeeded',?1)", [&live])?;
        db.execute("INSERT INTO calls VALUES('writer','running',NULL)", [])?;
        let mut settings = StorageSettings::default();
        settings.reclaim_max_bytes = 5;
        assert_eq!(reclaim(&db, &root, &settings, None)?.files, 0);
        db.execute("DELETE FROM calls WHERE id='writer'", [])?;
        assert_eq!(reclaim(&db, &root, &settings, None)?.files, 0);
        settings.reclaim_max_bytes = 6;
        assert_eq!(reclaim(&db, &root, &settings, None)?.files, 0);
        assert!(reclaim(&db, &root, &settings, None)?.hold.unwrap().contains("backup"));
        assert!(root.join("artifacts").join(live).exists());
        assert!(root.join("artifacts").join(orphan).exists());
        assert_eq!(reclaim(&db, &root, &settings, None)?.files, 0);
        settings.free_space_reserve_bytes = u64::MAX - 1;
        assert!(admit(&db, &root, &settings, 1, None)
            .unwrap_err()
            .to_string()
            .contains("storage admission held"));
        fs::remove_dir_all(root)?;
        Ok(())
    }

    #[test]
    fn registered_baseline_bytes_are_runtime_data_not_orphan_history() -> Result<()> {
        let root = fixture()?;
        let db = Connection::open_in_memory()?;
        db.execute_batch("CREATE TABLE calls(id TEXT,state TEXT,artifact_sha256 TEXT); CREATE TABLE instances(fields TEXT);")?;
        let digest = format!("{:x}", Sha256::digest(b"baseline"));
        install(&root.join("artifacts"), &digest, &mut &b"baseline"[..], &digest, false)?;
        db.execute("INSERT INTO instances VALUES(?1)", [serde_json::json!({"record":{"manifest":{"artifact_sha256":digest}}}).to_string()])?;
        let result = reclaim(&db, &root, &StorageSettings::default(), None)?;
        assert_eq!(result.files, 0);
        assert!(result.hold.is_none());
        assert!(root.join("artifacts").join(digest).exists());
        fs::remove_dir_all(root)?;
        Ok(())
    }
}
