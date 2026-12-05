//! Operator-owned provisioning settings, loaded once before the hub starts.
use crate::store::Result;
use serde::{Deserialize, Serialize};
use std::{
    fs::{self, OpenOptions},
    io::{self, Write},
    path::Path,
    time::{SystemTime, UNIX_EPOCH},
};

const FILE_NAME: &str = "runtime-settings.json";

#[derive(Clone, Copy, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RuntimeSettings {
    pub worker_count: usize,
    pub assignment_seconds: i64,
    pub issue_seconds: i64,
    pub issue_tokens: i64,
    pub office_tokens_per_utc_day: i64,
    #[serde(default)]
    pub storage: StorageSettings,
}

/// Bounded cleanup policy. Missing storage settings preserve existing operator files.
#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct StorageSettings {
    pub cleanup_enabled: bool,
    pub free_space_reserve_bytes: u64,
    pub admission_bytes: u64,
    pub reclaim_max_bytes: u64,
    pub reclaim_max_files: usize,
    pub diagnostic_seconds: u64,
    pub diagnostic_bytes: u64,
    pub rollback_seconds: u64,
    pub rollback_count: usize,
}

impl Default for StorageSettings {
    fn default() -> Self {
        Self {
            cleanup_enabled: true,
            free_space_reserve_bytes: 2 * 1024 * 1024 * 1024,
            admission_bytes: 512 * 1024 * 1024,
            reclaim_max_bytes: 1024 * 1024 * 1024,
            reclaim_max_files: 128,
            diagnostic_seconds: 0,
            diagnostic_bytes: 0,
            rollback_seconds: 86_400,
            rollback_count: 1,
        }
    }
}

impl Default for RuntimeSettings {
    fn default() -> Self {
        Self {
            worker_count: 6,
            assignment_seconds: 600,
            issue_seconds: 86_400,
            issue_tokens: 8_000_000,
            office_tokens_per_utc_day: 120_000_000,
            storage: StorageSettings::default(),
        }
    }
}

impl RuntimeSettings {
    pub(crate) fn load(directory: &Path) -> Result<Self> {
        let path = directory.join(FILE_NAME);
        let load = || -> Result<Self> {
            let bytes = match fs::read(&path) {
                Ok(bytes) => bytes,
                Err(error) if error.kind() == io::ErrorKind::NotFound => {
                    initialize(&path)?;
                    fs::read(&path)?
                }
                Err(error) => return Err(error.into()),
            };
            Self::parse(&bytes)
        };
        load().map_err(|error| format!("runtime settings {}: {error}", path.display()).into())
    }

    fn parse(bytes: &[u8]) -> Result<Self> {
        let settings: Self = serde_json::from_slice(bytes).map_err(|error| {
            // A serde diagnostic can include an operator's input verbatim.
            let problem = if error.is_data() {
                "expected documented runtime and storage settings"
            } else {
                "invalid JSON"
            };
            format!(
                "{problem} at line {}, column {}",
                error.line(),
                error.column()
            )
        })?;
        if !(1..=64).contains(&settings.worker_count) {
            return Err("worker_count must be between 1 and 64".into());
        }
        if settings.assignment_seconds < 1 || settings.issue_seconds < settings.assignment_seconds {
            return Err("require 1 <= assignment_seconds <= issue_seconds".into());
        }
        if settings.issue_tokens < 1 || settings.office_tokens_per_utc_day < settings.issue_tokens {
            return Err("require 1 <= issue_tokens <= office_tokens_per_utc_day".into());
        }
        if settings.storage.reclaim_max_files == 0 || settings.storage.reclaim_max_files > 10_000 {
            return Err("storage.reclaim_max_files must be between 1 and 10000".into());
        }
        if settings.storage.reclaim_max_bytes == 0 || settings.storage.admission_bytes == 0 {
            return Err("storage admission and reclamation byte budgets must be positive".into());
        }
        if settings.storage.rollback_count > 1 || settings.storage.rollback_seconds > 31 * 86_400 {
            return Err("storage rollback must be at most one release and 31 days".into());
        }
        if settings
            .storage
            .free_space_reserve_bytes
            .checked_add(settings.storage.admission_bytes)
            .is_none()
        {
            return Err("storage reserve plus admission budget overflows".into());
        }
        Ok(settings)
    }
}

fn initialize(path: &Path) -> Result<()> {
    let directory = path.parent().ok_or("missing runtime settings directory")?;
    let stamp = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
    let staged = directory.join(format!(".{FILE_NAME}-{}-{stamp}", std::process::id()));
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(&staged)?;
    let result = (|| -> Result<()> {
        serde_json::to_writer_pretty(&mut file, &RuntimeSettings::default())?;
        file.write_all(b"\n")?;
        file.sync_all()?;
        // Publish the complete file without overwriting an operator's file.
        match fs::hard_link(&staged, path) {
            Ok(()) => (),
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => (),
            Err(error) => return Err(error.into()),
        }
        #[cfg(unix)]
        fs::File::open(directory)?.sync_all()?;
        Ok(())
    })();
    drop(file);
    let cleanup = fs::remove_file(staged);
    result?;
    cleanup?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn validates_settings_and_redacts_invalid_input() -> Result<()> {
        let mut input = serde_json::to_value(RuntimeSettings::default())?;
        for workers in [1, 2, 6, 7, 64] {
            input["worker_count"] = json!(workers);
            assert_eq!(
                RuntimeSettings::parse(&serde_json::to_vec(&input)?)?.worker_count,
                workers
            );
        }
        for invalid in [
            json!(0),
            json!(-1),
            json!(65),
            json!(true),
            json!(1.5),
            json!("input-secret"),
        ] {
            input["worker_count"] = invalid;
            let Err(error) = RuntimeSettings::parse(&serde_json::to_vec(&input)?) else {
                panic!("accepted invalid worker_count");
            };
            assert!(!error.to_string().contains("input-secret"));
        }
        input["worker_count"] = json!(6);
        input["issue_seconds"] = json!(599);
        assert!(RuntimeSettings::parse(&serde_json::to_vec(&input)?).is_err());
        input["issue_seconds"] = json!(86_400);
        input["office_tokens_per_utc_day"] = json!(7_999_999);
        assert!(RuntimeSettings::parse(&serde_json::to_vec(&input)?).is_err());
        input["office_tokens_per_utc_day"] = json!(120_000_000);
        input["unexpected_field"] = json!("input-secret");
        assert!(RuntimeSettings::parse(&serde_json::to_vec(&input)?).is_err());
        input.as_object_mut().unwrap().remove("unexpected_field");
        input.as_object_mut().unwrap().remove("assignment_seconds");
        assert!(RuntimeSettings::parse(&serde_json::to_vec(&input)?).is_err());
        assert!(RuntimeSettings::parse(b"{").is_err());
        Ok(())
    }

    #[test]
    fn accepts_legacy_files_and_validates_storage_policy() -> Result<()> {
        let mut input = serde_json::to_value(RuntimeSettings::default())?;
        input.as_object_mut().unwrap().remove("storage");
        assert_eq!(
            RuntimeSettings::parse(&serde_json::to_vec(&input)?)?
                .storage
                .rollback_count,
            1
        );
        input["storage"] = json!({"cleanup_enabled":false,"diagnostic_bytes":4096});
        let parsed = RuntimeSettings::parse(&serde_json::to_vec(&input)?)?;
        assert!(!parsed.storage.cleanup_enabled);
        assert_eq!(parsed.storage.diagnostic_bytes, 4096);
        for invalid in [
            json!({"rollback_count":2}),
            json!({"reclaim_max_files":0}),
            json!({"admission_bytes":0}),
            json!({"unknown":"operator-secret"}),
        ] {
            input["storage"] = invalid;
            let error = RuntimeSettings::parse(&serde_json::to_vec(&input)?)
                .err()
                .ok_or("accepted invalid storage")?;
            assert!(!error.to_string().contains("operator-secret"));
        }
        Ok(())
    }
}
