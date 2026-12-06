use crate::{
    release,
    store::{self, Result, Work},
};
use rusqlite::{Connection, OpenFlags, OptionalExtension};
use serde::Deserialize;
use serde_json::{json, Value};
use std::{
    ffi::OsString,
    fs::{self, File},
    path::Path,
    process::{Command, Stdio},
    sync::Mutex,
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Rehearse {
    release_id: String,
    snapshot: Option<String>,
}

pub fn command(args: &[OsString]) -> Result<()> {
    let [path, options @ ..] = args else {
        return Err("expected a rehearsal database".into());
    };
    let path = Path::new(path);
    if path.file_name().and_then(|name| name.to_str()) != Some("rehearsal.sqlite") {
        return Err("offline rehearsal requires a disposable rehearsal.sqlite file".into());
    }
    let mut db = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_WRITE)?;
    let source: String = db.query_row("SELECT path FROM workspace", [], |row| row.get(0))?;
    let from = db.pragma_query_value(None, "user_version", |r| r.get::<_, usize>(0))?;
    store::prepare(&mut db, &source, false)?;
    let to = db.pragma_query_value(None, "user_version", |r| r.get::<_, usize>(0))?;
    if options.len() == 1 && options[0] == "--admit-probe" {
        admit_probe(&mut db)?;
    } else if !options.is_empty() {
        return Err("unknown rehearsal option".into());
    }
    println!(
        "{}",
        json!({"from_schema":from,"to_schema":to,"applied_migrations":store::migration_names(from,to)})
    );
    Ok(())
}

fn admit_probe(db: &mut Connection) -> Result<()> {
    let tx = db.transaction()?;
    let parent: String = tx
        .query_row(
            "SELECT j.id FROM jobs j JOIN job_source_commits p ON p.job=j.id
         JOIN job_tool_sources s ON s.job=j.id AND s.tool='source.read.v1'
         WHERE p.role='coordination-source' ORDER BY j.id LIMIT 1",
            [],
            |row| row.get(0),
        )
        .optional()?
        .ok_or("a rehearsal snapshot requires a pinned source-read job")?;
    tx.execute(
        "INSERT INTO jobs(id,receiver,job_type,source_set,candidate)
         SELECT 'migration-probe',receiver,job_type,source_set,candidate FROM jobs WHERE id=?",
        [&parent],
    )?;
    tx.execute(
        "INSERT INTO job_source_commits(job,role,commit_id)
         SELECT 'migration-probe',role,commit_id FROM job_source_commits WHERE job=?",
        [&parent],
    )?;
    if !matches!(
        store::admit_as(
            &tx,
            &crate::participants::Actor::Operator,
            "migration-probe",
            "source.read.v1",
            Some("migration-probe"),
            &json!({})
        )?,
        store::Admission::Accepted(_)
    ) {
        return Err("could not admit rehearsal probe".into());
    }
    tx.commit()?;
    Ok(())
}

fn validated(db: &Connection, id: &str, repository: &Path) -> Result<Value> {
    let record = release::lookup(db, id)?.ok_or("release is unknown")?;
    let manifest = &record["manifest"];
    if manifest["source"]["repository"].as_str() != repository.to_str()
        || manifest["target"] != "linux-x86_64"
    {
        return Err("release source or target is outside the rehearsal job's binding".into());
    }
    if !record["validations"].as_array().is_some_and(|rows| {
        rows.iter().any(|row| {
            row["state"] == "succeeded"
                && row["evidence"]["manifest_sha256"] == record["manifest_sha256"]
                && row["evidence"]["artifact_sha256"] == manifest["artifact_sha256"]
        })
    }) {
        return Err("rehearsal requires smoke validation for the exact release".into());
    }
    Ok(record)
}

pub fn run(db: &Mutex<Connection>, state: &Path, work: &Work) -> Result<Value> {
    let input: Rehearse = serde_json::from_value(work.input.clone())?;
    let snapshot = match input.snapshot {
        Some(id)
            if !id.is_empty()
                && id.len() <= 64
                && id.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-') =>
        {
            state.join("rehearsal-inputs").join(format!("{id}.sqlite"))
        }
        Some(_) => return Err("invalid rehearsal snapshot ID".into()),
        None => state.join("coordination.sqlite"),
    };
    let (target, previous, registered) = {
        let db = db.lock().expect("database lock");
        let target = validated(&db, &input.release_id, &work.source)?;
        let prior = target["manifest"]["previous_release"]
            .as_str()
            .ok_or("release has no previous release reference")?;
        let previous = validated(&db, prior, &work.source)?;
        let mut query=db.prepare("SELECT DISTINCT m.path FROM source_members m JOIN git_sources g USING(source_set,role) ORDER BY m.path")?;
        let paths = query
            .query_map([], |row| row.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        (target, previous, paths)
    };
    let root = state.join("rehearsals");
    fs::create_dir_all(&root)?;
    let dir = root.join(&work.id);
    fs::create_dir(&dir)?;
    let mut payload = json!({"snapshot":snapshot,"repository":work.source,"artifacts":state.join("artifacts"),
                         "target":target,"previous":previous,"source_name":snapshot.file_name()});
    if !target["manifest"]["migration_patch"].is_null() {
        let root = std::env::var_os("ASCIN_HOST_ROOT")
            .ok_or("migration patch requires the serving host journal")?;
        let journal: Value =
            serde_json::from_slice(&fs::read(Path::new(&root).join("journal.json"))?)?;
        let selected = &journal["selected"];
        if selected["release_id"] != previous["release_id"]
            || selected["manifest_sha256"] != previous["manifest_sha256"]
            || selected["generation"].as_u64().is_none()
            || !journal["pending"].is_null()
        {
            return Err("migration patch requires the current confirmed production release".into());
        }
        payload["generation"] = selected["generation"].clone();
    }
    let result = (|| -> Result<Value> {
        let log = File::create(state.join("logs").join(format!("call-{}.log", work.id)))?;
        let copy = dir.join("input.sqlite");
        let readonly = Connection::open_with_flags(&snapshot, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        readonly.execute("VACUUM INTO ?", [copy.to_str().ok_or("snapshot path")?])?;
        drop(readonly);
        // Only this trusted verifier sees additional checkouts. Candidate executables receive the verified pairs.
        let mut verifier = Command::new("/usr/bin/python3")
            .args([
                "-I",
                "-c",
                concat!(
                    include_str!("migration_snapshot.py"),
                    "\nimport sys; print(json.dumps(preflight(json.load(sys.stdin))))"
                ),
            ])
            .env_clear()
            .env("PATH", "/usr/bin:/bin")
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()?;
        serde_json::to_writer(
            verifier.stdin.take().ok_or("missing verifier stdin")?,
            &json!({"snapshot":copy,"registered":registered,
                     "releases":[payload["target"]["manifest"]["source"],payload["previous"]["manifest"]["source"]]}),
        )?;
        let proof = verifier.wait_with_output()?;
        if !proof.status.success() {
            return Err(String::from_utf8_lossy(&proof.stderr)
                .lines()
                .last()
                .unwrap_or("Git pin verification failed")
                .to_owned()
                .into());
        }
        payload["repository_pins"] = serde_json::from_slice(&proof.stdout)?;
        payload["snapshot"] = json!(copy);
        // This is our isolated VACUUM copy, never the caller's live snapshot.
        payload["private_snapshot"] = json!(true);
        let mut command = if work.participant {
            payload["snapshot"] = json!("/work/input.sqlite");
            payload["artifacts"] = json!("/artifacts");
            let mut cmd = Command::new("/usr/bin/bwrap");
            cmd.args([
                "--unshare-all",
                "--die-with-parent",
                "--new-session",
                "--ro-bind",
                "/usr",
                "/usr",
                "--symlink",
                "usr/bin",
                "/bin",
                "--symlink",
                "usr/lib",
                "/lib",
                "--symlink",
                "usr/lib64",
                "/lib64",
                "--proc",
                "/proc",
                "--dev",
                "/dev",
                "--tmpfs",
                "/tmp",
                "--dir",
            ])
            .arg(&work.source);
            let git_dir = work.source.join(".git");
            cmd.arg("--ro-bind").arg(&git_dir).arg(&git_dir);
            cmd.arg("--ro-bind")
                .arg(state.join("artifacts"))
                .arg("/artifacts")
                .arg("--bind")
                .arg(&dir)
                .args(["/work", "--chdir", "/work", "--", "/usr/bin/python3"]);
            cmd
        } else {
            Command::new("/usr/bin/python3")
        };
        let mut process = command
            .args([
                "-I",
                "-c",
                concat!(
                    include_str!("migration_snapshot.py"),
                    "\n",
                    include_str!("../utilities/ascin_rehearsal/migration_check.py")
                ),
            ])
            .current_dir(&dir)
            .env_clear()
            .env("PATH", std::env::var_os("PATH").ok_or("missing tool PATH")?)
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(log)
            .spawn()?;
        let sent = serde_json::to_writer(
            process.stdin.take().ok_or("missing rehearsal stdin")?,
            &payload,
        );
        let output = process.wait_with_output()?;
        if !output.status.success() {
            return Err(
                format!("migration rehearsal failed; see logs/call-{}.log", work.id).into(),
            );
        }
        sent?;
        Ok(serde_json::from_slice(&output.stdout)?)
    })();
    fs::remove_dir_all(&dir)?;
    result
}
