//! First installed disposable scratch-cleanup checkpoint.
use crate::{
    artifacts, bridges::writable, internal,
    participants::{forbidden, Actor},
    store::{self, Receipt, Result},
    worker::{build_scratch, remove_build_scratch},
    HttpError, Hub,
};
use axum::{
    extract::{Path as RoutePath, State},
    http::{header, StatusCode},
    Extension, Json,
};
use rusqlite::Connection;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    env, fs,
    io::{self, Read, Write},
    path::{Path, PathBuf},
};

const ISSUE: &str = "cleanup-disposable-scratch-live-v2";
const BUILD: &str = "coordination.build.v1";
const JOB_TYPE: &str = "ascin.maintenance.v1";

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Cleanup {
    host: PathBuf,
    verification: String,
    publication: String,
    release: String,
    generation: u64,
    commit: String,
    artifact_sha256: String,
    patch: Value,
    regression: Value,
}

fn digest_name(value: &str, size: usize) -> bool {
    value.len() == size && value.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

pub(crate) fn probe_build_id(id: &str) -> bool {
    let Some((run, kind)) = id.strip_prefix("scratch-").and_then(|id| id.rsplit_once('-')) else {
        return false;
    };
    digest_name(run, 32) && matches!(kind, "owned" | "neighbor")
}

fn settled_build(db: &Connection, id: &str, commit: Option<&str>) -> Result<Receipt> {
    let receipt = store::receipt(db, id)?.ok_or("missing disposable build receipt")?;
    let job = receipt.job.as_ref().ok_or("disposable build has no job")?;
    if receipt.state != "succeeded" || receipt.tool != BUILD || job.id != id
        || job.job_type != JOB_TYPE || job.receiver != "ascin.coordination" || job.candidate.is_some()
        || !receipt.result.as_ref().is_some_and(|r| {
            r["scratch_owned"] == true && r["commit"].as_str().is_some_and(|pin| {
                commit.is_none_or(|expected| pin == expected)
                    && job.source_commits.get("coordination-source").is_some_and(|oid| oid.as_str() == pin)
            })
        })
    {
        return Err("a settled invocation-owned build at the disposable source pin is required".into());
    }
    let cancelled: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM cancelled_jobs WHERE job=?1)", [id], |r| r.get(0),
    )?;
    if cancelled {
        return Err("disposable build job was cancelled".into());
    }
    Ok(receipt)
}

fn verify_selection(state: &Path, input: &Cleanup) -> Result<()> {
    let host = env::var_os("ASCIN_HOST_ROOT").ok_or("launcher host required")?;
    let host = Path::new(&host);
    let journal: Value = serde_json::from_slice(&fs::read(host.join("journal.json"))?)?;
    let selected = &journal["selected"];
    let dataset = selected["dataset_id"].as_str().ok_or("selected dataset missing")?;
    crate::validate_id(dataset).map_err(|e| e.1)?;
    if fs::canonicalize(host)? != input.host
        || !journal["pending"].is_null()
        || selected["release_id"] != input.release
        || selected["generation"] != input.generation
        || selected["artifact_sha256"] != input.artifact_sha256
        || env::var("ASCIN_SERVING_SOURCE").ok().as_deref() != Some(input.commit.as_str())
        || fs::canonicalize(host.join("datasets").join(dataset))?.as_path() != state
    {
        return Err("scratch cleanup requires the exact serving disposable selection".into());
    }
    Ok(())
}

fn verify_text(db: &Connection, state: &Path, run: &str, label: &str, reference: &Value) -> Result<()> {
    let id = format!("{run}-{label}");
    let receipt = store::receipt(db, &id)?.ok_or("missing retained text receipt")?;
    if receipt.state != "succeeded" || receipt.tool != "artifact.put.v1"
        || receipt.job.as_ref().map(|j| j.id.as_str()) != Some(run)
        || receipt.result.as_ref() != Some(reference)
    {
        return Err("retained text receipt differs from the disposable handoff".into());
    }
    artifacts::read(db, state, &id, reference)?;
    Ok(())
}

fn verify_target(state: &Path, build: &str, digest: &str) -> Result<()> {
    let root = build_scratch(state, build);
    let binary = root.join("release/ascin");
    if fs::canonicalize(&root)? != root
        || fs::canonicalize(&binary)? != binary
        || !fs::symlink_metadata(&binary)?.is_file()
    {
        return Err("disposable scratch does not contain the owned build executable".into());
    }
    artifacts::verified(&binary, digest)?;
    Ok(())
}

fn reclaim(state: &Path, build: &str, digest: &str, retain: impl FnOnce() -> Result<()>) -> Result<bool> {
    let dir = state.join("artifacts");
    artifacts::verified(&dir.join(digest), digest)
        .map_err(|error| format!("retained build artifact unavailable: {error}"))?
        .sync_all()?;
    fs::File::open(dir)?.sync_all()?;
    retain()?;
    remove_build_scratch(state, build)
}

pub fn reclaim_batch(args: &[std::ffi::OsString]) -> Result<()> {
    let [dataset, build, digest] = args else {
        return Err("expected a batch dataset, build receipt and artifact digest".into());
    };
    let build=build.to_str().ok_or("invalid batch build receipt")?;
    crate::validate_id(build).map_err(|e| e.1)?;
    let digest=digest.to_str().ok_or("invalid batch artifact digest")?;
    if digest.len()!=64 || !digest.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)) {
        return Err("invalid batch artifact digest".into());
    }
    let dataset=fs::canonicalize(dataset)?;
    let path=build_scratch(&dataset,build);
    match fs::symlink_metadata(&path) {
        Ok(_) => verify_target(&dataset,build,digest)?,
        Err(error) if error.kind()==io::ErrorKind::NotFound => (),
        Err(error) => return Err(error.into()),
    }
    reclaim(&dataset,build,digest,|| Ok(()))?;
    Ok(())
}

fn clean(db: &Connection, state: &Path, input: &Cleanup) -> Result<Value> {
    crate::validate_id(&input.verification).map_err(|e| e.1)?;
    crate::validate_id(&input.publication).map_err(|e| e.1)?;
    if !digest_name(&input.artifact_sha256, 64) {
        return Err("invalid retained build digest".into());
    }
    verify_selection(state, input)?;
    let key = format!("{:x}", Sha256::digest(serde_json::to_vec(&[ISSUE, input.publication.as_str()])?));
    let run = format!("scratch-{}", &key[..32]);
    verify_text(db, state, &run, "patch", &input.patch)?;
    verify_text(db, state, &run, "regression", &input.regression)?;

    let owned = format!("{run}-owned");
    let neighbor = format!("{run}-neighbor");
    for build in [&owned, &neighbor] {
        if settled_build(db, build, Some(&input.commit))?.artifact_sha256.as_deref()
            != Some(input.artifact_sha256.as_str())
        {
            return Err("disposable build artifact differs from the selected release".into());
        }
    }
    verify_target(state, &neighbor, &input.artifact_sha256)?;

    // Save the observed pre-removal state before unlinking anything. A retry can
    // report the same observation even if the first reply was lost after removal.
    let intent = state.join(format!("{run}.json"));
    let saved = json!({"handoff":input, "owned":owned, "neighbor":neighbor});
    let recorded = match fs::read(&intent) {
        Ok(bytes) if serde_json::from_slice::<Value>(&bytes)? == saved => true,
        Ok(_) => return Err("scratch cleanup retry changed its evidence".into()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => false,
        Err(error) => return Err(error.into()),
    };
    let exists = match fs::symlink_metadata(build_scratch(state, &owned)) {
        Ok(_) => true,
        Err(error) if error.kind() == io::ErrorKind::NotFound => false,
        Err(error) => return Err(error.into()),
    };
    if exists {
        verify_target(state, &owned, &input.artifact_sha256)?;
        if !reclaim(state, &owned, &input.artifact_sha256, || {
            if !recorded {
                let pending = intent.with_extension("tmp");
                let mut file = fs::File::create(&pending)?;
                file.write_all(&serde_json::to_vec(&saved)?)?;
                file.sync_all()?;
                fs::rename(pending, &intent)?;
                fs::File::open(state)?.sync_all()?;
            }
            Ok(())
        })? {
            return Err("owned build scratch disappeared during cleanup".into());
        }
    } else if !recorded {
        return Err("owned build scratch was absent before cleanup".into());
    }
    match fs::symlink_metadata(build_scratch(state, &owned)) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
        Ok(_) => return Err("owned build scratch remains after cleanup".into()),
    }
    verify_target(state, &neighbor, &input.artifact_sha256)?;
    Ok(json!({
        "state":"removed", "build":owned, "other_build":neighbor, "artifact_sha256":input.artifact_sha256,
        "owned_scratch_before": true, "owned_scratch_after": false, "other_scratch_preserved": true,
    }))
}

pub async fn host(
    Extension(actor): Extension<Actor>,
    RoutePath(issue): RoutePath<String>,
) -> std::result::Result<Json<Value>, HttpError> {
    if !matches!(actor, Actor::Operator) || issue != ISSUE {
        return Err(forbidden());
    }
    let root = env::var_os("ASCIN_HOST_ROOT").ok_or_else(|| internal("launcher host required"))?;
    let root = fs::canonicalize(root).map_err(internal)?;
    Ok(Json(json!({"host":root})))
}

pub async fn cleanup(
    State(hub): State<Hub>, Extension(actor): Extension<Actor>,
    RoutePath(issue): RoutePath<String>, Json(input): Json<Cleanup>,
) -> std::result::Result<Json<Value>, HttpError> {
    if !matches!(actor, Actor::Operator) || issue != ISSUE {
        return Err(forbidden());
    }
    let db = hub.db.lock().unwrap();
    writable(&db)?;
    clean(&db, &hub.state, &input)
        .map(Json).map_err(|error| (StatusCode::CONFLICT, error.to_string()))
}

pub async fn retained_build(
    State(hub): State<Hub>, Extension(actor): Extension<Actor>,
    RoutePath((issue, id)): RoutePath<(String, String)>,
) -> std::result::Result<([(header::HeaderName, &'static str); 1], Vec<u8>), HttpError> {
    if !matches!(actor, Actor::Operator) || issue != ISSUE || !probe_build_id(&id) {
        return Err(forbidden());
    }
    let digest = {
        let db = hub.db.lock().unwrap();
        settled_build(&db, &id, None).map_err(internal)?.artifact_sha256
            .filter(|digest| digest_name(digest, 64))
            .ok_or_else(|| internal("missing retained build digest"))?
    };
    let mut artifact = artifacts::verified(&hub.state.join("artifacts").join(&digest), &digest)
        .map_err(internal)?;
    let mut bytes = Vec::new();
    artifact.read_to_end(&mut bytes).map_err(internal)?;
    Ok(([(header::CONTENT_TYPE, "application/octet-stream")], bytes))
}

pub(crate) fn run() -> Result<()> {
    let digest: String = serde_json::from_reader(io::stdin().lock())?;
    if !digest_name(&digest, 64) {
        return Err("invalid retained build digest".into());
    }
    // The native receiver supplies a fresh private directory for this refusal.
    // The successful build is cleaned through the serving API in its own dataset.
    let fixture = env::current_dir()?.canonicalize()?.join("missing");
    fs::create_dir(&fixture)?;
    fs::create_dir(fixture.join("artifacts"))?;
    let build = "missing-evidence";
    let scratch = build_scratch(&fixture, build);
    fs::create_dir_all(&scratch)?;
    fs::write(scratch.join("marker"), b"keep")?;
    let refused = match reclaim(&fixture, build, &digest, || Err("evidence gate bypassed".into())) {
        Err(error) if error.to_string().starts_with("retained build artifact unavailable:") => error,
        Err(error) => return Err(error),
        Ok(_) => return Err("cleanup accepted missing retained evidence".into()),
    };
    if fs::read(scratch.join("marker"))?.as_slice() != b"keep" {
        return Err("refusal changed the fixture's scratch".into());
    }
    println!("{}", json!({
        "missing_evidence_refused": true, "missing_evidence_scratch_preserved": true,
        "refusal": refused.to_string(),
    }));
    Ok(())
}
