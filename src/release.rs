use crate::store::{Result, Work};
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File},
    io::{self, Read},
    path::{Path, PathBuf},
    process::{Command, Stdio},
    sync::Mutex,
};

const PUBLISH: &str = "release.publish.v1";
const PUBLISH_COMPONENTS: &str = "release.publish.v2";
const TARGET: &str = "linux-x86_64";

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Request {
    check: String,
    build: String,
    target: String,
    schema_version: u32,
    #[serde(default)]
    compatible_from_schemas: Vec<u32>,
    host_protocol: Option<String>,
    #[serde(default)]
    migrations: Vec<String>,
    previous_release: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    migration_patch: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    components: Option<Value>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Validation {
    release_id: String,
}

#[derive(Serialize)]
pub struct PublicationReference {
    release_id: String,
    source_commit: String,
    manifest_sha256: String,
    artifact_sha256: String,
    previous_release: Option<String>,
}

pub fn job_publications(
    db: &Connection,
    job: &str,
) -> rusqlite::Result<Vec<PublicationReference>> {
    let mut stmt = db.prepare(
        "SELECT id, json_extract(result, '$.manifest.source.commit'),
                json_extract(result, '$.manifest_sha256'),
                json_extract(result, '$.manifest.artifact_sha256'),
                json_extract(result, '$.manifest.previous_release')
         FROM calls WHERE job=?1 AND tool IN (?2,?3) AND state='succeeded'
         ORDER BY rowid",
    )?;
    let rows = stmt.query_map(params![job, PUBLISH, PUBLISH_COMPONENTS], |row| {
        Ok(PublicationReference {
            release_id: row.get(0)?,
            source_commit: row.get(1)?,
            manifest_sha256: row.get(2)?,
            artifact_sha256: row.get(3)?,
            previous_release: row.get(4)?,
        })
    })?;
    rows.collect()
}

fn local_publication(db: &Connection, id: &str) -> Result<Option<Value>> {
    let raw: Option<String> = db
        .query_row(
            "SELECT result FROM calls WHERE id=? AND tool IN (?,?) AND state='succeeded'",
            params![id, PUBLISH, PUBLISH_COMPONENTS],
            |row| row.get(0),
        )
        .optional()?;
    raw.map(|s| serde_json::from_str(&s))
        .transpose()
        .map_err(Into::into)
}

// A native receiver can take custody of a signed baseline published by another hub.
// It attests the host signature and serving selection before writing this immutable object.
fn selected_baseline(db: &Connection, id: &str) -> Result<Option<Value>> {
    let key = format!("release-base-{:.48}", format!("{:x}", Sha256::digest(id.as_bytes())));
    let fields: Option<String> = db.query_row(
        "SELECT fields FROM instances WHERE id=?1 AND kind='signed-release-baseline'
         AND owner='operator' AND schema_revision=1 AND revision=1",
        [key], |row| row.get(0),
    ).optional()?;
    let Some(fields) = fields else { return Ok(None); };
    let fields: Value = serde_json::from_str(&fields)?;
    let record = &fields["record"];
    let origin = &fields["provenance"];
    let manifest = &record["manifest"];
    let hash = |v: &Value| -> Result<String> {
        Ok(format!("{:x}", Sha256::digest(serde_json::to_vec(v)?)))
    };
    let sha256 = |v: &Value| v.as_str().is_some_and(|s| s.len() == 64
        && s.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)));
    if record["release_id"] != id || manifest["target"] != TARGET || manifest["version"] != 1
        || !sha256(&manifest["artifact_sha256"]) || record["manifest_sha256"] != hash(manifest)?
        || origin["release_evidence_sha256"] != hash(record)? || !sha256(&origin["approval_sha256"])
        || !sha256(&origin["signer_sha256"]) || origin["generation"].as_u64().unwrap_or(0) == 0
        || ["host_id", "hub_id", "transaction_id"].iter().any(|key|
            !origin[key].as_str().is_some_and(|value| crate::validate_id(value).is_ok()))
        || !record["validations"].as_array().is_some_and(|rows| rows.iter().any(|v| {
            let proof = &v["evidence"];
            v["state"] == "succeeded" && proof["release_id"] == id
                && proof["artifact_sha256"] == manifest["artifact_sha256"]
                && proof["manifest_sha256"] == record["manifest_sha256"]
                && proof["smoke"]["schema_version"].as_u64().is_some_and(|schema|
                    schema > 0 && manifest["schema_version"] == schema)
        }))
    {
        return Err("signed baseline evidence differs from the confirmed release".into());
    }
    Ok(Some(record.clone()))
}

fn manifest(db: &Connection, id: &str) -> Result<Option<Value>> {
    match local_publication(db, id)? {
        Some(record) => Ok(Some(record)),
        None => selected_baseline(db, id),
    }
}

pub fn lookup(db: &Connection, id: &str) -> Result<Option<Value>> {
    let Some(mut record) = local_publication(db, id)? else {
        return selected_baseline(db, id);
    };
    record["validations"] = related_calls(db, id, "release.validate.v1")?;
    let checks = related_calls(db, id, "release.check-edit.v1")?;
    if checks.as_array().is_some_and(|v| !v.is_empty()) {
        record["editor_checks"] = checks;
    }
    record["rehearsals"] = related_calls(db, id, "migration.rehearse.v1")?;
    Ok(Some(record))
}

fn related_calls(db: &Connection, id: &str, tool: &str) -> Result<Value> {
    let mut stmt = db.prepare(
        "SELECT id,state,detail,result FROM calls WHERE tool=?2
         AND json_extract(input,'$.release_id')=?1 ORDER BY rowid",
    )?;
    let rows = stmt.query_map(params![id, tool], |r| {
        Ok((
            r.get::<_, String>(0)?,
            r.get::<_, String>(1)?,
            r.get::<_, Option<String>>(2)?,
            r.get::<_, Option<String>>(3)?,
        ))
    })?;
    let mut validations = Vec::new();
    for row in rows {
        let (invocation, state, detail, result) = row?;
        let evidence = result
            .as_deref()
            .map(serde_json::from_str::<Value>)
            .transpose()?;
        validations.push(
            json!({"invocation":invocation,"state":state,"detail":detail,"evidence":evidence}),
        );
    }
    Ok(json!(validations))
}

fn evidence(
    db: &Connection,
    id: &str,
    tool: &str,
    source: &Path,
    commit: &str,
) -> Result<Option<String>> {
    let artifact = db
        .query_row(
            "SELECT c.artifact_sha256 FROM calls c
         JOIN job_tool_sources s ON s.job=c.job AND s.tool=c.tool
         JOIN job_source_commits p ON p.job=c.job AND p.role='coordination-source'
         WHERE c.id=? AND c.tool=? AND c.state='succeeded' AND s.path=? AND p.commit_id=?",
            params![id, tool, source.to_str(), commit],
            |r| r.get(0),
        )
        .optional()?
        .ok_or_else(|| {
            format!(
                "{tool} receipt must be successful and match the release job's repository and pin"
            )
        })?;
    Ok(artifact)
}

/// Runtime-partitioned tests apply to candidate-bound release and batch jobs.
// Operator-built release jobs require the same runtime qualification as candidate jobs.
pub(crate) fn is_candidate_release(db: &Connection, call: &str) -> rusqlite::Result<bool> {
    db.query_row(
        "SELECT EXISTS(SELECT 1 FROM calls c JOIN jobs j ON j.id=c.job WHERE c.id=?
         AND j.job_type IN ('ascin.build-release.v1','ascin_maintenance_batch'))",
        [call], |row| row.get(0),
    )
}

/// A pinned runtime policy remains mandatory if the host loses its enrollment.
pub(crate) fn requires_partitioned_check(repository: &Path, commit: &str) -> Result<bool> {
    Ok(std::env::var_os("ASCIN_RELEASE_VM_CONFIG").is_some()
        || !crate::git::run(repository, &["ls-tree", commit, "--", "tests/release-runtimes.json"])?.is_empty())
}

pub(crate) fn runtime_profile() -> Result<Value> {
    match std::env::var_os("ASCIN_RELEASE_VM_CONFIG") {
        Some(path) => Ok(serde_json::from_reader(File::open(path)?)?),
        None => Ok(serde_json::json!({})),
    }
}

fn validate_test_partition(result: &Value, profile: &Value, repository: &Path, commit: &str) -> Result<()> {
    let proof = &result["partition"];
    if result["passed"] != true || result["suite"] != "partitioned-release" || result["commit"] != commit
        || proof["version"] != 1 || proof["compiler_runtime"] != "native-sandbox" || proof["commit"] != commit
    {
        return Err("release requires a native-built test inventory for the reviewed commit".into());
    }
    let policy = crate::git::text(repository, &["show", &format!("{commit}:tests/release-runtimes.json")])?;
    let policy_sha256 = format!("{:x}", Sha256::digest(policy.as_bytes()));
    let tree = crate::git::run(repository, &["rev-parse", &format!("{commit}^{{tree}}")])?;
    if proof["fixture_tree"] != tree || proof["policy_sha256"] != policy_sha256 {
        return Err("release test fixtures or runtime policy differ from the reviewed candidate".into());
    }
    let plan: Value = serde_json::from_str(&policy)?;
    validate_test_coverage(proof, &plan, profile)
}

fn validate_test_coverage(proof: &Value, plan: &Value, profile: &Value) -> Result<()> {
    let targets = plan["targets"].as_object().ok_or("invalid release runtime policy")?;
    let harnesses = proof["harnesses"].as_object().ok_or("release check lacks discovered harnesses")?;
    if harnesses.len() != targets.len() {
        return Err("release check and reviewed policy require the same harnesses".into());
    }
    let mut fallbacks = [
        ("container-userns-or-vm", "vm", proof.get("vm_fallback"), false),
        ("container-userns-or-shared-disposable", "shared-disposable", proof.get("shared_disposable_fallback"), false),
    ];
    for (_, _, receipt, _) in fallbacks.iter() {
        if let Some(receipt) = receipt {
            let valid_reason = matches!(
                receipt["reason"].as_str(),
                Some("image-not-enrolled" | "engine-unavailable" | "image-unavailable"
                    | "container-unavailable" | "nested-userns-unavailable")
            );
            if receipt.as_object().map(|fields| fields.len()) != Some(2)
                || receipt["from"] != "container-userns" || !valid_reason
            {
                return Err("release fallback requires a Podman preflight unavailability receipt".into());
            }
        }
    }
    let mut counts = std::collections::BTreeMap::from([
        ("native", 0usize), ("docker", 0), ("container-userns", 0), ("vm", 0),
    ]);
    let mut shared_count = 0;
    for (name, harness) in harnesses {
        let rule = targets.get(name).ok_or("unexpected release test harness")?;
        let file = harness["executable"].as_str().ok_or("release check lacks its compiled harness path")?;
        if !proof["binaries"][file].as_str().is_some_and(|hash| hash.len() == 64 && hash.bytes().all(|b| b.is_ascii_hexdigit())) {
            return Err("release check lacks its compiled harness digest".into());
        }
        let tests = harness["tests"].as_object().ok_or("release check lacks its test inventory")?;
        if rule["tests"].as_object().is_some_and(|required| required.keys().any(|test| !tests.contains_key(test))) {
            return Err("release check omitted a named test from the reviewed policy".into());
        }
        for (test, lane) in tests {
            let required = rule["tests"].get(test).unwrap_or(&rule["default"]);
            let mut expected = required.as_str();
            for (policy, runtime, fallback, used) in &mut fallbacks {
                if required.as_str() == Some(*policy) {
                    expected = if fallback.is_some() {
                        *used = true;
                        Some(*runtime)
                    } else {
                        Some("container-userns")
                    };
                    break;
                }
            }
            if lane.as_str() != expected {
                return Err("release test ran in a different runtime than its reviewed policy".into());
            }
            if lane == "shared-disposable" {
                shared_count += 1;
            } else {
                let count = lane.as_str().and_then(|name| counts.get_mut(name)).ok_or("unknown release test runtime")?;
                *count += 1;
            }
        }
    }
    if fallbacks.iter().any(|(_, _, receipt, used)| receipt.is_some() && (!used || counts["container-userns"] > 0)) {
        return Err("release fallback must match the Podman-first tests that used it".into());
    }
    if shared_count > 0 {
        let receipt = &proof["shared_disposable"];
        let enrolled = &profile["shared_disposable"];
        if receipt.as_object().map(|fields| fields.len()) != Some(6)
            || !["host_id", "hub_id"].iter().all(|key| {
                receipt[key].as_str().is_some_and(|id| crate::validate_id(id).is_ok())
                    && receipt[key] == enrolled[key]
            })
            || !receipt["release"].as_str().is_some_and(|id| crate::validate_id(id).is_ok())
            || receipt["generation"].as_u64().unwrap_or(0) == 0
            || receipt["waited_ms"].as_u64().is_none()
            || !receipt["launcher"].as_str().is_some_and(|sha| sha.len() == 64
                && sha.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)))
        {
            return Err("release tests require the enrolled shared disposable reservation receipt".into());
        }
        counts.insert("shared-disposable", shared_count);
    } else if !proof["shared_disposable"].is_null() {
        return Err("release proof claims an unused shared disposable reservation".into());
    }
    if counts.values().sum::<usize>() == 0 || proof["completed"] != json!(counts) {
        return Err("release check did not complete its required test inventory".into());
    }
    for (lane, receipt_key, profile_key) in [
        ("docker", "docker_image", "docker_image"),
        ("container-userns", "podman_image", "podman_image"),
        ("vm", "vm_image_sha256", "image_sha256"),
    ] {
        let receipt = &proof[receipt_key];
        if counts[lane] == 0 && !receipt.is_null()
            || counts[lane] > 0 && (receipt.as_str().is_none() || receipt != &profile[profile_key])
        {
            return Err(format!("release tests require the enrolled {lane} image receipt").into());
        }
    }
    if counts["container-userns"] > 0 && proof["container_userns_engine"] != "rootless-podman" {
        return Err("nested user namespace tests require the qualified rootless Podman engine".into());
    }
    Ok(())
}

fn artifact(state: &Path, digest: &str) -> Result<PathBuf> {
    if digest.len() != 64
        || !digest
            .bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
    {
        return Err("invalid build artifact SHA-256".into());
    }
    Ok(state.join("artifacts").join(digest))
}

fn verify(path: &Path, digest: &str) -> Result<()> {
    let mut file = File::open(path)?;
    let mut header = [0; 20];
    file.read_exact(&mut header)?;
    let mut hash = Sha256::new();
    hash.update(header);
    io::copy(&mut file, &mut hash)?;
    if format!("{:x}", hash.finalize()) != digest {
        return Err("artifact SHA-256 differs from the build receipt".into());
    }
    // 64-bit little-endian ELF, executable or position-independent executable, x86-64.
    if header[..7] != *b"\x7fELF\x02\x01\x01"
        || !matches!(header[16..18], [2, 0] | [3, 0])
        || header[18..20] != [62, 0]
    {
        return Err("artifact executable format does not match linux-x86_64".into());
    }
    Ok(())
}

fn publish(db: &Mutex<Connection>, state: &Path, work: &Work) -> Result<Value> {
    let request: Request = serde_json::from_value(work.input.clone())?;
    if request.target != TARGET {
        return Err(format!("release target must be {TARGET}").into());
    }
    if request.schema_version == 0
        || request.compatible_from_schemas.contains(&0)
        || request
            .host_protocol
            .as_ref()
            .is_some_and(|s| s.trim().is_empty())
        || request.migrations.iter().any(|s| s.trim().is_empty())
    {
        return Err("invalid schema version or compatibility reference".into());
    }
    let commit = work
        .commit
        .as_deref()
        .ok_or("publication requires a Git pin")?;
    match &request.components {
        Some(components) if work.tool.id == PUBLISH_COMPONENTS
            && components.as_object().is_some_and(|items| items.len() == 1)
            && components["flow"].as_object().is_some_and(|flow| flow.len() == 2)
            && components["flow"]["source"] == commit
            && components["flow"]["sha256"].as_str().is_some_and(|sha| sha.len() == 64
                && sha.bytes().all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))) => {}
        None if work.tool.id == PUBLISH => {}
        _ => return Err("release components must pin an exact Flow digest and matching source commit".into()),
    }
    let digest =
        {
            let db = db.lock().expect("database lock");
            evidence(
                &db,
                &request.check,
                "coordination.check.v1",
                &work.source,
                commit,
            )?;
            if is_candidate_release(&db, &work.id)? && requires_partitioned_check(&work.source, commit)? {
                let profile = runtime_profile()?;
                let raw: String = db.query_row("SELECT result FROM calls WHERE id=?", [&request.check], |row| row.get(0))?;
                validate_test_partition(&serde_json::from_str(&raw)?, &profile, &work.source, commit)?;
            }
            // An artifact-bearing case publication selects its build receipt. Legacy
            // publications and operator-built releases continue using the release builder.
            let case_build: Option<(String, String)> = db.query_row(
            "SELECT CASE WHEN p.tool='case.publish.v1' THEN json_extract(p.result,'$.build') ELSE p.id END,
                    CASE WHEN p.tool='case.publish.v1' THEN json_extract(p.result,'$.artifact_sha256') ELSE p.artifact_sha256 END
             FROM calls c JOIN jobs j ON j.id=c.job JOIN calls p ON p.id=j.candidate
             WHERE c.id=? AND p.state='succeeded' AND (
                (p.tool='case.publish.v1' AND json_type(p.result,'$.build')='text')
                OR p.tool='coordination.preflight-build.v1')",
            [&work.id], |r| Ok((r.get(0)?,r.get(1)?))
        ).optional()?;
            let tool = if let Some((build, _)) = &case_build {
                if &request.build != build {
                    return Err("release build must match the build in the case publication".into());
                }
                "coordination.preflight-build.v1"
            } else {
                "coordination.build.v1"
            };
            let digest = evidence(&db, &request.build, tool, &work.source, commit)?
                .ok_or("build receipt has no executable digest")?;
            if case_build.is_some_and(|(_, expected)| expected != digest) {
                return Err("release artifact differs from the case publication".into());
            }
            if let Some(previous) = &request.previous_release {
                let record = manifest(&db, previous)?.ok_or("previous release is unknown")?;
                if record["manifest"]["target"] != TARGET {
                    return Err("previous release target differs".into());
                }
            }
            digest
        };
    verify(&artifact(state, &digest)?, &digest)?;
    if let Some(patch) = &request.migration_patch {
        if serde_json::to_vec(patch)?.len() > 32768
            || patch["version"] != 1
            || patch["target"]["artifact_sha256"] != digest
            || patch["target"]["schema_version"] != request.schema_version
            || request.previous_release.is_none()
            || patch["base"]["release_id"].as_str() != request.previous_release.as_deref()
        {
            return Err("migration verification patch does not match this release".into());
        }
    }
    let mut body = serde_json::to_value(request)?;
    body["version"] = json!(1);
    body["source"] = json!({"repository": work.source,"commit":commit});
    body["artifact_sha256"] = json!(digest);
    let hash = Sha256::digest(serde_json::to_vec(&body)?);
    Ok(json!({"release_id":work.id,"manifest_sha256":format!("{hash:x}"),"manifest":body}))
}

fn validate(db: &Mutex<Connection>, state: &Path, work: &Work) -> Result<Value> {
    let request: Validation = serde_json::from_value(work.input.clone())?;
    let record = {
        let db = db.lock().expect("database lock");
        let record = manifest(&db, &request.release_id)?.ok_or("unknown release")?;
        let publication_job: String = db.query_row(
            "SELECT job FROM calls WHERE id=?",
            [&request.release_id],
            |r| r.get(0),
        )?;
        let validation_job: String =
            db.query_row("SELECT job FROM calls WHERE id=?", [&work.id], |r| r.get(0))?;
        if publication_job == validation_job {
            return Err("validation requires a separate release job".into());
        }
        record
    };
    let body = &record["manifest"];
    if body["source"]["repository"].as_str() != work.source.to_str() {
        return Err("release source is outside the validation job's binding".into());
    }
    let digest = body["artifact_sha256"]
        .as_str()
        .ok_or("missing artifact SHA-256")?;
    let schema = body["schema_version"]
        .as_u64()
        .ok_or("missing schema version")?;
    let smoke = smoke_candidate(state, work, digest, Some(schema), work.participant)?;
    Ok(json!({"release_id":request.release_id,"manifest_sha256":record["manifest_sha256"],
        "artifact_sha256":digest,"target":TARGET,"smoke":smoke}))
}

fn candidate_schema(db: &Mutex<Connection>, state: &Path, work: &Work) -> Result<Value> {
    let build = work.input["build"].as_str().ok_or("expected reviewed preflight build")?;
    let candidate = {
        let db = db.lock().expect("database lock");
        let job: String = db.query_row("SELECT job FROM calls WHERE id=?", [&work.id], |r| r.get(0))?;
        if !crate::capabilities::accessible(&db, &job, build)? {
            return Err("reviewed build outside the schema check job".into());
        }
        let (_, candidate) = crate::case_check::disposable_build(&db, build)?
            .ok_or("schema inspection requires the retained independently reviewed build")?;
        candidate
    };
    if candidate["commit"].as_str() != work.commit.as_deref() {
        return Err("schema check job pins a different candidate".into());
    }
    let digest = candidate["artifact_sha256"].as_str().ok_or("missing reviewed artifact digest")?;
    let smoke = smoke_candidate(state, work, digest, None, true)?;
    Ok(json!({"build":build,"commit":candidate["commit"],"artifact_sha256":digest,
        "schema_version":smoke["schema_version"],"migration_catalog":smoke["migration_catalog"],"smoke":smoke["receipt"]}))
}

fn smoke_candidate(state: &Path, work: &Work, digest: &str, schema: Option<u64>, isolate: bool)
    -> Result<Value>
{
    let staging = state.join("release-checks");
    fs::create_dir_all(&staging)?;
    let dir = staging.join(&work.id);
    fs::create_dir(&dir)?;
    let result = (|| -> Result<Value> {
        let binary = dir.join("candidate");
        let retained = artifact(state, digest)?;
        verify(&retained, digest)?;
        crate::storage::share(&retained, &dir, "candidate", digest, true, true)?;
        verify(&binary, digest)?;
        let log = File::create(state.join("logs").join(format!("call-{}.log", work.id)))?;
        let mut command = if isolate {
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
                "--tmpfs",
                "/work",
                "--chdir",
                "/work",
                "--ro-bind",
            ])
            .arg(&binary)
            .args(["/candidate", "--", "/usr/bin/python3"]);
            cmd
        } else {
            Command::new("/usr/bin/python3")
        };
        let output = command
            .args(["-I", "-c", include_str!("../utilities/ascin_rehearsal/release_check.py")])
            .arg(if isolate {
                Path::new("/candidate")
            } else {
                &binary
            })
            .arg(schema.map_or_else(|| "discover".to_owned(), |version| version.to_string()))
            .current_dir(&dir)
            .env_clear()
            .env("PATH", std::env::var_os("PATH").ok_or("missing tool PATH")?)
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .stdin(Stdio::null())
            .stderr(log)
            .output()?;
        if !output.status.success() {
            return Err(format!(
                "candidate smoke check failed; see logs/call-{}.log",
                work.id
            )
            .into());
        }
        let smoke = serde_json::from_slice(&output.stdout)?;
        Ok(smoke)
    })();
    fs::remove_dir_all(&dir)?;
    result
}

fn edit_check(db: &Mutex<Connection>, state: &Path, work: &Work) -> Result<Value> {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Case {
        release_id: String,
        before: String,
        patch: String,
        expected: String,
    }
    let check: Case = serde_json::from_value(work.input.clone())?;
    let record = {
        let db = db.lock().expect("database lock");
        let (job, origin): (String, String) = db.query_row(
            "SELECT c.job,p.job FROM calls c,calls p WHERE c.id=? AND p.id=?",
            params![work.id, check.release_id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        if job == origin || !crate::capabilities::accessible(&db, &job, &check.release_id)? {
            return Err("independent test job and release reference required".into());
        }
        manifest(&db, &check.release_id)?.ok_or("unknown release")?
    };
    let digest = record["manifest"]["artifact_sha256"]
        .as_str()
        .ok_or("missing artifact")?;
    let file = artifact(state, digest)?;
    verify(&file, digest)?;
    let dir = state.join("edit-checks").join(&work.id);
    fs::create_dir_all(&dir)?;
    let result = (|| -> Result<Value> {
        let mut command = Command::new("/usr/bin/bwrap");
        command
            .args([
                "--unshare-all",
                "--die-with-parent",
                "--new-session",
                "--clearenv",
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
                "--tmpfs",
                "/work",
                "--chdir",
                "/work",
                "--setenv",
                "HOME",
                "/tmp",
                "--setenv",
                "PATH",
                "/usr/bin:/bin",
                "--ro-bind",
            ])
            .arg(&file)
            .args([
                "/candidate",
                "--",
                "/usr/bin/python3",
                "-IB",
                "-c",
                include_str!("edit_check.py"),
                "/candidate",
            ]);
        let mut child = command
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()?;
        serde_json::to_writer(
            child.stdin.take().ok_or("missing check stdin")?,
            &json!({"before":check.before,"patch":check.patch,"expected":check.expected}),
        )?;
        let out = child.wait_with_output()?;
        if !out.status.success() {
            return Err(String::from_utf8_lossy(&out.stderr).into_owned().into());
        }
        Ok(
            json!({"release":check.release_id,"artifact_sha256":digest,"case":format!("{:x}",Sha256::digest(work.input.to_string())),"outcome":serde_json::from_slice::<Value>(&out.stdout)?}),
        )
    })();
    fs::remove_dir_all(dir)?;
    result
}

pub fn run(db: &Mutex<Connection>, state: &Path, work: &Work) -> Result<Value> {
    match work.tool.id.as_str() {
        "release.check-edit.v1" => edit_check(db, state, work),
        PUBLISH | PUBLISH_COMPONENTS => publish(db, state, work),
        "release.validate.v1" => validate(db, state, work),
        "release.schema.v1" => candidate_schema(db, state, work),
        _ => Err("unknown release operation".into()),
    }
}

#[cfg(test)]
mod release_runtime_tests {
    use super::*;

    #[test]
    fn reviewed_runtime_policy_remains_required_without_host_enrollment() {
        let folder = std::env::temp_dir().join(format!("ascin-release-policy-{}", std::process::id()));
        fs::create_dir(&folder).unwrap();
        let git = |args: &[&str]| crate::git::run(&folder, args).unwrap();
        git(&["init", "--quiet", "--template="]);
        let commit = || git(&["-c", "user.name=Tester", "-c", "user.email=tester@example.invalid",
            "-c", "commit.gpgsign=false", "commit", "--quiet", "--allow-empty", "-m", "reviewed"]);
        commit();
        let legacy = git(&["rev-parse", "HEAD"]);
        fs::create_dir(folder.join("tests")).unwrap();
        fs::write(folder.join("tests/release-runtimes.json"), "{}").unwrap();
        assert_eq!(requires_partitioned_check(&folder, &legacy).unwrap(),
                   std::env::var_os("ASCIN_RELEASE_VM_CONFIG").is_some());
        git(&["add", "tests/release-runtimes.json"]);
        commit();
        fs::remove_file(folder.join("tests/release-runtimes.json")).unwrap();
        assert!(requires_partitioned_check(&folder, "HEAD").unwrap());
        fs::remove_dir_all(folder).unwrap();
    }

    #[test]
    fn publication_requires_every_planned_lane_and_enrolled_image() {
        let image = "sha256:fixture";
        let plan = json!({"targets":{"test:service":{"tests":{"start":"docker","nested":"vm"}}}});
        let profile = json!({"docker_image":image,"image_sha256":"vm-fixture"});
        let proof = json!({
            "completed":{"native":0,"docker":1,"container-userns":0,"vm":1},
            "binaries":{"target/debug/service":"a".repeat(64)},
            "harnesses":{"test:service":{"executable":"target/debug/service","tests":{"start":"docker","nested":"vm"}}},
            "docker_image":image,"vm_image_sha256":"vm-fixture"
        });
        assert!(validate_test_coverage(&proof, &plan, &profile).is_ok());
        let mut changed = proof.clone();
        changed["harnesses"]["test:service"]["tests"].as_object_mut().unwrap().remove("nested");
        changed["completed"]["vm"] = json!(0);
        changed["vm_image_sha256"] = Value::Null;
        assert!(validate_test_coverage(&changed, &plan, &profile).is_err());
        let mut changed = proof.clone();
        changed["harnesses"]["test:service"]["tests"]["start"] = json!("native");
        assert!(validate_test_coverage(&changed, &plan, &profile).is_err());
        let mut nested_plan = plan.clone();
        nested_plan["targets"]["test:service"]["tests"]["nested"] = json!("container-userns");
        let mut nested = proof.clone();
        nested["harnesses"]["test:service"]["tests"]["nested"] = json!("container-userns");
        nested["completed"] = json!({"native":0, "docker":1, "container-userns":1, "vm":0});
        nested["vm_image_sha256"] = Value::Null;
        nested["podman_image"] = json!("qualified");
        let mut with_podman = profile.clone();
        with_podman["podman_image"] = json!("qualified");
        assert!(validate_test_coverage(&nested, &nested_plan, &with_podman).is_err());
        nested["container_userns_engine"] = json!("rootless-podman");
        assert!(validate_test_coverage(&nested, &nested_plan, &with_podman).is_ok());
        let mut changed = profile;
        changed["docker_image"] = json!("changed");
        assert!(validate_test_coverage(&proof, &plan, &changed).is_err());
    }
    fn preferred_fixture(lane: &str) -> (Value, Value, Value) {
        let plan = json!({"targets":{"test:service":{"default":"native", "tests":{
            "nested_a":"container-userns-or-vm", "nested_b":"container-userns-or-vm"}}}});
        let profile = json!({"podman_image":"qualified-podman", "image_sha256":"qualified-vm"});
        let mut proof = json!({
            "completed":{"native":1,"docker":0,"container-userns":0,"vm":0},
            "binaries":{"target/debug/service":"a".repeat(64)},
            "harnesses":{"test:service":{"executable":"target/debug/service", "tests":{
                "ordinary":"native", "nested_a":lane, "nested_b":lane}}}
        });
        proof["completed"][lane] = json!(2);
        if lane == "vm" {
            proof["vm_image_sha256"] = profile["image_sha256"].clone();
            proof["vm_fallback"] = json!({"from":"container-userns", "reason":"nested-userns-unavailable"});
        } else {
            proof["podman_image"] = profile["podman_image"].clone();
            proof["container_userns_engine"] = json!("rootless-podman");
        }
        (proof, plan, profile)
    }

    #[test]
    fn preferred_runtime_requires_podman_or_typed_vm_fallback() {
        for lane in ["container-userns", "vm"] {
            let (proof, plan, profile) = preferred_fixture(lane);
            assert!(validate_test_coverage(&proof, &plan, &profile).is_ok());
            let mut wrong_image = proof.clone();
            wrong_image[if lane == "vm" { "vm_image_sha256" } else { "podman_image" }] = json!("wrong");
            assert!(validate_test_coverage(&wrong_image, &plan, &profile).is_err());
        }
        let (proof, plan, profile) = preferred_fixture("vm");
        for reason in ["image-not-enrolled", "engine-unavailable", "image-unavailable",
                       "container-unavailable", "nested-userns-unavailable"] {
            let mut approved = proof.clone();
            approved["vm_fallback"]["reason"] = json!(reason);
            assert!(validate_test_coverage(&approved, &plan, &profile).is_ok());
        }
        for receipt in [Value::Null, json!({"from":"docker", "reason":"engine-unavailable"}),
                        json!({"from":"container-userns", "reason":"unknown"}),
                        json!({"from":"container-userns"})] {
            let mut changed = proof.clone();
            changed["vm_fallback"] = receipt;
            assert!(validate_test_coverage(&changed, &plan, &profile).is_err());
        }
        let mut missing = proof.clone();
        missing.as_object_mut().unwrap().remove("vm_fallback");
        assert!(validate_test_coverage(&missing, &plan, &profile).is_err());
        let (mut podman, _, _) = preferred_fixture("container-userns");
        podman["vm_fallback"] = proof["vm_fallback"].clone();
        assert!(validate_test_coverage(&podman, &plan, &profile).is_err());
        let mut mixed = proof.clone();
        mixed["harnesses"]["test:service"]["tests"]["nested_b"] = json!("container-userns");
        mixed["completed"]["vm"] = json!(1);
        mixed["completed"]["container-userns"] = json!(1);
        mixed["podman_image"] = profile["podman_image"].clone();
        mixed["container_userns_engine"] = json!("rootless-podman");
        assert!(validate_test_coverage(&mixed, &plan, &profile).is_err());
        let mut strict = plan.clone();
        strict["targets"]["test:service"]["tests"]["nested_b"] = json!("container-userns");
        assert!(validate_test_coverage(&mixed, &strict, &profile).is_err());
    }

    #[test]
    fn shared_fallback_requires_the_reviewed_policy_and_enrolled_reservation() {
        let (mut proof, mut plan, mut profile) = preferred_fixture("vm");
        profile["shared_disposable"] = json!({"host":"/disposable","host_id":"shared","hub_id":"hub"});
        for test in ["nested_a", "nested_b"] {
            plan["targets"]["test:service"]["tests"][test] = json!("container-userns-or-shared-disposable");
            proof["harnesses"]["test:service"]["tests"][test] = json!("shared-disposable");
        }
        proof["completed"]["vm"] = json!(0);
        proof["completed"]["shared-disposable"] = json!(2);
        proof["shared_disposable_fallback"] = proof.as_object_mut().unwrap().remove("vm_fallback").unwrap();
        proof["vm_image_sha256"] = Value::Null;
        proof["shared_disposable"] = json!({"host_id":"shared","hub_id":"hub","release":"baseline",
            "generation":4,"launcher":"a".repeat(64),"waited_ms":120});
        assert!(validate_test_coverage(&proof, &plan, &profile).is_ok());
        let mut changed = proof.clone();
        changed["shared_disposable"]["host_id"] = json!("wrong");
        assert!(validate_test_coverage(&changed, &plan, &profile).is_err());
        let mut changed = proof.clone();
        changed.as_object_mut().unwrap().remove("shared_disposable_fallback");
        assert!(validate_test_coverage(&changed, &plan, &profile).is_err());
        for test in ["nested_a", "nested_b"] {
            plan["targets"]["test:service"]["tests"][test] = json!("shared-disposable");
        }
        assert!(validate_test_coverage(&changed, &plan, &profile).is_ok());
        assert!(validate_test_coverage(&proof, &plan, &profile).is_err());
    }

    #[test]
    fn legacy_runtime_policies_reject_fallback_metadata() {
        for lane in ["native", "vm", "container-userns"] {
            let (mut proof, mut plan, profile) = preferred_fixture(if lane == "native" { "vm" } else { lane });
            for test in ["nested_a", "nested_b"] {
                plan["targets"]["test:service"]["tests"][test] = json!(lane);
                proof["harnesses"]["test:service"]["tests"][test] = json!(lane);
            }
            if lane == "native" {
                proof["completed"]["native"] = json!(3);
                proof["completed"]["vm"] = json!(0);
                proof.as_object_mut().unwrap().remove("vm_image_sha256");
            }
            proof.as_object_mut().unwrap().remove("vm_fallback");
            assert!(validate_test_coverage(&proof, &plan, &profile).is_ok());
            proof["vm_fallback"] = json!({"from":"container-userns", "reason":"engine-unavailable"});
            assert!(validate_test_coverage(&proof, &plan, &profile).is_err());
        }
    }

}
