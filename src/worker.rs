use crate::authoring::ToolRequest;
use crate::store::{self, Result, Tool};
use rusqlite::{params, Connection};
use serde_json::Value;
use std::fs::{self, File};
use std::io::{self, BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::{mpsc::Receiver, Arc, Mutex};

fn archive(binary: &Path, directory: &Path, _id: &str) -> Result<String> {
    crate::storage::archive(binary, directory)
}

fn is_preflight(tool: &str) -> bool {
    matches!(
        tool,
        "coordination.compile.v1" | "coordination.preflight-build.v1"
    )
}

fn execute(
    state: &Path,
    source: &Path,
    id: &str,
    tool: Tool,
    target: PathBuf,
) -> Result<(Option<String>, Option<Value>)> {
    let preflight = is_preflight(&tool.id);
    let log = File::create(state.join("logs").join(format!("call-{id}.log")))?;
    let partitioned_check = tool.program == "@partitioned-release-check";
    let proof_path = source.join(".git").join("release-test-result.json");
    let mut command = if partitioned_check {
        let mut cmd = Command::new("/usr/bin/python3");
        let commit = crate::git::run(source, &["rev-parse", "--verify", "HEAD"])?;
        let profile = crate::release::runtime_profile()?;
        let image = profile["image_sha256"].as_str().unwrap_or("");
        cmd.env("ASCIN_RELEASE_PROOF", &proof_path);
        cmd.args(["-IB", "-c", concat!(include_str!("../flow/disposable_vm.py"),
                                      "\n", include_str!("cargo_namespace.py"),
                                      "\n", include_str!("../utilities/ascin_rehearsal/release_docker_check.py"),
                                      "\n", include_str!("../utilities/ascin_rehearsal/container_isolation.py"),
                                      "\n", include_str!("../utilities/ascin_rehearsal/release_podman_check.py"),
                                      "\n", include_str!("../utilities/ascin_rehearsal/release_vm_check.py")), id, &commit, image]);
        cmd
    } else if tool.program == "@isolated-cargo" {
        let mut cmd = Command::new("/usr/bin/python3");
        cmd.args(["-IB", "-c", concat!(include_str!("cargo_namespace.py"), "\n", include_str!("cargo_worker.py"))]);
        cmd
    } else {
        Command::new(tool.program)
    };
    command
        .args(tool.args)
        .current_dir(source)
        .env("CARGO_TARGET_DIR", &target)
        .env_remove("ASCIN_TOKEN")
        .stdin(Stdio::null())
        .stderr(log.try_clone()?);
    let result = if preflight {
        let mut child = command.stdout(Stdio::piped()).spawn()?;
        let mut diagnostic = String::new();
        let mut log = log;
        let stdout = child.stdout.take().ok_or("missing compile output")?;
        for line in BufReader::new(stdout).lines() {
            use std::io::Write;
            let line = line?;
            writeln!(log, "{line}")?;
            if diagnostic.is_empty() {
                let Ok(message) = serde_json::from_str::<Value>(&line) else {
                    continue;
                };
                let error = &message["message"];
                if message["reason"] == "compiler-message" && error["level"] == "error" {
                    if let Some(rendered) = error["rendered"].as_str() {
                        diagnostic = rendered.chars().take(1600).collect();
                    }
                }
            }
        }
        let status = child.wait()?;
        if !status.success() && diagnostic.is_empty() {
            return Err(format!("compile worker failed; see logs/call-{id}.log").into());
        }
        let result = serde_json::json!({"passed": status.success(), "diagnostic": diagnostic});
        if !status.success() {
            return Ok((None, Some(result)));
        }
        Some(result)
    } else if tool.id == "coordination.check.v1" {
        let mut child = command.stdout(Stdio::piped()).spawn()?;
        let mut log = log;
        let mut tests = std::collections::BTreeMap::new();
        let output = child.stdout.take().ok_or("missing test output")?;
        for line in BufReader::new(output).lines() {
            use std::io::Write;
            let line = line?;
            writeln!(log, "{line}")?;
            if let Some((name, status)) = line.strip_prefix("test ").and_then(|line| line.rsplit_once(" ... ")) {
                if tests.len() < 256 && name.len() <= 240 && matches!(status, "ok" | "ignored") {
                    tests.insert(name.to_owned(), status.to_owned());
                }
            }
        }
        let status = child.wait()?;
        if !status.success() {
            return Err(format!("process returned {status}; see logs/call-{id}.log").into());
        }
        let mut proof = serde_json::json!({"passed":true,"tests":tests});
        if partitioned_check {
            let partition: Value = serde_json::from_reader(File::open(&proof_path)?)?;
            proof["suite"] = "partitioned-release".into();
            proof["partition"] = partition;
        }
        Some(proof)
    } else {
        let status = command.stdout(log).status()?;
        if !status.success() {
            return Err(format!("process returned {status}; see logs/call-{id}.log").into());
        }
        None
    };
    match tool.output_binary {
        Some(name) => {
            let binary = target
                .join("release")
                .join(format!("{name}{}", std::env::consts::EXE_SUFFIX));
            let resolved = fs::canonicalize(&binary)?;
            if !resolved.starts_with(fs::canonicalize(&target)?)
                || !fs::symlink_metadata(&binary)?.is_file()
            {
                return Err("build output outside target or not a regular file".into());
            }
            Ok((
                Some(archive(&resolved, &state.join("artifacts"), id)?),
                result,
            ))
        }
        None => Ok((None, result)),
    }
}

fn json_tool(tool: &Tool, worktree: &Path, request: &ToolRequest) -> Result<Value> {
    let program = if tool.program == "@ascin" {
        // Keep the serving image across atomic replacement, including when an
        // intermediate timeout executable launches this tool.
        #[cfg(target_os = "linux")]
        { PathBuf::from(format!("/proc/{}/exe", std::process::id())) }
        #[cfg(not(target_os = "linux"))]
        { std::env::current_exe()? }
    } else {
        PathBuf::from(&tool.program)
    };
    let mut command = if tool.output_schema.is_some() {
        let mut cmd = Command::new("/usr/bin/python3");
        cmd.args(["-IB", "-c", include_str!("python_worker.py")])
            .arg(&tool.args[1]);
        cmd.env_clear().env("PATH", "/usr/bin:/bin");
        cmd
    } else if tool.protocol.as_deref() == Some(crate::revisions::EXECUTION) {
        let mut command = Command::new("timeout");
        command.args(["--kill-after=1s", "20s"]).arg(program);
        command
            .env_clear()
            .env("PATH", std::env::var_os("PATH").ok_or("missing tool PATH")?);
        command
    } else {
        Command::new(program)
    };
    if tool.output_schema.is_none() {
        command.args(&tool.args);
    }
    let mut child = command
        .current_dir(worktree)
        .env_remove("ASCIN_TOKEN")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    let payload = if tool.output_schema.is_some() {
        serde_json::json!({"commit":request.commit,"input":request.input["input"],"artifacts":request.input["artifacts"],"sources":request.input["sources"]})
    } else {
        serde_json::to_value(request)?
    };
    let written = serde_json::to_writer(child.stdin.take().ok_or("missing tool stdin")?, &payload);
    let output = child.wait_with_output()?;
    if !output.status.success() {
        return Err(format!(
            "tool failed: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        )
        .into());
    }
    written?;
    let reply = serde_json::from_slice(&output.stdout)?;
    if let Some(schema) = &tool.output_schema {
        schema.validate(&reply)?;
    }
    Ok(reply)
}

fn failed_check_output(state: &Path, id: &str) -> Option<String> {
    use std::io::{Read, Seek, SeekFrom};
    const TAIL: u64 = 12 * 1024;
    let mut file = File::open(state.join("logs").join(format!("call-{id}.log"))).ok()?;
    let offset = file.metadata().ok()?.len().saturating_sub(TAIL);
    file.seek(SeekFrom::Start(offset)).ok()?;
    let mut tail = Vec::new();
    file.take(TAIL).read_to_end(&mut tail).ok()?;
    Some(String::from_utf8_lossy(&tail).into_owned())
}

pub fn run(
    db: Arc<Mutex<Connection>>,
    wake: Arc<Mutex<Receiver<()>>>,
    state_dir: PathBuf,
    revisable: bool,
) -> Result<()> {
    let settings_root = std::env::var_os("ASCIN_HOST_ROOT").map(PathBuf::from).unwrap_or_else(|| state_dir.clone());
    let runtime_settings = crate::runtime_settings::RuntimeSettings::load(&settings_root)?;
    let settings = runtime_settings.storage;
    let mut storage_retry = std::time::Instant::now() - std::time::Duration::from_secs(30);
    loop {
        if storage_retry.elapsed() >= std::time::Duration::from_secs(30) {
            let conn = db.lock().expect("database lock");
            crate::storage::resume_held(&conn, &state_dir, &settings)?;
            storage_retry = std::time::Instant::now();
        }
        let next = store::claim_with_storage(&mut *db.lock().expect("database lock"), revisable, &state_dir, &settings, runtime_settings.worker_count)?;
        if let Some(mut work) = next {
            if work.tool.id == crate::project_utilities::REHEARSE {
                // Long rehearsals keep their ordinary invocation, while other
                // native actions continue serving. Admission bounds concurrency
                // using the existing central worker count and storage budget.
                let utility_db = db.clone();
                let utility_state = state_dir.clone();
                std::thread::spawn(move || {
                    if let Err(error) = crate::project_utilities::run(&utility_db, &utility_state, &work) {
                        if let Ok(connection) = utility_db.lock() {
                            let _ = connection.execute(
                                "UPDATE calls SET state='failed',detail=? WHERE id=? AND state='running'",
                                params![error.to_string(), work.id]);
                        }
                    }
                });
                continue;
            }
            let probe_build = work.tool.id == "coordination.build.v1"
                && crate::scratch_probe::probe_build_id(&work.id);
            let candidate_check = work.tool.id == "coordination.check.v1" && work.tool.program == "cargo"
                && crate::release::is_candidate_release(&db.lock().expect("database lock"), &work.id)?;
            if (work.participant || probe_build || candidate_check) && work.tool.program == "cargo" {
                work.tool.program = "@isolated-cargo".into();
            }
            if work.tool.id == "source.apply.v1" {
                let db = db.lock().expect("database lock");
                match crate::native_tool::resolve(&db, &state_dir, &work.id) {
                    Ok(path) => {
                        work.tool.program = path.to_str().ok_or("invalid executable path")?.into()
                    }
                    Err(e) => {
                        db.execute(
                            "UPDATE calls SET state='failed',detail=? WHERE id=?",
                            params![e.to_string(), work.id],
                        )?;
                        continue;
                    }
                }
            }
            let managed = match work.tool.protocol.as_deref() {
                Some(crate::revisions::MANAGEMENT) => {
                    Some(if work.tool.id == "case.check.v1" {
                        crate::case_check::run_with_budget(&db, &state_dir, &work, runtime_settings.source_test_file_bytes)
                    } else {
                        crate::revisions::run(&db, &state_dir, &work)
                    })
                }
                Some(crate::tool_sets::MANAGEMENT) => {
                    Some(crate::tool_sets::run(&db, &state_dir, &work))
                }
                _ => None,
            };
            if let Some(managed) = managed {
                if let Err(error) = managed {
                    db.lock().expect("database lock").execute(
                        "UPDATE calls SET state='failed',detail=? WHERE id=? AND state='running'",
                        params![error.to_string(), work.id],
                    )?;
                }
                continue;
            }
            let release_check = work.tool.id == "coordination.check.v1";
            let check_commit = work.commit.clone();
            let producer = work.tool.id == crate::tool_sets::PRODUCER;
            let consumer = work.tool.id == crate::tool_sets::CONSUMER;
            let original = if producer || consumer {
                Some(work.input.clone())
            } else {
                None
            };
            let mut result = if work.tool.protocol.as_deref() == Some("release.v1") {
                crate::release::run(&db, &state_dir, &work).map(|reply| (None, Some(reply)))
            } else if work.tool.protocol.as_deref() == Some("migration.v1") {
                crate::migration::run(&db, &state_dir, &work).map(|reply| (None, Some(reply)))
            } else {
                crate::artifacts::input(&db, &state_dir, &work.id, &work.tool, work.input).and_then(
                    |input| {
                        if candidate_check && crate::release::requires_partitioned_check(
                            &work.source, work.commit.as_deref().ok_or("candidate release lacks its source pin")?,
                        )? {
                            work.tool.program = "@partitioned-release-check".into();
                        } else if work.participant && release_check && work.tool.program == "@isolated-cargo" {
                            work.tool.args.extend(["--", "--skip", "enrolled_linux_host_"].map(String::from));
                        }
                        execute_worktree(
                            &state_dir,
                            work.source,
                            work.commit,
                            &work.id,
                            work.tool,
                            input,
                        )
                    },
                )
            };
            if let (Some(original), Ok((_, Some(output)))) = (&original, &result) {
                if producer {
                    match crate::tool_sets::start_child(
                        &mut db.lock().expect("database lock"),
                        &work.id,
                        original,
                        output,
                    ) {
                        Ok(()) => continue,
                        Err(error) => result = Err(error),
                    }
                } else if let Err(error) = crate::tool_sets::verify_consumer(original, output) {
                    result = Err(error);
                }
            }
            let (state, detail, digest, reply) = match result {
                Ok((digest, reply)) => ("succeeded", None, digest, reply),
                Err(err) => {
                    // Keep bounded process diagnostics on the original scoped receipt.
                    // The native receiver carries its ID to the recovering assignment.
                    let diagnostics = if release_check {
                        failed_check_output(&state_dir, &work.id).map(|output|
                            serde_json::json!({"passed":false, "commit":check_commit, "output":output}))
                    } else {
                        None
                    };
                    ("failed", Some(err.to_string()), None, diagnostics)
                },
            };
            let mut conn = db.lock().expect("database lock");
            let tx = conn.transaction()?;
            tx.execute(
                "UPDATE calls SET state=?,detail=?,artifact_sha256=?,result=? WHERE id=?",
                params![state, detail, digest, reply.map(|v| v.to_string()), work.id],
            )?;
            if consumer {
                crate::tool_sets::settle_parent(&tx, &work.id)?;
            }
            tx.commit()?;
        } else {
            match wake.lock().expect("worker wake lock").recv_timeout(std::time::Duration::from_secs(30)) {
                Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => return Ok(()),
                _ => (),
            }
        }
    }
}

pub(crate) fn build_scratch(state: &Path, id: &str) -> PathBuf {
    state.join("build").join(format!("call-{id}"))
}

pub(crate) fn remove_build_scratch(state: &Path, id: &str) -> Result<bool> {
    let path = build_scratch(state, id);
    let metadata = match fs::symlink_metadata(&path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            return Ok(false);
        }
        Err(error) => return Err(error.into()),
    };
    if !metadata.is_dir() || fs::canonicalize(&path)? != path {
        return Err("build scratch is not an owned directory".into());
    }
    // A build's private namespace is gone. Also refuse host mounts within its scratch.
    let mut encoded = Vec::new();
    for byte in path.as_os_str().as_encoded_bytes() {
        match byte {
            b' ' => encoded.extend_from_slice(br"\040"),
            b'\t' => encoded.extend_from_slice(br"\011"),
            b'\n' => encoded.extend_from_slice(br"\012"),
            b'\\' => encoded.extend_from_slice(br"\134"),
            byte => encoded.push(*byte),
        }
    }
    let mounts = fs::read("/proc/self/mountinfo")?;
    let mounted = mounts
        .split(|&b| b == b'\n')
        .filter_map(|line| line.split(|&b| b == b' ').nth(4))
        .any(|mount| {
            mount == encoded.as_slice()
                || mount
                    .strip_prefix(encoded.as_slice())
                    .is_some_and(|suffix| suffix.starts_with(b"/"))
        });
    if mounted {
        return Err("build scratch contains a host mount".into());
    }
    fs::remove_dir_all(path)?;
    Ok(true)
}

pub(crate) fn execute_worktree(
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
                    Some(crate::revisions::EXECUTION) => {
                        let path_in_repository =
                            tool.args.get(1).ok_or("missing registered entry point")?;
                        let entry =
                            crate::git::run(path, &["ls-tree", "HEAD", "--", path_in_repository])?;
                        if !["100644 blob ", "100755 blob "]
                            .iter()
                            .any(|prefix| entry.starts_with(prefix))
                        {
                            return Err(
                                "implementation entry point must be a tracked regular file".into(),
                            );
                        }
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
                    None => {
                        let isolated_check =
                            tool.id == "coordination.check.v1" && tool.program == "@isolated-cargo"
                                && tool.args.last().is_some_and(|arg| arg == "enrolled_linux_host_");
                        // Keep executable build targets until their handoff. Other targets
                        // leave with the checkout, in an untracked private directory.
                        let checkout_target = || path.join(".git").join("target");
                        let build_target = if is_preflight(&tool.id) {
                            if tool.id == "coordination.compile.v1" {
                                checkout_target()
                            } else {
                                build_scratch(state_dir, id)
                            }
                        } else {
                            if tool.output_binary.is_some() {
                                build_scratch(state_dir, id)
                            } else {
                                checkout_target()
                            }
                        };
                        let owns_scratch = build_target.starts_with(&target);
                        if owns_scratch {
                            fs::create_dir_all(&target)?;
                        }
                        fs::create_dir(&build_target)?;
                        let (digest, mut result) =
                            execute(state_dir, path, id, tool, build_target)?;
                        if owns_scratch && digest.is_some() {
                            result.get_or_insert_with(|| serde_json::json!({}))["scratch_owned"] =
                                true.into();
                        }
                        if let Some(result) = result.as_mut() {
                            result["commit"] = oid.as_str().into();
                        }
                        let evidence = isolated_check.then(|| serde_json::json!({"suite":"isolated-build","separate_host_suite":"enrolled_linux_host_"}));
                        Ok((digest, evidence.or(result)))
                    }
                }
            })
        }
        None if tool.protocol.is_some() => Err("source tool requires a pinned job".into()),
        None => execute(state_dir, &source, id, tool, target),
    }
}
