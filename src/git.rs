use crate::store::Result;
use std::collections::BTreeMap;
use std::fs;
use std::io::Write;
use std::path::Path;
use std::process::{Command, Stdio};

pub(crate) fn text(directory: &Path, args: &[&str]) -> Result<String> {
    let output = command(directory).args(args).output()?;
    if !output.status.success() {
        return Err(format!("git: {}", String::from_utf8_lossy(&output.stderr).trim()).into());
    }
    Ok(String::from_utf8(output.stdout)?)
}

fn command(directory: &Path) -> Command {
    let mut command = Command::new("git");
    // A caller that started ascin from a Git hook or worktree must not redirect this operation.
    for name in [
        "GIT_DIR",
        "GIT_WORK_TREE",
        "GIT_COMMON_DIR",
        "GIT_INDEX_FILE",
        "GIT_OBJECT_DIRECTORY",
        "GIT_ALTERNATE_OBJECT_DIRECTORIES",
        "GIT_NAMESPACE",
    ] {
        command.env_remove(name);
    }
    command
        .current_dir(directory)
        .env("GIT_NO_REPLACE_OBJECTS", "1")
        .env("GIT_TERMINAL_PROMPT", "0")
        .env_remove("ASCIN_TOKEN")
        .stdin(Stdio::null());
    command
}

pub(crate) fn run(directory: &Path, args: &[&str]) -> Result<String> {
    Ok(text(directory, args)?.trim_end().to_owned())
}

/// Publish only while the integration branch has the reviewed tree and its observed tip is stable.
pub fn publish_checked(
    repo: &Path,
    branch: &str,
    base: &str,
    reference: &str,
    commit: &str,
) -> Result<()> {
    use std::io::Write;
    let tip = run(
        repo,
        &["rev-parse", "--verify", &format!("{branch}^{{commit}}")],
    )?;
    if tip != base {
        let tip_tree = run(repo, &["rev-parse", "--verify", &format!("{tip}^{{tree}}")])?;
        let base_tree = run(
            repo,
            &["rev-parse", "--verify", &format!("{base}^{{tree}}")],
        )?;
        if tip_tree != base_tree {
            return Err("integration branch contents differ from the reviewed base".into());
        }
    }
    let mut child = command(repo)
        .args(["update-ref", "--stdin", "-z"])
        .stdin(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    let mut input = child.stdin.take().ok_or("missing git transaction input")?;
    let sent = write!(
        input,
        "verify {branch}\0{tip}\0create {reference}\0{commit}\0"
    );
    drop(input);
    let result = child.wait_with_output()?;
    if !result.status.success() {
        return Err(format!(
            "checked publication failed: {}",
            String::from_utf8_lossy(&result.stderr)
        )
        .into());
    }
    sent?;
    Ok(())
}

pub fn check_pin(repo: &Path, oid: &str) -> Result<()> {
    if run(
        repo,
        &[
            "rev-parse",
            "--verify",
            &format!("refs/ascin/pins/{oid}^{{commit}}"),
        ],
    )? != oid
    {
        return Err("candidate retention reference changed".into());
    }
    Ok(())
}

pub fn retain(repo: &Path, branch: &str) -> Result<String> {
    if !repo.join(".git").exists() || !branch.starts_with("refs/heads/") {
        return Err("expected a registered Git checkout and local branch".into());
    }
    let revision = format!("{branch}^{{commit}}");
    let oid = run(repo, &["rev-parse", "--verify", &revision])?;
    if !matches!(oid.len(), 40 | 64) || !oid.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err("Git returned an invalid commit ID".into());
    }
    // Content-addressed names make retries, concurrent jobs and a DB rollback harmless.
    let retained = format!("refs/ascin/pins/{oid}");
    run(repo, &["update-ref", &retained, &oid])?;
    Ok(oid)
}

pub fn checkout(repo: &Path, destination: &Path, oid: &str) -> Result<()> {
    // The caller owns a fresh directory for this invocation.
    let retained = format!("refs/ascin/pins/{oid}");
    let format = if oid.len() == 64 {
        "--object-format=sha256"
    } else {
        "--object-format=sha1"
    };
    run(destination, &["init", "--quiet", format])?;
    run(
        destination,
        &[
            "fetch",
            "--quiet",
            "--no-tags",
            "--no-recurse-submodules",
            "--depth=1",
            "--",
            repo.to_str().ok_or("repository path requires UTF-8")?,
            &retained,
        ],
    )?;
    run(destination, &["checkout", "--quiet", "--detach", oid])?;
    Ok(())
}

pub fn with_checkout<T>(
    root: &Path,
    id: &str,
    repo: &Path,
    oid: &str,
    action: impl FnOnce(&Path) -> Result<T>,
) -> Result<T> {
    fs::create_dir_all(root)?;
    let path = root.join(format!("call-{id}"));
    fs::create_dir(&path)?;
    let result = checkout(repo, &path, oid).and_then(|()| action(&path));
    if let Err(error) = fs::remove_dir_all(&path) {
        eprintln!("scratch checkout {} needs cleanup: {error}", path.display());
    }
    result
}

/// A different host commit can represent the same installed tree as canonical main.
pub fn covers(repo: &Path, head: &str, serving: &str) -> Result<bool> {
    check_pin(repo, head)?;
    check_pin(repo, serving)?;
    if run(repo, &["rev-parse",&format!("{head}^{{tree}}")])?
        == run(repo, &["rev-parse",&format!("{serving}^{{tree}}")])?
    {
        return Ok(true);
    }
    let status=command(repo).args(["merge-base","--is-ancestor",serving,head]).status()?;
    match status.code() {
        Some(0) => Ok(true),
        Some(1) => Ok(false),
        _ => Err("could not compare canonical and installed source history".into()),
    }
}

/// Apply each independently reviewed delta to the selected production source, in frozen order.
/// An alternate index keeps the integration branch, work tree and user's index untouched.
pub fn compose(
    repo: &Path,
    index: &Path,
    selected: &str,
    members: &[(String, String)],
) -> Result<String> {
    match compose_with_installed(repo,index,selected,None,members,None)? {
        Composition::Complete { commit, .. } => Ok(commit),
        Composition::Conflict { .. } => Err("unexpected managed conflict".into()),
    }
}

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct ConflictRepair {
    checkpoint: String,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    files: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    blobs: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    edits: BTreeMap<String, Vec<ConflictEdit>>,
}

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct ConflictEdit {
    start: usize,
    end: usize,
    text: String,
}

pub(crate) const BATCH_CONFLICT_FILE_BYTES: usize = 8 * 1024 * 1024;
pub(crate) const BATCH_CONFLICT_TOTAL_BYTES: usize = 16 * 1024 * 1024;
pub(crate) const BATCH_CONFLICT_READ_BYTES: usize = 32 * 1024;
pub(crate) const BATCH_REPAIR_ARTIFACT_BYTES: usize = 512 * 1024;
const CONFLICT_MANIFEST: &str = "Ascin conflict manifest v1\n";

pub(crate) fn conflict_manifest(repo: &Path, checkpoint: &str) -> Result<serde_json::Value> {
    check_pin(repo, checkpoint)?;
    let message = text(repo, &["show", "-s", "--format=%B", checkpoint])?;
    let body = message.strip_prefix(CONFLICT_MANIFEST).ok_or("source pin is not a retained conflict checkpoint")?;
    Ok(serde_json::from_str(body.trim())?)
}

fn conflict_budget(path: &str, observed: usize, limit: usize, resource: &str) -> Result<()> {
    if observed > limit {
        return Err(format!("composition resource limit: path={path} resource={resource} observed={observed} limit={limit}; retained member source pins remain readable; Mediator must authorize a narrower repair or resource policy").into());
    }
    Ok(())
}

#[derive(serde::Serialize)]
#[serde(untagged)]
enum Composition {
    Complete { kind: &'static str, commit: String },
    Conflict {
        kind: &'static str,
        checkpoint: String,
        delta: String,
        paths: Vec<String>,
        files: serde_json::Value,
        budgets: serde_json::Value,
    },
}

fn batch_commit(repo: &Path, tree: &str, parent: &str, message: &str) -> Result<String> {
    let output = command(repo)
        .env("GIT_AUTHOR_NAME", "Ascin")
        .env("GIT_AUTHOR_EMAIL", "ascin@localhost")
        .env("GIT_COMMITTER_NAME", "Ascin")
        .env("GIT_COMMITTER_EMAIL", "ascin@localhost")
        .env("GIT_AUTHOR_DATE", "@946684800 +0000")
        .env("GIT_COMMITTER_DATE", "@946684800 +0000")
        .args(["-c", "commit.gpgsign=false", "commit-tree", tree, "-p", parent, "-m", message])
        .output()?;
    if !output.status.success() {
        return Err("could not retain the batch tree".into());
    }
    let commit = String::from_utf8(output.stdout)?.trim().to_owned();
    run(repo, &["update-ref", &format!("refs/ascin/pins/{commit}"), &commit])?;
    Ok(commit)
}

fn set_batch_blob(repo: &Path, index: &Path, path: &str, mode: &str, bytes: &[u8]) -> Result<()> {
    let mut hash = command(repo).args(["hash-object", "-w", "--stdin"])
        .stdin(Stdio::piped()).stdout(Stdio::piped()).spawn()?;
    let sent = hash.stdin.take().ok_or("missing Git blob input")?.write_all(bytes);
    let output = hash.wait_with_output()?;
    sent?;
    if !output.status.success() {
        return Err("could not retain a batch conflict blob".into());
    }
    let oid = String::from_utf8(output.stdout)?;
    let entry = format!("{mode},{},{path}",oid.trim());
    if !command(repo).env("GIT_INDEX_FILE", index)
        .args(["update-index", "--add", "--cacheinfo", &entry]).status()?.success()
    {
        return Err("could not update the private batch index".into());
    }
    Ok(())
}

// Repair is limited to ordinary text files present with the same mode on both sides.
fn retain_batch_conflict(repo: &Path, index: &Path, parent: &str, delta: &str)
    -> Result<(String, BTreeMap<String, String>)>
{
    let output = command(repo).env("GIT_INDEX_FILE", index).args(["ls-files", "-u", "-z"]).output()?;
    if !output.status.success() {
        return Err("could not inspect the private batch conflict index".into());
    }
    let entries = String::from_utf8(output.stdout)?;
    let mut conflicts: BTreeMap<String, [Option<(&str, &str)>; 3]> = BTreeMap::new();
    for entry in entries.split_terminator('\0') {
        let (stage, path) = entry.split_once('\t').ok_or("invalid conflict entry")?;
        let parts = stage.split_ascii_whitespace().collect::<Vec<_>>();
        let [mode, blob, position] = parts.as_slice() else { return Err("invalid conflict stage".into()); };
        let position = position.parse::<usize>()?;
        if !matches!(*mode, "100644" | "100755") || !(1..=3).contains(&position)
            || path.len() > 240 || !path.bytes().all(|c| c.is_ascii_alphanumeric() || b"/._-".contains(&c))
        {
            return Err("batch conflict needs a manual non-text or path repair".into());
        }
        conflicts.entry(path.to_owned()).or_default()[position-1] = Some((mode, blob));
    }
    if conflicts.is_empty() || conflicts.len() > 8 {
        return Err("Git did not produce a bounded text conflict".into());
    }
    let mut paths = BTreeMap::new();
    let mut manifest = serde_json::Map::new();
    let mut total = 0usize;
    for (path, stages) in conflicts {
        let [Some((base_mode, base)), Some((our_mode, ours)), Some((their_mode, theirs))] = stages
        else { return Err("batch conflict includes a file addition or removal".into()); };
        if base_mode != our_mode || our_mode != their_mode {
            return Err("batch conflict includes a file mode change".into());
        }
        for blob in [base, ours, theirs] {
            let size = run(repo, &["cat-file", "-s", blob])?.parse::<usize>()?;
            conflict_budget(&path, size, BATCH_CONFLICT_FILE_BYTES, "source-blob-bytes")?;
            total = total.checked_add(size).ok_or("composition byte budget overflow")?;
        }
        let markers = command(repo).args(["merge-file", "--object-id", "--stdout", "--diff3",
            "-L","combined-so-far","-L","member-base","-L","incoming-member",ours,base,theirs]).output()?;
        conflict_budget(&path, markers.stdout.len(), BATCH_CONFLICT_FILE_BYTES, "conflict-file-bytes")?;
        total = total.checked_add(markers.stdout.len()).ok_or("composition byte budget overflow")?;
        conflict_budget(&path, total, BATCH_CONFLICT_TOTAL_BYTES, "retained-aggregate-bytes")?;
        let text = std::str::from_utf8(&markers.stdout)
            .map_err(|error| format!("composition conflict is not UTF-8: path={path}: {error}"))?;
        if !matches!(markers.status.code(), Some(1..=127)) || !text.contains("<<<<<<< combined-so-far") {
            return Err(format!("could not retain ordinary text conflict: path={path}").into());
        }
        if text.contains('\0') { return Err(format!("composition conflict contains NUL: {path}").into()); }
        let mut sections = Vec::new();
        let mut start = None;
        let mut offset = 0;
        for line in text.split_inclusive('\n') {
            if line.starts_with("<<<<<<< combined-so-far") { start = Some(offset); }
            offset += line.len();
            if line.starts_with(">>>>>>> incoming-member") {
                if let Some(start) = start.take() { sections.push(serde_json::json!({"start":start,"end":offset})); }
            }
        }
        set_batch_blob(repo, index, &path, our_mode, &markers.stdout)?;
        let blob = command(repo).env("GIT_INDEX_FILE", index).args(["rev-parse", &format!(":{path}")]).output()?;
        if !blob.status.success() { return Err("could not identify retained conflict blob".into()); }
        conflict_budget(&path, sections.len(), 1024, "conflict-section-count")?;
        for retained in [base, ours, theirs] {
            run(repo, &["update-ref", &format!("refs/ascin/conflict-blobs/{retained}"), retained])?;
        }
        manifest.insert(path.clone(), serde_json::json!({"blob":String::from_utf8(blob.stdout)?.trim(),
            "base":base,"current":ours,"incoming":theirs,"size":text.len(),"sections":sections}));
        paths.insert(path,our_mode.to_owned());
    }
    let tree = command(repo).env("GIT_INDEX_FILE", index).arg("write-tree").output()?;
    if !tree.status.success() {
        return Err("could not retain the conflict checkpoint".into());
    }
    let tree = String::from_utf8(tree.stdout)?;
    let message = format!("{CONFLICT_MANIFEST}{}", serde_json::json!({"delta":delta,"files":manifest}));
    let checkpoint = batch_commit(repo, tree.trim(), parent, &message)?;
    Ok((checkpoint, paths))
}

fn compose_with_installed(
    repo: &Path,
    index: &Path,
    selected: &str,
    installed: Option<(&str,&str)>,
    members: &[(String,String)],
    managed_repairs: Option<&[ConflictRepair]>,
) -> Result<Composition> {

    let context = || {
        let mut process = command(repo);
        process.env("GIT_INDEX_FILE", index);
        process
    };
    let checked = |output: std::process::Output| -> Result<String> {
        if !output.status.success() {
            return Err(format!("git: {}", String::from_utf8_lossy(&output.stderr).trim()).into());
        }
        Ok(String::from_utf8(output.stdout)?.trim_end().to_owned())
    };
    fs::create_dir_all(index.parent().ok_or("missing batch index directory")?)?;
    if index.exists() {
        fs::remove_file(index)?;
    }
    let lock = index.with_extension("index.lock");
    if lock.exists() {
        fs::remove_file(lock)?;
    }
    let result = (|| -> Result<Composition> {
        let mut repairs = managed_repairs.unwrap_or_default().iter();
        check_pin(repo, selected)?;
        checked(context().args(["read-tree", selected]).output()?)?;
        let serving = installed.map(|(_, commit)| commit).unwrap_or(selected);
        let installed=installed.map(|(base,commit)| (base,commit,true));
        let deltas=installed.into_iter().chain(members.iter().map(|(base,commit)| (base.as_str(),commit.as_str(),false)));
        for (base, commit, production_only) in deltas {
            check_pin(repo, base)?;
            check_pin(repo, commit)?;
            if !production_only && run(repo, &["rev-parse", &format!("{commit}^")])? != base {
                return Err("reviewed commit does not have its recorded base as parent".into());
            }
            // A reviewed member already in the selected history has no delta left to publish.
            // Keep it in the acceptance set, including when its migration is already applied.
            if managed_repairs.is_some() && !production_only
                && (covers(repo, selected, commit)? || covers(repo, serving, commit)?)
            {
                continue;
            }
            let patch = command(repo)
                .args(["diff", "--binary", "--no-ext-diff", "--no-textconv", "--no-renames", "--src-prefix=a/", "--dst-prefix=b/", base, commit, "--"])
                .output()?;
            if !patch.status.success() {
                checked(patch)?;
                return Err("could not read reviewed delta".into());
            }
            if patch.stdout.is_empty() {
                continue;
            }
            // An equivalent reviewed patch may already be present under a
            // different commit (e.g. an earlier composition). Check against
            // the actual alternate index, including preceding member deltas.
            // Reverse-check is read-only and requires the exact patch context;
            // ambiguous or divergent edits remain subject to normal repair.
            if managed_repairs.is_some() && !production_only {
                let mut reverse = context()
                    .args(["apply", "--cached", "--reverse", "--check", "--whitespace=nowarn", "-"])
                    .stdin(Stdio::piped()).stdout(Stdio::null()).stderr(Stdio::null()).spawn()?;
                let sent = reverse.stdin.take().ok_or("missing git reverse-check input")?.write_all(&patch.stdout);
                if reverse.wait()?.success() && sent.is_ok() {
                    continue;
                }
            }
            // Do not let Git silently skip an overlapping change that has already landed.
            let mut apply = context()
                .args(["apply", "--cached", "--3way", "--whitespace=nowarn", "-"])
                .stdin(Stdio::piped())
                .spawn()?;
            let sent = apply.stdin.take().ok_or("missing git apply input")?.write_all(&patch.stdout);
            if !apply.wait()?.success() {
                if managed_repairs.is_none() {
                    return Err(format!("source delta {commit} conflicts on the canonical candidate").into());
                }
                let (checkpoint, paths) = retain_batch_conflict(repo,index,selected,commit)?;
                let Some(repair) = repairs.next() else {
                    let manifest = conflict_manifest(repo, &checkpoint)?;
                    return Ok(Composition::Conflict { kind:"conflict", checkpoint, delta:commit.to_owned(), paths:paths.into_keys().collect(), files:manifest["files"].clone(),
                        budgets:serde_json::json!({"file_bytes":BATCH_CONFLICT_FILE_BYTES,"retained_bytes":BATCH_CONFLICT_TOTAL_BYTES,"read_bytes":BATCH_CONFLICT_READ_BYTES,"artifact_bytes":BATCH_REPAIR_ARTIFACT_BYTES}) });
                };
                let compact = !repair.edits.is_empty();
                if repair.checkpoint != checkpoint || (compact && (!repair.files.is_empty()
                    || !paths.keys().eq(repair.edits.keys()) || !paths.keys().eq(repair.blobs.keys())))
                    || (!compact && (!paths.keys().eq(repair.files.keys()) || !repair.blobs.is_empty())) {
                    return Err("composition repair differs from the exact conflict checkpoint or paths".into());
                }
                let mut total = 0usize;
                for (path, mode) in paths {
                    let text = if compact {
                        let blob = run(repo, &["rev-parse", &format!("{checkpoint}:{path}")])?;
                        if repair.blobs[&path] != blob { return Err(format!("composition repair stale blob: {path}").into()); }
                        let original = text(repo, &["cat-file", "blob", &blob])?;
                        let mut resolved = String::new();
                        let mut cursor = 0;
                        for edit in &repair.edits[&path] {
                            if edit.start < cursor || edit.end < edit.start || edit.end > original.len()
                                || !original.is_char_boundary(edit.start) || !original.is_char_boundary(edit.end) {
                                return Err(format!("composition repair invalid or overlapping byte range: {path}").into());
                            }
                            resolved.push_str(&original[cursor..edit.start]);
                            resolved.push_str(&edit.text);
                            conflict_budget(&path, resolved.len(), BATCH_CONFLICT_FILE_BYTES, "resolved-file-bytes")?;
                            cursor = edit.end;
                        }
                        resolved.push_str(&original[cursor..]);
                        resolved
                    } else { repair.files[&path].clone() };
                    conflict_budget(&path, text.len(), BATCH_CONFLICT_FILE_BYTES, "resolved-file-bytes")?;
                    total = total.checked_add(text.len()).ok_or("composition byte budget overflow")?;
                    conflict_budget(&path, total, BATCH_CONFLICT_TOTAL_BYTES, "resolved-aggregate-bytes")?;
                    if text.contains('\0') || text.lines().any(|line|
                        ["<<<<<<<", "|||||||", "=======", ">>>>>>>"].iter().any(|marker| line.starts_with(marker))) {
                        return Err(format!("composition repair contains unresolved markers or NUL: {path}").into());
                    }
                    set_batch_blob(repo,index,&path,&mode,text.as_bytes())?;
                }
            }
            sent?;
        }
        if repairs.next().is_some() {
            return Err("composition no longer has the recorded conflict".into());
        }
        let tree = checked(context().arg("write-tree").output()?)?;
        let commit = batch_commit(repo, &tree, selected, "Ascin production batch")?;
        Ok(Composition::Complete { kind:"complete", commit })
    })();
    if index.exists() {
        fs::remove_file(index)?;
    }
    result
}


pub fn compose_command(args: &[std::ffi::OsString]) -> Result<()> {
    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Input {
        head: String,
        serving: String,
        members: Vec<(String,String)>,
        repairs: Option<Vec<ConflictRepair>>,
    }
    let [repository,index] = args else {
        return Err("expected repository and private batch index".into());
    };
    let input: Input = serde_json::from_reader(std::io::stdin().lock())?;
    let oids = std::iter::once(&input.head).chain(std::iter::once(&input.serving))
        .chain(input.members.iter().flat_map(|(base,candidate)| [base,candidate]));
    if input.members.is_empty() || input.members.len()>16
        || input.repairs.as_ref().is_some_and(|repairs| repairs.len() > 4)
        || oids.into_iter().any(|oid| {
        !matches!(oid.len(),40|64) || !oid.bytes().all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
    }) {
        return Err("batch composition requires exact retained commits".into());
    }
    for repair in input.repairs.as_deref().unwrap_or_default() {
        let observed = serde_json::to_vec(repair)?.len();
        conflict_budget("<repair-artifact>", observed, BATCH_REPAIR_ARTIFACT_BYTES, "repair-artifact-bytes")?;
    }
    let repository=Path::new(repository);
    let base=if covers(repository,&input.head,&input.serving)? {
        None
    } else {
        let base=run(repository,&["merge-base","--all",&input.head,&input.serving])?;
        if !matches!(base.len(),40|64) || !base.bytes().all(|c|c.is_ascii_hexdigit()) {
            return Err("installed history has no unique merge base; Implementer must reconcile it".into());
        }
        run(repository,&["update-ref",&format!("refs/ascin/pins/{base}"),&base])?;
        Some(base)
    };
    let installed=base.as_deref().map(|base|(base,input.serving.as_str()));
    let composed=compose_with_installed(repository,Path::new(index),&input.head,installed,&input.members,input.repairs.as_deref())?;
    if let (None, Composition::Complete { commit, .. }) = (&input.repairs, &composed) {
        println!("{commit}");
    } else {
        println!("{}", serde_json::to_string(&composed)?);
    }
    Ok(())
}

/// Append only an authored SQL file and the matching catalog entry to retained batch source.
pub fn append_migration(args: &[std::ffi::OsString]) -> Result<()> {
    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Request {
        base: String,
        id: String,
        from_schema: usize,
        sql: String,
    }
    let [repo,index] = args else { return Err("expected repository and private migration index".into()); };
    let repo = Path::new(repo);
    let index = Path::new(index);
    let req: Request = serde_json::from_reader(std::io::stdin().lock())?;
    if req.id.is_empty() || req.id.len() > 48 || !req.id.bytes().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'-')
        || req.sql.trim().is_empty() || req.sql.len() > 64 * 1024 || req.sql.contains('\0')
        || !req.sql.trim_end().ends_with(';') || req.sql.to_ascii_lowercase().contains("user_version")
        || req.from_schema == 0 || req.from_schema > 1024
    {
        return Err("expected a bounded SQL migration without a user_version pragma".into());
    }
    check_pin(repo,&req.base)?;
    let version = req.from_schema + 1;
    let original = text(repo,&["show",&format!("{}:src/store.rs",req.base)])?;
    let file = format!("managed_v{version}_{}.sql",req.id.replace('-',"_"));
    let marker = format!("const MIGRATIONS: [(&str, &str); {}] = [",req.from_schema);
    let start = original.find(&marker).ok_or("the authored migration does not follow the source catalog schema")?;
    let end = original[start..].find("\n];").map(|end| start+end).ok_or("source migration catalog has no closing entry")?;
    let id = format!("{}.v{version}",req.id);
    if original.contains(&format!("\"{id}\"")) || original.contains(&file) {
        return Err("migration ID or source file already exists".into());
    }
    let joined = format!("{}\n    (\"{id}\", include_str!(\"{file}\")),{}", &original[..end],&original[end..]);
    let catalog = joined.replacen(&marker,&format!("const MIGRATIONS: [(&str, &str); {version}] = ["),1);
    let sql = format!("{}\nPRAGMA user_version={version};\n",req.sql.trim_end());
    let run = |args: &[&str]| -> Result<String> {
        let output = command(repo).env("GIT_INDEX_FILE",index).args(args).output()?;
        if !output.status.success() {
            return Err(String::from_utf8_lossy(&output.stderr).into_owned().into());
        }
        Ok(String::from_utf8(output.stdout)?.trim().to_owned())
    };
    run(&["read-tree",&req.base])?;
    if !run(&["ls-files","--",&format!("src/{file}")])?.is_empty() {
        return Err("the authored migration would replace an existing path".into());
    }
    set_batch_blob(repo,index,"src/store.rs","100644",catalog.as_bytes())?;
    set_batch_blob(repo,index,&format!("src/{file}"),"100644",sql.as_bytes())?;
    let tree = run(&["write-tree"])?;
    let commit = batch_commit(repo,&tree,&req.base,&format!("Append managed migration {id}"))?;
    println!("{}",serde_json::json!({"base":req.base,"commit":commit,"path":format!("src/{file}"),"migration":id}));
    Ok(())
}
