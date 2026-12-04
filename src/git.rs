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
        Composition::Complete { commit } => Ok(commit),
        Composition::Conflict { .. } => Err("unexpected managed conflict".into()),
    }
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct ConflictRepair {
    checkpoint: String,
    files: BTreeMap<String, String>,
}

const BATCH_CONFLICT_FILE_BYTES: usize = 256 * 1024;

#[derive(serde::Serialize)]
#[serde(untagged)]
enum Composition {
    Complete { commit: String },
    Conflict { checkpoint: String, delta: String, paths: Vec<String> },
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
    for (path, stages) in conflicts {
        let [Some((base_mode, base)), Some((our_mode, ours)), Some((their_mode, theirs))] = stages
        else { return Err("batch conflict includes a file addition or removal".into()); };
        if base_mode != our_mode || our_mode != their_mode {
            return Err("batch conflict includes a file mode change".into());
        }
        let markers = command(repo).args(["merge-file", "--object-id", "--stdout", "--diff3",
            "-L","combined-so-far","-L","member-base","-L","incoming-member",ours,base,theirs]).output()?;
        if !matches!(markers.status.code(), Some(1..=127)) || markers.stdout.len() > BATCH_CONFLICT_FILE_BYTES
            || !std::str::from_utf8(&markers.stdout)?.contains("<<<<<<< combined-so-far")
        {
            return Err("could not retain a bounded text conflict for Implementer".into());
        }
        set_batch_blob(repo, index, &path, our_mode, &markers.stdout)?;
        paths.insert(path,our_mode.to_owned());
    }
    let tree = command(repo).env("GIT_INDEX_FILE", index).arg("write-tree").output()?;
    if !tree.status.success() {
        return Err("could not retain the conflict checkpoint".into());
    }
    let tree = String::from_utf8(tree.stdout)?;
    let checkpoint = batch_commit(repo, tree.trim(), parent, &format!("Ascin batch conflict {delta}"))?;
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
                    return Ok(Composition::Conflict { checkpoint, delta:commit.to_owned(), paths:paths.into_keys().collect() });
                };
                if repair.checkpoint != checkpoint || !paths.keys().eq(repair.files.keys()) {
                    return Err("composition repair differs from the exact conflict checkpoint or paths".into());
                }
                for (path, mode) in paths {
                    let text = &repair.files[&path];
                    if text.len() > BATCH_CONFLICT_FILE_BYTES || text.contains('\0') || text.lines().any(|line|
                        ["<<<<<<< combined-so-far","||||||| member-base",">>>>>>> incoming-member"]
                            .iter().any(|marker| line.starts_with(marker)))
                    {
                        return Err("composition repair contains unresolved markers or oversized content".into());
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
        Ok(Composition::Complete { commit })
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
    if let (None, Composition::Complete { commit }) = (&input.repairs, &composed) {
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
