use crate::store::Result;
use std::fs;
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
    compose_with_installed(repo,index,selected,None,members)
}

fn compose_with_installed(
    repo: &Path,
    index: &Path,
    selected: &str,
    installed: Option<(&str,&str)>,
    members: &[(String,String)],
) -> Result<String> {
    use std::io::Write;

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
    let result = (|| -> Result<String> {
        check_pin(repo, selected)?;
        checked(context().args(["read-tree", selected]).output()?)?;
        let installed=installed.map(|(base,commit)| (base,commit,true));
        let deltas=installed.into_iter().chain(members.iter().map(|(base,commit)| (base.as_str(),commit.as_str(),false)));
        for (base, commit, production_only) in deltas {
            check_pin(repo, base)?;
            check_pin(repo, commit)?;
            if !production_only && run(repo, &["rev-parse", &format!("{commit}^")])? != base {
                return Err("reviewed commit does not have its recorded base as parent".into());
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
                return Err(format!("source delta {commit} conflicts on the canonical candidate").into());
            }
            sent?;
        }
        let tree = checked(context().arg("write-tree").output()?)?;
        let commit = checked(command(repo)
            .env("GIT_AUTHOR_NAME", "Ascin")
            .env("GIT_AUTHOR_EMAIL", "ascin@localhost")
            .env("GIT_COMMITTER_NAME", "Ascin")
            .env("GIT_COMMITTER_EMAIL", "ascin@localhost")
            .env("GIT_AUTHOR_DATE", "@946684800 +0000")
            .env("GIT_COMMITTER_DATE", "@946684800 +0000")
            .args(["-c", "commit.gpgsign=false", "commit-tree", &tree, "-p", selected, "-m", "Ascin production batch"])
            .output()?)?;
        run(repo, &["update-ref", &format!("refs/ascin/pins/{commit}"), &commit])?;
        Ok(commit)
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
    }
    let [repository,index] = args else {
        return Err("expected repository and private batch index".into());
    };
    let input: Input = serde_json::from_reader(std::io::stdin().lock())?;
    let oids = std::iter::once(&input.head).chain(std::iter::once(&input.serving))
        .chain(input.members.iter().flat_map(|(base,candidate)| [base,candidate]));
    if input.members.is_empty() || input.members.len()>16 || oids.into_iter().any(|oid| {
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
    let commit=compose_with_installed(repository,Path::new(index),&input.head,installed,&input.members)?;
    println!("{commit}");
    Ok(())
}
