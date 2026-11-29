use crate::store::Result;
use std::fs;
use std::path::Path;
use std::process::{Command, Stdio};

pub(crate) fn text(directory: &Path, args: &[&str]) -> Result<String> {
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
    let output = command
        .current_dir(directory)
        .env("GIT_NO_REPLACE_OBJECTS", "1")
        .env("GIT_TERMINAL_PROMPT", "0")
        .env_remove("ASCIN_TOKEN")
        .stdin(Stdio::null())
        .args(args)
        .output()?;
    if !output.status.success() {
        return Err(format!("git: {}", String::from_utf8_lossy(&output.stderr).trim()).into());
    }
    Ok(String::from_utf8(output.stdout)?)
}

pub(crate) fn run(directory: &Path, args: &[&str]) -> Result<String> {
    Ok(text(directory, args)?.trim_end().to_owned())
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
