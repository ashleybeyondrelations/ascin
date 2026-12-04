// Bootstrap source utilities. The coordinator invokes their registered entry points via JSON stdio.
use crate::{git, store::Result};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    ffi::OsString,
    fs, io,
    path::{Path, PathBuf},
};

#[derive(Serialize, Deserialize)]
pub struct ToolRequest {
    pub repository: PathBuf,
    pub commit: String,
    pub input: Value,
}

pub(crate) const MAX_BYTES: usize = 512 * 1024;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Read {
    path: Option<String>,
    offset: Option<usize>,
    length: Option<usize>,
    blob: Option<String>,
    side: Option<String>,
}

pub(crate) fn read(tree: &Path, base: &str, input: Value) -> Result<Value> {
    read_retained(tree, tree, base, input)
}

fn read_retained(tree: &Path, repository: &Path, base: &str, input: Value) -> Result<Value> {
    let Read { path, offset, length, blob, side } = serde_json::from_value(input)?;
    let section = offset.is_some() || length.is_some() || blob.is_some() || side.is_some();
    let Some(path) = path else {
        if section {
            return Err("section read requires a tracked path".into());
        }
        let raw = git::text(tree, &["ls-tree", "-r", "--name-only", "-z", base])?;
        if raw.len() > MAX_BYTES {
            return Err("file listing exceeds 512 KiB".into());
        }
        return Ok(json!({"commit":base,"files":raw.split_terminator('\0').collect::<Vec<_>>()}));
    };
    if section {
        validate_path(&path)?;
        let offset = offset.ok_or("section read requires offset")?;
        let length = length.ok_or("section read requires length")?;
        if length == 0 || length > git::BATCH_CONFLICT_READ_BYTES {
            return Err(format!("source section length observed={length} limit={}", git::BATCH_CONFLICT_READ_BYTES).into());
        }
        let side = side.as_deref().unwrap_or("blob");
        if !["blob", "base", "current", "incoming"].contains(&side) {
            return Err("unknown conflict side".into());
        }
        // Invocation checkouts intentionally fetch only the checkpoint commit.
        // Its side blobs and custody refs remain in the enrolled repository.
        let manifest = git::conflict_manifest(repository, base)?;
        let expected = manifest["files"][&path][side].as_str().ok_or("path is outside retained conflict manifest")?;
        if blob.as_deref() != Some(expected) {
            return Err("section blob differs from exact checkpoint/path/side".into());
        }
        let size = git::run(repository, &["cat-file", "-s", expected])?.parse::<usize>()?;
        if size > git::BATCH_CONFLICT_FILE_BYTES || offset > size {
            return Err(format!("source section out of bounds: path={path} size={size} offset={offset} file_limit={}",
                git::BATCH_CONFLICT_FILE_BYTES).into());
        }
        let content = git::text(repository, &["cat-file", "blob", expected])?;
        let mut end = offset.saturating_add(length).min(size);
        if !content.is_char_boundary(offset) {
            return Err("section offset is not a UTF-8 boundary".into());
        }
        while !content.is_char_boundary(end) {
            end -= 1;
        }
        return Ok(json!({"commit":base,"checkpoint":base,"path":path,"blob":expected,"side":side,
            "offset":offset,"end":end,"size":size,"content":&content[offset..end],"eof":end==size}));
    }
    let content = read_file(tree, base, &path)?;
    Ok(json!({"commit":base,"path":path,"content":content}))
}

pub(crate) fn read_file(tree: &Path, base: &str, path: &str) -> Result<String> {
    validate_path(path)?;
    let blob = format!("{base}:{path}");
    if git::run(tree, &["cat-file", "-t", &blob])? != "blob" {
        return Err("requested path is not a file".into());
    }
    if git::run(tree, &["cat-file", "-s", &blob])?.parse::<usize>()? > MAX_BYTES {
        return Err("file exceeds 512 KiB".into());
    }
    // Reading the Git blob also prevents a tracked symlink from following a host path.
    git::text(tree, &["cat-file", "blob", &blob])
}

fn validate_path(path: &str) -> Result<()> {
    if path
        .split('/')
        .any(|p| p.is_empty() || p == "." || p == ".." || p.eq_ignore_ascii_case(".git"))
        || path.contains(['\\', '\0'])
    {
        return Err("expected a tracked repository-relative path".into());
    }
    Ok(())
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Change {
    base: String,
    patch: String,
}

fn apply(tree: &Path, repository: &Path, base: &str, input: Value) -> Result<Value> {
    let change: Change = serde_json::from_value(input)?;
    if change.base != base {
        return Err("patch base differs from job pin".into());
    }
    if change.patch.len() > MAX_BYTES {
        return Err("patch exceeds 512 KiB".into());
    }
    let patchfile = ".git/ascin-input.patch";
    fs::write(tree.join(patchfile), change.patch)?;
    git::run(
        tree,
        &["apply", "--cached", "--whitespace=nowarn", patchfile],
    )?;
    let diff = git::text(
        tree,
        &[
            "diff",
            "--cached",
            "--no-ext-diff",
            "--no-textconv",
            "--binary",
            base,
            "--",
        ],
    )?;
    if diff.is_empty() || diff.len() > MAX_BYTES {
        return Err("expected a nonempty diff within 512 KiB".into());
    }
    let tree_id = git::run(tree, &["write-tree"])?;
    let oid = git::run(
        tree,
        &[
            "-c",
            "user.name=ascin",
            "-c",
            "user.email=ascin@localhost",
            "-c",
            "commit.gpgsign=false",
            "commit-tree",
            &tree_id,
            "-p",
            base,
            "-m",
            "Candidate proposed through ascin coordination",
        ],
    )?;
    // Import only the candidate into the enrolled local repository. Preserve all branch tips.
    let retained = format!("{oid}:refs/ascin/pins/{oid}");
    git::run(
        repository,
        &[
            "fetch",
            "--no-write-fetch-head",
            "--no-tags",
            "--no-recurse-submodules",
            "--",
            tree.to_str().ok_or("checkout path requires UTF-8")?,
            &retained,
        ],
    )?;
    git::check_pin(repository, &oid)?;
    Ok(json!({"base":base,"commit":oid,"diff":diff}))
}

pub fn command(args: &[OsString]) -> Result<()> {
    let [operation] = args else {
        return Err("expected one source-tool operation".into());
    };
    let request: ToolRequest = serde_json::from_reader(io::stdin().lock())?;
    let tree = std::env::current_dir()?;
    if git::run(&tree, &["rev-parse", "HEAD"])? != request.commit {
        return Err("checkout differs from invocation pin".into());
    }
    let result = match operation.to_str() {
        Some("read") => read_retained(&tree, &request.repository, &request.commit, request.input)?,
        Some("apply") => apply(&tree, &request.repository, &request.commit, request.input)?,
        _ => return Err("unknown source operation".into()),
    };
    serde_json::to_writer(io::stdout().lock(), &result)?;
    Ok(())
}
