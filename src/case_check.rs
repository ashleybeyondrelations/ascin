//! Check an independent regression in a disposable checkout; retain the exact tested tree.
use crate::{
    artifacts, git, revisions,
    store::{Result, Work},
};
use rusqlite::{params, Connection, OptionalExtension};
use serde::Deserialize;
use serde_json::{json, Value};
use std::{
    fs,
    path::Path,
    process::{Command, Stdio},
    sync::Mutex,
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Check {
    regression: Value,
    patch: Option<Value>,
}

pub fn run(db: &Mutex<Connection>, state: &Path, work: &Work) -> Result<()> {
    run_with_budget(
        db,
        state,
        work,
        crate::runtime_settings::RuntimeSettings::default().source_test_file_bytes,
    )
}

pub(crate) fn run_with_budget(
    db: &Mutex<Connection>,
    state: &Path,
    work: &Work,
    file_bytes: u64,
) -> Result<()> {
    if work.tool.id == "case.publish.v1" {
        return publish(db, work);
    }
    let req: Check = serde_json::from_value(work.input.clone())?;
    let base = work.commit.as_deref().ok_or("check needs a source pin")?;
    let (test, patch) = {
        let guard = db.lock().unwrap();
        (
            artifacts::read(&guard, state, &work.id, &req.regression)?,
            req.patch
                .as_ref()
                .map(|p| artifacts::read(&guard, state, &work.id, p))
                .transpose()?,
        )
    };
    let result = git::with_checkout(
        &state.join("checkouts"),
        &work.id,
        &work.source,
        base,
        |tree| {
            if let Some(patch) = patch {
                fs::write(tree.join(".git/case.patch"), patch)?;
                git::run(
                    tree,
                    &["apply", "--index", "--whitespace=nowarn", ".git/case.patch"],
                )?;
            }
            let tree_id = git::run(tree, &["write-tree"])?;
            // The private Git directory is masked in the test namespace.
            let script = tree.join(".git/regression.py");
            fs::write(&script, test)?;
            let output = Command::new("/usr/bin/python3")
                .args(["-IB", "-c", include_str!("case_worker.py")])
                .arg(tree)
                .arg(&script)
                .arg(file_bytes.to_string())
                .env_clear()
                .env("PATH", "/usr/bin:/bin")
                .stdin(Stdio::null())
                .output()?;
            if !output.status.success() {
                return Err(format!(
                    "check runtime unavailable: {}",
                    String::from_utf8_lossy(&output.stderr)
                )
                .into());
            }
            let evidence: Value = serde_json::from_slice(&output.stdout)?;
            let mut result = json!({"passed":evidence["passed"],"output":evidence["output"],"base":base,"tree":tree_id,
            "regression":req.regression,"patch":req.patch,
            "resources":{"source_test_file_bytes":file_bytes,"scratch_bytes":33554432,"diagnostic_bytes":8192}});
            if req.patch.is_some() && result["passed"] == true {
                let commit = git::run(
                    tree,
                    &[
                        "-c",
                        "user.name=Ascin",
                        "-c",
                        "user.email=ascin@localhost",
                        "-c",
                        "commit.gpgsign=false",
                        "commit-tree",
                        &tree_id,
                        "-p",
                        base,
                        "-m",
                        "Independently checked case patch",
                    ],
                )?;
                git::run(
                    &work.source,
                    &[
                        "fetch",
                        "--no-tags",
                        "--no-write-fetch-head",
                        "--",
                        tree.to_str().ok_or("invalid checkout path")?,
                        &format!("{commit}:refs/ascin/pins/{commit}"),
                    ],
                )?;
                result["commit"] = commit.into();
            }
            Ok(result)
        },
    )?;
    revisions::completed(&db.lock().unwrap(), &work.id, &result)
}
pub(crate) fn disposable_build(db: &Connection, id: &str) -> Result<Option<(String, Value)>> {
    let record: Option<(String, String, String, String)> = db.query_row(
        "SELECT review.issue, checked.id, checked.result, build.artifact_sha256
         FROM calls build JOIN jobs j ON j.id=build.job AND j.job_type='ascin.preflight.v1'
         JOIN participants compiler ON compiler.id=j.owner AND compiler.role='compile.v1'
         JOIN calls checked ON checked.id=j.candidate AND checked.tool='case.check.v1'
         JOIN assignment_calls ac ON ac.invocation=checked.id
         JOIN occurrences review ON review.id=ac.assignment AND review.worker<>j.owner
         JOIN calls report ON report.id=review.report AND report.state='succeeded'
         JOIN json_each(report.result,'$.evidence') ev ON ev.value=checked.id
         JOIN assignment_calls pa ON pa.invocation=json_extract(checked.result,'$.patch.invocation')
         JOIN occurrences author ON author.id=pa.assignment AND author.issue=review.issue AND author.worker<>review.worker
         JOIN assignment_calls ra ON ra.invocation=json_extract(checked.result,'$.regression.invocation')
         JOIN occurrences tester ON tester.id=ra.assignment AND tester.issue=review.issue AND tester.worker<>author.worker
         WHERE build.id=? AND build.tool='coordination.preflight-build.v1' AND build.state='succeeded'
           AND build.caller='participant:'||j.owner AND build.artifact_sha256 IS NOT NULL
           AND checked.state='succeeded' AND json_extract(checked.result,'$.passed')=1
           AND json_extract(build.result,'$.passed')=1
           AND json_extract(build.result,'$.commit')=json_extract(checked.result,'$.commit')
           AND json_extract(report.result,'$.outcome')='passed'
           AND EXISTS (SELECT 1 FROM assignment_calls ta JOIN calls b ON b.id=ta.invocation
             WHERE ta.assignment=tester.id AND b.tool='case.check.v1' AND b.state='succeeded'
               AND json_extract(b.result,'$.passed')=0 AND json_extract(b.result,'$.patch') IS NULL
               AND json_extract(b.result,'$.regression')=json_extract(checked.result,'$.regression')
               AND json_extract(b.result,'$.base')=json_extract(checked.result,'$.base'))",
        [id], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
    ).optional()?;
    let Some((issue, check, raw, artifact)) = record else { return Ok(None) };
    let review: Value = serde_json::from_str(&raw)?;
    Ok(Some((issue, json!({"build":id,"check":check,"base":review["base"],
        "commit":review["commit"],"tree":review["tree"],"patch":review["patch"],
        "regression":review["regression"],"artifact_sha256":artifact}))))
}

fn publish(db: &Mutex<Connection>, work: &Work) -> Result<()> {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Publication {
        check: String,
        preflight: Option<String>,
    }
    let req: Publication = serde_json::from_value(work.input.clone())?;
    let mut conn = db.lock().unwrap();
    let tx = conn.transaction()?;
    // Require an exact-input grant issued for the publishing principal, an independent
    // reviewed patch, and the original failing baseline on the same issue and revision.
    let (issue,raw):(String,String)=tx.query_row("SELECT mine.issue,ck.result FROM assignment_calls own JOIN occurrences mine ON mine.id=own.assignment
      JOIN calls my ON my.id=own.invocation JOIN grants g ON g.recipient=mine.worker AND g.tool=my.tool AND g.input=my.input
      AND (g.job IS NULL OR g.job=my.job) AND g.revoked_by IS NULL AND (g.used_by IS NULL OR g.used_by=my.id)
      AND (g.expires IS NULL OR g.expires>unixepoch())
      JOIN calls ck ON ck.id=?2 AND ck.tool='case.check.v1' AND ck.state='succeeded' AND json_extract(ck.result,'$.passed')=1
      JOIN assignment_calls reviewer ON reviewer.invocation=ck.id JOIN occurrences rev ON rev.id=reviewer.assignment AND rev.issue=mine.issue AND rev.worker<>mine.worker
      JOIN calls report ON report.id=rev.report AND json_extract(report.result,'$.outcome')='passed'
      JOIN json_each(report.result,'$.evidence') ev ON ev.value=ck.id
      JOIN assignment_calls author ON author.invocation=json_extract(ck.result,'$.patch.invocation')
      JOIN occurrences coder ON coder.id=author.assignment AND coder.issue=mine.issue AND coder.worker NOT IN (rev.worker,mine.worker)
      JOIN assignment_calls tests ON tests.invocation=json_extract(ck.result,'$.regression.invocation')
      JOIN occurrences tester ON tester.id=tests.assignment AND tester.issue=mine.issue AND tester.worker<>coder.worker
      WHERE own.invocation=?1 AND EXISTS(SELECT 1 FROM assignment_calls ac JOIN calls b ON b.id=ac.invocation
        WHERE ac.assignment=tests.assignment AND b.tool='case.check.v1' AND b.state='succeeded'
        AND json_extract(b.result,'$.patch') IS NULL AND json_extract(b.result,'$.passed')=0
        AND json_extract(b.result,'$.regression')=json_extract(ck.result,'$.regression')
        AND json_extract(b.result,'$.base')=json_extract(ck.result,'$.base'))",
      params![work.id,req.check],|r|Ok((r.get(0)?,r.get(1)?)))?;
    let checked: Value = serde_json::from_str(&raw)?;
    let commit = checked["commit"].as_str().ok_or("missing tested commit")?;
    let base = work.commit.as_deref().ok_or("missing publication base")?;
    if checked["base"] != base {
        return Err("publication base changed; repeat review".into());
    }
    // Legacy cases can finish on their pinned route. A reviewed candidate already
    // submitted for preflight cannot publish without that candidate's passing receipt.
    let preflight_required = tx
        .query_row(
            "SELECT 1 FROM jobs WHERE candidate=? AND job_type='ascin.preflight.v1' LIMIT 1",
            [&req.check],
            |_| Ok(()),
        )
        .optional()?
        .is_some();
    let mut publication =
        json!({"commit":commit,"base":base,"check":req.check,"tree":checked["tree"]});
    if req.preflight.is_some() || preflight_required {
        let passed: Option<(String, Option<String>)> = tx.query_row(
            "SELECT c.tool,c.artifact_sha256 FROM calls c JOIN jobs j ON j.id=c.job
              JOIN participants p ON p.id=j.owner AND p.role='compile.v1'
              JOIN assignment_calls ac ON ac.invocation=?1 JOIN occurrences review ON review.id=ac.assignment
              JOIN assignment_calls pc ON pc.invocation=?4 JOIN occurrences publisher ON publisher.id=pc.assignment
              WHERE c.id=?2 AND j.candidate=?1 AND j.job_type='ascin.preflight.v1'
                AND c.caller='participant:'||j.owner AND j.owner NOT IN (review.worker,publisher.worker)
                AND c.tool IN ('coordination.compile.v1','coordination.preflight-build.v1') AND c.state='succeeded'
                AND json_extract(c.result,'$.passed')=1 AND json_extract(c.result,'$.commit')=?3",
            params![req.check,req.preflight,commit,work.id], |r| Ok((r.get(0)?,r.get(1)?))
        ).optional()?;
        let (tool, artifact) = passed.ok_or(
            "publication requires the passing compile receipt for the exact reviewed candidate",
        )?;
        if tool == "coordination.preflight-build.v1" {
            let digest = artifact.ok_or("preflight build did not retain a release artifact")?;
            publication["build"] = json!(req.preflight);
            publication["artifact_sha256"] = json!(digest);
        }
    }
    git::check_pin(&work.source, commit)?;
    let reference = format!("refs/ascin/integrated/{issue}/{}", work.id);
    // A stable ref makes a retry after a process exit safe.
    if git::run(&work.source, &["rev-parse", "--verify", &reference])
        .ok()
        .as_deref()
        != Some(commit)
    {
        let branch: String = tx.query_row("SELECT g.branch FROM calls c JOIN jobs j ON j.id=c.job
            JOIN git_sources g ON g.source_set=j.source_set JOIN job_actions a ON a.job_type=j.job_type
            AND a.tool=c.tool AND a.role=g.role WHERE c.id=?", [&work.id], |r|r.get(0))?;
        git::publish_checked(&work.source, &branch, base, &reference, commit)?;
    }
    publication["reference"] = json!(reference);
    revisions::completed(&tx, &work.id, &publication)?;
    tx.commit()?;
    Ok(())
}
