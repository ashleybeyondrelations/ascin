//! A derived, immutable-evidence index. This projection grants no routing or approval authority.
use crate::store::Result;
use rusqlite::{params, Connection};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

/// Reconstruct from Core receipts, never operator exports or mutable Flow history.
/// The caller persists the resulting value as a restricted versioned case section.
pub fn project(db: &Connection, case: &str) -> Result<Value> {
    let intake: String =
        db.query_row("SELECT input FROM calls WHERE id=?", [case], |r| r.get(0))?;
    let _: Value = serde_json::from_str(&intake)?;
    let mut entries = Vec::new();
    let mut query = db.prepare(
        "SELECT c.id,c.tool,c.result,o.id,json_extract(o.request,'$.role'),c.job,c.artifact_sha256,json_extract(o.request,'$.review_approval')
         FROM occurrences o JOIN assignment_calls a ON a.assignment=o.id
         JOIN calls c ON c.id=a.invocation
         WHERE COALESCE((SELECT case_id FROM batch_case_occurrences WHERE occurrence=o.id),o.issue)=? AND c.state='succeeded'
         AND c.tool NOT IN ('case.record.read.v1','case.assignment-context.read.v1','receipt.inspect.v1',
             'artifact.read.v1','source.read.v1','scratch.read.v1','scratch.clear.v1') ORDER BY c.rowid")?;
    let rows = query.query_map([case], |r| {
        Ok((
            r.get::<_, String>(0)?,
            r.get::<_, String>(1)?,
            r.get::<_, Option<String>>(2)?,
            r.get::<_, String>(3)?,
            r.get::<_, Option<String>>(4)?,
            r.get::<_, String>(5)?,
            r.get::<_, Option<String>>(6)?,
            r.get::<_, Option<String>>(7)?,
        ))
    })?;
    for row in rows {
        let (receipt, tool, result, occurrence, role, job, artifact, review_contract) = row?;
        let result: Value = result
            .map(|s| serde_json::from_str(&s))
            .transpose()?
            .unwrap_or(Value::Null);
        let mut pins = BTreeMap::new();
        let mut sources =
            db.prepare("SELECT role,commit_id FROM job_source_commits WHERE job=? ORDER BY role")?;
        for pin in sources.query_map([&job], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
        })? {
            let (name, pin) = pin?;
            pins.insert(name, pin);
        }
        let provenance =
            json!({"receipt":receipt,"occurrence":occurrence,"role":role,"source":pins});
        entries.push(
            json!({"purpose":if tool=="case.report.v1" {"report"} else {"receipt"},
            "tool":tool,"reference":{"invocation":receipt},"provenance":provenance}),
        );
        // Only a receipt's explicit artifact references carry a purpose. Artifact.put alone
        // does not assert that an unlabelled file is an approved installed test program.
        collect(db, &job, &result, "", &provenance, &mut entries)?;
        if let Some(sha) = artifact {
            if result.get("invocation") == Some(&json!(receipt)) && result["sha256"] == sha {
                entries
                    .push(json!({"purpose":"artifact","reference":result,"provenance":provenance}));
            }
        }
        if tool == "case.check.v1" {
            if let Some(passed) = result["passed"].as_bool() {
                entries.push(json!({
                    "purpose":"source_check","reference":{"invocation":receipt,"section":"result"},
                    "provenance":provenance,"criterion":result.get("criterion").or_else(|| result.get("criteria")),
                    "status":if passed {"passed"} else {"failed"},
                    "base":result["base"],"tree":result["tree"],"commit":result["commit"],
                    "regression":result["regression"],"patch":result["patch"]
                }));
            }
        }
        if result.get("checkpoint").is_some() || result.get("conflict").is_some() {
            entries.push(json!({"purpose":"composition_checkpoint","reference":{"invocation":receipt,"section":"result"},"provenance":provenance}));
        }
        if tool == "case.report.v1" {
            entries.push(json!({"purpose":"findings","reference":{"invocation":receipt,"section":"detail"},"provenance":provenance}));
            if let Some(detail) = result["detail"]
                .as_str()
                .and_then(|s| serde_json::from_str::<Value>(s).ok())
            {
                collect(db, &job, &detail, "detail", &provenance, &mut entries)?;
                if role.as_deref().is_some_and(|r| r.starts_with("tester.")) {
                    let plan = detail.get("batch_acceptance").unwrap_or(&detail);
                    entries.push(json!({"purpose":"test_plan","reference":{"invocation":receipt,"section":"detail"},
                        "provenance":provenance,"criterion":plan.get("criterion").or_else(|| plan.get("criteria")),
                        "assertions":plan["assertions"]}));
                }
                if review_contract.is_some() && result["outcome"] == "passed" {
                    if let Some(plan) = detail["batch_plan"].as_str() {
                        entries.push(json!({"purpose":"approved_plan","reference":{"invocation":plan,"section":"detail"},
                            "approval_receipt":receipt,"provenance":provenance}));
                    }
                }
                // Only reports submitted through the enforced Reviewer contract are approvals.
                if role.as_deref() == Some("reviewer.flow.v1") && result["outcome"] == "passed"
                    && review_contract.as_deref().is_some_and(|contract| {
                        serde_json::from_str::<Value>(contract).is_ok_and(|value|
                            value["schema"] == "ascin.reviewer-approval.v1")
                    })
                {
                    entries.push(json!({"purpose":"approval_binding","provenance":provenance,
                        "reference":{"invocation":receipt,"section":"detail"}}));
                }
                if detail.get("batch_plan").is_some() || detail.get("recipe_sha256").is_some() {
                    entries.push(json!({"purpose":"approval_bindings","bindings":detail,
                        "reference":{"invocation":receipt,"section":"detail"},"provenance":provenance}));
                }
            }
        }
    }
    let mut records=db.prepare("SELECT section,revision,content,receipt,writer,occurrence,source_pin FROM case_record_revisions
        WHERE case_id=? AND section NOT LIKE 'reviewed/manifest%' AND section NOT LIKE 'reviewed/handoff-%'
        AND section NOT LIKE 'restricted/%' ORDER BY section,revision")?;
    for row in records.query_map([case], |r| {
        Ok((
            r.get::<_, String>(0)?,
            r.get::<_, u64>(1)?,
            r.get::<_, String>(2)?,
            r.get::<_, String>(3)?,
            r.get::<_, String>(4)?,
            r.get::<_, Option<String>>(5)?,
            r.get::<_, String>(6)?,
        ))
    })? {
        let (section, revision, content, receipt, writer, occurrence, source) = row?;
        let content: Value = serde_json::from_str(&content)?;
        entries.push(json!({"purpose":"case_record","reference":{"section":section,"revision":revision},
            "provenance":{"receipt":receipt,"writer":writer,"occurrence":occurrence,"source":source}}));
        if let Some(reference) = content.get("artifact") {
            entries.push(json!({"purpose":content.get("purpose").and_then(Value::as_str).unwrap_or("artifact"),
                "reference":reference,"record":{"section":section,"revision":revision},
                "provenance":{"receipt":receipt,"writer":writer,"occurrence":occurrence,"source":source}}));
        }
    }
    entries.extend(crate::batch_case_records::catalogued_member_entries(db, case)?);
    Ok(json!({"schema":"ascin.case-manifest.v1","case":case,
        "brief":{"section":"reviewed/intake","revision":1},"criteria":{"section":"reviewed/intake","revision":1},"entries":entries}))
}

fn purpose(path: &str) -> &str {
    let field = path.rsplit('.').next().unwrap_or(path);
    match field {
        "regression" => "source_regression",
        "program" | "installed_program" => "installed_program",
        "fixture" | "fixtures" => "fixture",
        "recipe" => "installed_recipe",
        "plan" | "batch_plan_artifact" => "test_plan",
        "patch" => "source_patch",
        "checkpoint" => "composition_checkpoint",
        "resolution" => "composition_resolution",
        _ => "artifact_reference",
    }
}
fn collect(
    db: &Connection,
    job: &str,
    value: &Value,
    path: &str,
    provenance: &Value,
    entries: &mut Vec<Value>,
) -> Result<()> {
    let mut scoped = provenance.clone();
    if let Some(criterion) = value.get("criterion").or_else(|| value.get("criteria")) {
        scoped["criterion"] = criterion.clone();
    }
    let provenance = &scoped;
    if let Some(id) = value.as_str().filter(|_| {
        matches!(
            purpose(path),
            "installed_program" | "fixture" | "installed_recipe" | "test_plan"
        )
    }) {
        use rusqlite::OptionalExtension;
        let artifact: Option<String> = db
            .query_row(
                "SELECT result FROM calls WHERE id=? AND state='succeeded'
            AND tool='artifact.put.v1' AND artifact_sha256 IS NOT NULL",
                [id],
                |r| r.get(0),
            )
            .optional()?;
        if let Some(artifact) = artifact {
            collect(
                db,
                job,
                &serde_json::from_str::<Value>(&artifact)?,
                path,
                provenance,
                entries,
            )?;
        }
        return Ok(());
    }
    if let (Some(id), Some(sha), Some(size)) = (
        value["invocation"].as_str(),
        value["sha256"].as_str(),
        value["size"].as_u64(),
    ) {
        let valid: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM calls WHERE id=? AND state='succeeded' AND artifact_sha256=?)",
            params![id,sha],|r|r.get(0))?;
        if !valid
            || !(crate::capabilities::accessible(db, job, id)?
                || retained_artifact(db, job, value)?)
        {
            return Err(format!("manifest artifact reference lacks settled custody: {id}").into());
        }
        entries.push(json!({"purpose":purpose(path),"field":path,"reference":{"invocation":id,"sha256":sha,"size":size},
            "criterion":provenance.get("criterion"),"provenance":provenance}));
        return Ok(());
    }
    match value {
        Value::Object(fields) => {
            for (key, child) in fields {
                collect(
                    db,
                    job,
                    child,
                    &if path.is_empty() {
                        key.clone()
                    } else {
                        format!("{path}.{key}")
                    },
                    provenance,
                    entries,
                )?;
            }
        }
        Value::Array(items) => {
            for child in items {
                collect(db, job, child, path, provenance, entries)?;
            }
        }
        _ => (),
    }
    Ok(())
}

/// Projection may run after the producing assignment settled. Reuse only custody already
/// retained by Core, never references in the result currently being projected.
fn retained_artifact(db: &Connection, job: &str, reference: &Value) -> Result<bool> {
    Ok(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM occurrences o JOIN calls a ON a.id=o.id
         JOIN case_record_revisions r ON r.case_id=COALESCE(
             (SELECT case_id FROM batch_case_occurrences WHERE occurrence=o.id),o.issue)
         JOIN calls retained ON retained.id=r.receipt AND retained.state='succeeded'
         WHERE a.job=?1 AND (
             (r.section NOT LIKE 'restricted/%'
              AND json_extract(r.content,'$.artifact.invocation')=?2
              AND json_extract(r.content,'$.artifact.sha256')=?3
              AND json_extract(r.content,'$.artifact.size')=?4)
             OR (r.section GLOB 'reviewed/manifest-*/page-*' AND EXISTS(
                 SELECT 1 FROM json_each(r.content,'$.entries') e
                 WHERE json_extract(e.value,'$.reference.invocation')=?2
                   AND json_extract(e.value,'$.reference.sha256')=?3
                   AND json_extract(e.value,'$.reference.size')=?4))))",
        params![
            job,
            reference["invocation"].as_str(),
            reference["sha256"].as_str(),
            reference["size"].as_u64()
        ],
        |r| r.get(0),
    )?)
}

/// Refresh only the derived index. Its immutable pages preserve every approved historical pin.
pub fn refresh(db: &Connection, case: &str, receipt: &str) -> Result<Value> {
    crate::case_records::ensure_case(db, case)?;
    let manifest = project(db, case)?;
    let digest = format!("{:x}", Sha256::digest(manifest.to_string().as_bytes()));
    let previous = crate::case_records::read(db, case, "reviewed/manifest", None)?;
    if let Some(previous) = &previous {
        if previous["content"]["sha256"] == digest {
            return Ok(previous.clone());
        }
    }
    let entries = manifest["entries"]
        .as_array()
        .ok_or("manifest entries missing")?;
    // Split by encoded bytes as well as entry count. No catalog read is unbounded.
    let mut pages: Vec<Vec<Value>> = Vec::new();
    let mut page = Vec::new();
    let mut bytes = 0;
    for entry in entries {
        let size = entry.to_string().len();
        if size > 14000 {
            return Err(
                "manifest entry exceeds section budget; retain long bodies by reference".into(),
            );
        }
        if bytes + size > 14000 || page.len() == 8 {
            pages.push(std::mem::take(&mut page));
            bytes = 0;
        }
        page.push(entry.clone());
        bytes += size;
    }
    if !page.is_empty() {
        pages.push(page);
    }
    for (i, entries) in pages.iter().enumerate() {
        let section = format!("reviewed/manifest-{digest}/page-{i}");
        if crate::case_records::read(db, case, &section, Some(1))?.is_none() {
            crate::case_records::put_validated(
                db,
                case,
                &section,
                0,
                &json!({"entries":entries}),
                "core:manifest",
                None,
                "",
                receipt,
            )?;
        }
    }
    let revision = previous
        .as_ref()
        .and_then(|v| v["revision"].as_u64())
        .unwrap_or(0);
    let root = json!({"schema":"ascin.case-manifest.v1","sha256":digest,"pages":pages.len(),
        "count":entries.len(),"page_section_prefix":format!("reviewed/manifest-{digest}/page-"),
        "page_revision":1,"brief":manifest["brief"],"criteria":manifest["criteria"]});
    crate::case_records::put_validated(
        db,
        case,
        "reviewed/manifest",
        revision,
        &root,
        "core:manifest",
        None,
        "",
        receipt,
    )?;
    crate::case_records::read(db, case, "reviewed/manifest", None)?
        .ok_or_else(|| "manifest unavailable".into())
}

/// Exact content-addressed references in immutable manifest pages extend case custody.
/// A known digest alone, another case, or an unindexed receipt never grants access.
pub fn readable_artifact(db: &Connection, job: &str, reference: &Value) -> Result<bool> {
    let allowed: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM calls a JOIN occurrences o ON o.id=a.id
        JOIN case_record_revisions r ON r.case_id=COALESCE((SELECT case_id FROM batch_case_occurrences WHERE occurrence=o.id),o.issue) JOIN json_each(r.content,'$.entries') e
        WHERE a.job=?1 AND a.state='running' AND r.section GLOB 'reviewed/manifest-*/page-*'
        AND (json_type(o.request,'$.test_evidence') IS NOT 'object' OR r.section GLOB (
             SELECT json_extract(m.content,'$.page_section_prefix')||'*'
             FROM case_record_revisions h JOIN case_record_revisions m ON m.case_id=h.case_id
             AND m.section='reviewed/manifest' AND m.revision=json_extract(h.content,'$.manifest.revision')
             WHERE h.case_id=r.case_id AND h.section='reviewed/handoff-'||o.id AND h.revision=1))
        AND json_extract(e.value,'$.reference.invocation')=?2
        AND json_extract(e.value,'$.reference.sha256')=?3
        AND json_extract(e.value,'$.reference.size')=?4)",
        params![
            job,
            reference["invocation"].as_str(),
            reference["sha256"].as_str(),
            reference["size"].as_u64()
        ],
        |r| r.get(0),
    )?;
    Ok(allowed)
}

/// Receipt catalog access uses the same logical-case custody as retained artifacts.
pub fn readable_receipt(db: &Connection, assignment: &str, receipt: &str) -> Result<bool> {
    Ok(db.query_row("SELECT EXISTS(SELECT 1 FROM occurrences o JOIN calls a ON a.id=o.id
        JOIN case_record_revisions r ON r.case_id=COALESCE((SELECT case_id FROM batch_case_occurrences WHERE occurrence=o.id),o.issue) JOIN json_each(r.content,'$.entries') e
        JOIN calls c ON c.id=?2 AND c.state='succeeded'
        WHERE o.id=?1 AND a.state='running' AND r.section GLOB 'reviewed/manifest-*/page-*'
        AND (json_type(o.request,'$.test_evidence') IS NOT 'object' OR (
             json_extract(e.value,'$.purpose') NOT IN ('approved_plan','approval_bindings')
             AND r.section GLOB (
             SELECT json_extract(m.content,'$.page_section_prefix')||'*'
             FROM case_record_revisions h JOIN case_record_revisions m ON m.case_id=h.case_id
             AND m.section='reviewed/manifest' AND m.revision=json_extract(h.content,'$.manifest.revision')
             WHERE h.case_id=r.case_id AND h.section='reviewed/handoff-'||o.id AND h.revision=1)))
        AND (json_extract(e.value,'$.reference.invocation')=?2 OR
             (json_type(e.value,'$.frozen_member') IS NULL AND json_extract(e.value,'$.provenance.receipt')=?2)))",
        params![assignment,receipt],|r|r.get(0))?)
}

/// Persist scope text and order before a provider starts. Assignment retries reuse this pin.
pub fn bind_handoff(db: &Connection, assignment: &str, instructions: &str) -> Result<Value> {
    let (case, job): (String, String) = db.query_row(
        "SELECT COALESCE((SELECT case_id FROM batch_case_occurrences WHERE occurrence=o.id),o.issue),c.job FROM occurrences o JOIN calls c ON c.id=o.id WHERE o.id=?",
        [assignment],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    let section = format!("reviewed/handoff-{assignment}");
    if let Some(saved) = crate::case_records::read(db, &case, &section, Some(1))? {
        return Ok(saved);
    }
    let manifest = refresh(db, &case, assignment)?;
    let bound = crate::jobs::lookup(db, &job)?.ok_or("assignment job unavailable")?;
    let (state, worker): (String, String) = db.query_row(
        "SELECT c.state,o.worker FROM occurrences o JOIN calls c ON c.id=o.id WHERE o.id=?",
        [assignment],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    let actor = if state == "running" {
        crate::participants::Actor::Assignment(assignment.into())
    } else {
        crate::participants::Actor::Participant(worker)
    };
    let scopes = crate::jobs::durable_start_here(db, &actor, &bound)?;
    let read_first_note = crate::jobs::read_first_note(
        db,
        &actor,
        &bound,
        16000usize.saturating_sub(instructions.len()),
    )?;
    let context: Value = serde_json::from_str(instructions).unwrap_or(Value::Null);
    let material = json!({"instructions":instructions,"read_first_note":read_first_note,"start_here":scopes,
        "required_references":context.get("required_references"),"read_first":context.get("read_first"),
        "context_start_here":context.get("start_here"),"evidence":context.get("evidence")});
    let text = material.to_string();
    let mut chunks = Vec::new();
    let mut start = 0;
    let mut ordinal = 0;
    while start < text.len() {
        let mut end = (start + 8000).min(text.len());
        while !text.is_char_boundary(end) {
            end -= 1;
        }
        let chunk_section = format!("{section}/scope-{ordinal}");
        crate::case_records::put_validated(
            db,
            &case,
            &chunk_section,
            0,
            &json!({"text":&text[start..end]}),
            "core:handoff",
            Some(assignment),
            "",
            assignment,
        )?;
        chunks.push(json!({"section":chunk_section,"revision":1}));
        start = end;
        ordinal += 1;
    }
    let pin = json!({"manifest":{"section":"reviewed/manifest","revision":manifest["revision"]},
        "scope_chunks":chunks,"scope_sha256":format!("{:x}",Sha256::digest(text.as_bytes())),
        "scope_format":"concatenate text chunks in order, then parse JSON"});
    crate::case_records::put_validated(
        db,
        &case,
        &section,
        0,
        &pin,
        "core:handoff",
        Some(assignment),
        "",
        assignment,
    )?;
    crate::case_records::read(db, &case, &section, Some(1))?
        .ok_or_else(|| "handoff unavailable".into())
}

pub fn handoff_pin(db: &Connection, assignment: &str) -> rusqlite::Result<Option<Value>> {
    use rusqlite::OptionalExtension;
    db.query_row("SELECT json_object('case',COALESCE((SELECT case_id FROM batch_case_occurrences WHERE occurrence=o.id),o.issue),'section',r.section,'revision',r.revision) FROM occurrences o
        JOIN case_record_revisions r ON r.case_id=COALESCE((SELECT case_id FROM batch_case_occurrences WHERE occurrence=o.id),o.issue) AND r.section='reviewed/handoff-'||o.id
        WHERE o.id=? AND r.revision=1",[assignment],|r|r.get::<_,String>(0)).optional()
        .map(|s|s.map(|v|serde_json::from_str(&v).expect("SQLite JSON")))
}

pub fn catalog(
    db: &Connection,
    case: &str,
    revision: Option<u64>,
    purpose: Option<&str>,
    offset: usize,
    limit: usize,
) -> Result<Value> {
    let root = crate::case_records::read(db, case, "reviewed/manifest", revision)?
        .ok_or("manifest revision not found")?;
    if limit == 0 || limit > 64 {
        return Err("manifest page limit must be 1..64".into());
    }
    let prefix = root["content"]["page_section_prefix"]
        .as_str()
        .ok_or("invalid manifest prefix")?;
    let mut query=db.prepare("SELECT e.value FROM case_record_revisions r JOIN json_each(r.content,'$.entries') e
        WHERE r.case_id=?1 AND r.revision=1 AND r.section GLOB ?2
        AND (?3 IS NULL OR json_extract(e.value,'$.purpose')=?3)
        ORDER BY CAST(substr(r.section,length(?4)+1) AS INTEGER),CAST(e.key AS INTEGER) LIMIT ?5 OFFSET ?6")?;
    let rows = query.query_map(
        params![
            case,
            format!("{prefix}*"),
            purpose,
            prefix,
            limit + 1,
            offset
        ],
        |r| r.get::<_, String>(0),
    )?;
    let mut entries = rows
        .map(|r| Ok(serde_json::from_str::<Value>(&r?)?))
        .collect::<Result<Vec<_>>>()?;
    let more = entries.len() > limit;
    entries.truncate(limit);
    Ok(
        json!({"case":case,"section":"reviewed/manifest","revision":root["revision"],
        "entries":entries,"next":if more{Some(offset+limit)}else{None}}),
    )
}

/// Read only the immutable manifest named by the current assignment's handoff.
pub fn test_evidence(
    db: &Connection,
    case: &str,
    assignment: &str,
    revision: Option<u64>,
    purpose: Option<&str>,
    criterion: Option<&str>,
    offset: usize,
    limit: usize,
) -> Result<Value> {
    if !(1..=64).contains(&limit) || offset > i64::MAX as usize - limit {
        return Err("invalid evidence page bounds".into());
    }
    if purpose.is_none() && criterion.is_none() {
        return Err("test evidence needs a purpose or criterion".into());
    }
    let handoff = crate::case_records::read(
        db, case, &format!("reviewed/handoff-{assignment}"), Some(1),
    )?.ok_or("admitted handoff unavailable")?;
    let pinned = handoff["content"]["manifest"]["revision"].as_u64().ok_or("missing manifest pin")?;
    if revision.is_some_and(|r| r != pinned) {
        return Err("test evidence revision differs from the admitted manifest".into());
    }
    let root = crate::case_records::read(db, case, "reviewed/manifest", Some(pinned))?
        .ok_or("admitted manifest unavailable")?;
    let prefix = root["content"]["page_section_prefix"].as_str().ok_or("invalid manifest prefix")?;
    let page_revision = root["content"]["page_revision"].as_u64().ok_or("missing manifest page revision")?;
    let request: String = db.query_row("SELECT request FROM occurrences WHERE id=?", [assignment], |r| r.get(0))?;
    let request: Value = serde_json::from_str(&request)?;
    let selection = &request["test_evidence"];
    let baseline = selection["baseline"].as_str();
    let patch = selection["patch"].as_str();
    let recipe = selection["recipe"].as_str();
    let candidate_baseline = baseline.filter(|_| purpose == Some("candidate_result"));
    let approval_chain = (purpose == Some("regression_approval"))
        .then(|| selection["approval_chain"].to_string());
    let (actual_purpose, field, id) = match purpose {
        Some("active_regression") =>
            (Some("source_regression"), Some("$.provenance.receipt"), baseline),
        Some("baseline_result") =>
            (Some("receipt"), Some("$.reference.invocation"), baseline),
        Some("candidate_patch") =>
            (Some("artifact"), Some("$.reference.invocation"), patch),
        Some("candidate_result") =>
            (Some("source_check"), Some("$.patch.invocation"), patch),
        Some("installed_recipe") if recipe.is_some() =>
            (Some("artifact"), Some("$.reference.invocation"), recipe),
        Some("regression_approval") => (Some("report"), None, None),
        Some("approval_bindings") => (Some("approval_binding"), None, None),
        other => (other, None, None),
    };
    let mut query = db.prepare(
        "SELECT e.value FROM case_record_revisions r JOIN json_each(r.content,'$.entries') e
         WHERE r.case_id=?1 AND r.revision=?2 AND r.section GLOB ?3
         AND (?4 IS NULL OR json_extract(e.value,'$.purpose')=?4)
         AND json_extract(e.value,'$.purpose') NOT IN ('approved_plan','approval_bindings')
         AND (?5 IS NULL OR json_extract(e.value,?5)=?6)
         AND (?7 IS NULL OR json_extract(e.value,'$.criterion')=?7
              OR EXISTS(SELECT 1 FROM json_each(e.value,'$.criterion') WHERE value=?7)
              OR EXISTS(SELECT 1 FROM json_each(e.value,'$.assertions') WHERE value=?7))
         AND (?11 IS NULL OR json_extract(e.value,'$.reference.invocation') IN (SELECT value FROM json_each(?11)))
         AND (?12 IS NULL OR json_extract(e.value,'$.regression') IN (
             SELECT json_extract(exact.value,'$.reference')
             FROM case_record_revisions pinned JOIN json_each(pinned.content,'$.entries') exact
             WHERE pinned.case_id=?1 AND pinned.revision=?2 AND pinned.section GLOB ?3
             AND json_extract(exact.value,'$.purpose')='source_regression'
             AND json_extract(exact.value,'$.provenance.receipt')=?12))
         ORDER BY CAST(substr(r.section,length(?8)+1) AS INTEGER), CAST(e.key AS INTEGER)
         LIMIT ?9 OFFSET ?10",
    )?;
    let rows = query.query_map(
        params![case, page_revision, format!("{prefix}*"), actual_purpose, field, id,
            criterion, prefix, limit + 1, offset, approval_chain, candidate_baseline],
        |r| r.get::<_, String>(0),
    )?;
    let mut entries = Vec::new();
    let mut bytes = 0;
    let mut next = None;
    for row in rows {
        let row = row?;
        if entries.len() == limit || (!entries.is_empty() && bytes + row.len() > 15000) {
            next = Some(offset + entries.len());
            break;
        }
        bytes += row.len();
        entries.push(serde_json::from_str::<Value>(&row)?);
    }
    Ok(json!({"case":case,"section":"reviewed/manifest","revision":pinned,
        "entries":entries,"next":next}))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::{Tool, Work};
    use std::sync::Mutex;
    fn work(id: &str, tool: &str, input: Value) -> Work {
        Work {
            participant: false,
            id: id.into(),
            tool: Tool {
                id: tool.into(),
                description: "".into(),
                program: "@ascin".into(),
                args: vec![],
                output_binary: None,
                protocol: None,
                input_schema: None,
                artifact_field: None,
                output_schema: None,
            },
            source: ".".into(),
            commit: Some("source-pin".into()),
            input,
        }
    }
    fn fixture(db: &Connection) {
        db.execute_batch("CREATE TABLE calls(id TEXT PRIMARY KEY,tool TEXT,job TEXT,state TEXT,input TEXT,result TEXT,artifact_sha256 TEXT);
            CREATE TABLE jobs(id TEXT,owner TEXT);
            CREATE TABLE job_source_commits(job TEXT,role TEXT,commit_id TEXT);
            CREATE TABLE assignments(invocation TEXT,settings TEXT);
            CREATE TABLE assignment_calls(invocation TEXT,assignment TEXT);
            CREATE TABLE occurrences(id TEXT PRIMARY KEY,issue TEXT,request TEXT);
            CREATE TABLE occurrence_handoffs(assignment TEXT,invocation TEXT);
            CREATE TABLE handoffs(invocation TEXT,recipient TEXT);
            CREATE TABLE tools(id TEXT);CREATE TABLE job_actions(job_type TEXT,tool TEXT,role TEXT,operation TEXT);
            CREATE TABLE job_scratch(source_set TEXT,name TEXT,invocation TEXT,PRIMARY KEY(source_set,name));
            CREATE VIEW job_source_sets AS SELECT id AS job,'job:'||id AS source_set FROM jobs;").unwrap();
        db.execute_batch(include_str!("case_records.sql")).unwrap();
        db.execute_batch(include_str!("batch_case_records.sql")).unwrap();
        db.execute_batch("INSERT INTO jobs VALUES('origin',NULL),('jt',NULL),('jr',NULL),('jo',NULL);
            INSERT INTO calls VALUES('case','intake','origin','succeeded','{\"request\":\"original brief\",\"criteria\":[\"keep pins\"]}',NULL,NULL);
            INSERT INTO calls VALUES('other-case','intake','origin','succeeded','{}',NULL,NULL);
            INSERT INTO job_source_commits VALUES('jt','source','exact-review-source');
            INSERT INTO occurrences VALUES('tester','case','{\"role\":\"tester.flow.v1\"}'),('reviewer','case','{\"role\":\"reviewer.flow.v1\"}'),('other','other-case','{}');
            INSERT INTO calls VALUES('tester','agent','jt','running','{}',NULL,NULL),('reviewer','agent','jr','running','{}',NULL,NULL),('other','agent','jo','running','{}',NULL,NULL);
            INSERT INTO assignments VALUES('tester','{\"id\":\"tester.flow.v1\",\"tools\":[{\"id\":\"case.record.read.v1\"}]}');
            INSERT INTO assignments SELECT 'reviewer',replace(settings,'tester.flow.v1','reviewer.flow.v1') FROM assignments WHERE invocation='tester';
            INSERT INTO assignments SELECT 'other',settings FROM assignments WHERE invocation='tester';
            INSERT INTO calls VALUES('read','case.record.read.v1','jr','running','{}',NULL,NULL),('foreign-read','case.record.read.v1','jo','running','{}',NULL,NULL);
            INSERT INTO assignment_calls VALUES('read','reviewer'),('foreign-read','other');").unwrap();
    }
    fn call(db: &Connection, id: &str, tool: &str, result: Value, sha: Option<&str>) {
        db.execute(
            "INSERT INTO calls VALUES(?,?,'jt','succeeded','{}',?,?)",
            params![id, tool, result.to_string(), sha],
        )
        .unwrap();
        db.execute("INSERT INTO assignment_calls VALUES(?,'tester')", [id])
            .unwrap();
    }

    fn accepted_native_proof() -> (Connection, Value, Value) {
        let db=Connection::open_in_memory().unwrap();
        fixture(&db);
        db.execute_batch("ALTER TABLE calls ADD COLUMN caller TEXT;
            ALTER TABLE occurrences ADD COLUMN report TEXT;
            CREATE TABLE production_eligibility(issue TEXT PRIMARY KEY,member TEXT);
            UPDATE occurrences SET request='{\"role\":\"acceptor.flow.v1\"}',report='acceptance' WHERE id='reviewer';
            UPDATE calls SET state='succeeded' WHERE id='reviewer';").unwrap();
        let proof=json!({"invocation":"native-proof","sha256":"a".repeat(64),"size":42});
        let checks=json!({"issue":"case","definition":"d".repeat(64)});
        let deployed=json!({"commit":"c".repeat(40),"artifact_sha256":"b".repeat(64),"installed_checks":checks});
        let mut verified=deployed.clone(); verified["passed"]=json!(true);verified["probe_result"]=proof.clone();
        for (id,tool,job,input,result,sha) in [
            ("native-proof","artifact.put.v1","native-proof-job",json!({}),proof.clone(),Some("a".repeat(64))),
            ("deploy","maintenance.deploy.v1","flow-deployment",json!({"publication_receipt":"build"}),deployed,None),
            ("verify","maintenance.observe.v1","flow-deployment",json!({"deployment_receipt":"deploy"}),verified,None),
            ("proof-read","artifact.read.v1","jr",json!({}),json!({"reference":proof,"content":"retained proof"}),None),
            ("acceptance","case.report.v1","jr",json!({}),json!({"outcome":"passed","detail":"accepted","evidence":["proof-read"]}),None),
        ] {
            db.execute("INSERT INTO calls(id,tool,job,state,input,result,artifact_sha256,caller)
                VALUES(?,?,?,'succeeded',?,?,?,'participant:flow-route')",
                params![id,tool,job,input.to_string(),result.to_string(),sha]).unwrap();
        }
        db.execute_batch("INSERT INTO assignment_calls VALUES('proof-read','reviewer'),('acceptance','reviewer');").unwrap();
        let accepted=json!({"issue":"case","definition":"d".repeat(64),"publication_receipt":"build",
            "publication":{"commit":"c".repeat(40)},"artifact_sha256":"b".repeat(64),
            "disposable_deployment":"deploy","disposable_verification":"verify",
            "disposable_occurrence":"reviewer","disposable_acceptance":"acceptance"});
        db.execute("INSERT INTO production_eligibility VALUES('case',?)",[accepted.to_string()]).unwrap();
        (db,accepted,proof)
    }

    #[test]
    fn linked_utility_recipe_has_exact_custody_after_owner_continuation() {
        let db=Connection::open_in_memory().unwrap();fixture(&db);
        db.execute_batch("CREATE TABLE production_batches(id TEXT,stage TEXT,proof TEXT,members TEXT,request TEXT);
            UPDATE jobs SET owner=id;
            UPDATE calls SET tool='flow.start.v1' WHERE id='case';
            INSERT INTO calls VALUES('member','flow.start.v1','origin','succeeded','{}',NULL,NULL);
            INSERT INTO jobs VALUES('parent-work','parent-owner');").unwrap();
        let recipe=json!({"invocation":"parent-recipe","sha256":"a".repeat(64),"size":42});
        db.execute("INSERT INTO calls VALUES('parent-recipe','artifact.put.v1','parent-work','succeeded','{}',?1,?2)",
            params![recipe.to_string(),"a".repeat(64)]).unwrap();
        let proof=json!({"utility_requests":{"utility.compare.v1":{"case":"case","issue":"member",
            "recipe":recipe,"report":"parent-plan","assertion":"held"}}});
        let members=json!([{"issue":"member","batch_acceptance":{"plan":{"criterion":"Keep the held target",
            "assertions":["held","reconcile"]}}}]);
        db.execute("INSERT INTO production_batches VALUES('parent','queued',?1,?2,'{\"revision\":3}')",
            params![proof.to_string(),members.to_string()]).unwrap();
        call(&db,"mediator-report","case.report.v1",json!({"outcome":"clarification",
            "detail":json!({"diagnostic":{"recipe":recipe}}).to_string()}),None);
        assert!(refresh(&db,"case","mediator-report").unwrap_err().to_string().contains("lacks settled custody"));
        assert!(!crate::capabilities::accessible(&db,"jr","parent-recipe").unwrap());
        crate::production_batch::retain_utility_parent(&db,"case").unwrap();
        refresh(&db,"case","mediator-report").unwrap();
        assert!(retained_artifact(&db,"jr",&recipe).unwrap());
        assert!(!retained_artifact(&db,"jo",&recipe).unwrap());
        let raw:String=db.query_row("SELECT content FROM case_record_revisions WHERE section LIKE 'reviewed/utility-dependency-%'",[],|r|r.get(0)).unwrap();
        assert_eq!(serde_json::from_str::<Value>(&raw).unwrap()["approved_plan"]["assertions"],json!(["held","reconcile"]));
        let count=db.query_row("SELECT count(*) FROM case_record_revisions WHERE section LIKE 'reviewed/utility-dependency-%'",[],|r|r.get::<_,i64>(0)).unwrap();
        crate::production_batch::retain_utility_parent(&db,"case").unwrap();
        assert_eq!(count,db.query_row("SELECT count(*) FROM case_record_revisions WHERE section LIKE 'reviewed/utility-dependency-%'",[],|r|r.get::<_,i64>(0)).unwrap());
        assert!(!retained_artifact(&db,"jr",&json!({"invocation":"parent-recipe","sha256":"a".repeat(64),"size":43})).unwrap());
        db.execute("UPDATE production_batches SET proof=json_set(proof,'$.utility_requests.\"utility.compare.v1\".recipe.size',43)",[]).unwrap();
        assert!(crate::production_batch::retain_utility_parent(&db,"case").is_err());
    }

    #[test]
    fn native_verify_proof_is_retained_and_frozen_without_assignment_origin() {
        let (db,_,proof)=accepted_native_proof();
        assert!(!project(&db,"case").unwrap()["entries"].as_array().unwrap().iter()
            .any(|entry| entry["reference"]==proof));
        crate::batch_case_records::freeze(&db,"batch",1,"case").unwrap();
        let read_frozen=|revision| {
            let raw:String=db.query_row("SELECT manifest FROM batch_member_manifests WHERE placement_revision=?",
                [revision],|r|r.get(0)).unwrap();
            serde_json::from_str::<Value>(&raw).unwrap()
        };
        let original=read_frozen(1);
        assert!(original["entries"].as_array().unwrap().iter()
            .any(|entry| entry["reference"]==proof && entry["purpose"]=="installed_verification"));
        crate::batch_case_records::freeze(&db,"batch",2,"case").unwrap();
        assert_eq!(original,read_frozen(2));
        assert_eq!(db.query_row("SELECT count(*) FROM case_record_revisions
            WHERE section='reviewed/disposable-verification-proof-verify'",[],|r|r.get::<_,i64>(0)).unwrap(),1);
        assert!(!readable_artifact(&db,"jo",&proof).unwrap());
    }

    #[test]
    fn native_verify_proof_rejects_substitution_and_missing_acceptor_inspection() {
        for variant in ["case","definition","source","binary","proof","failed","uncited","unread","link"] {
            let (db,_,_)=accepted_native_proof();
            match variant {
                "uncited"=>{db.execute("UPDATE calls SET result=json_set(result,'$.evidence',json('[]')) WHERE id='acceptance'",[]).unwrap();},
                "unread"=>{db.execute("DELETE FROM assignment_calls WHERE invocation='proof-read'",[]).unwrap();},
                "link"=>{db.execute("UPDATE calls SET input='{}' WHERE id='verify'",[]).unwrap();},
                _=>{
                    let path=match variant {"case"=>"$.installed_checks.issue","definition"=>"$.installed_checks.definition",
                        "source"=>"$.commit","binary"=>"$.artifact_sha256","proof"=>"$.probe_result.sha256",_=>"$.passed"};
                    db.execute("UPDATE calls SET result=json_set(result,?,?) WHERE id='verify'",params![path,"substituted"]).unwrap();
                }
            }
            assert!(crate::batch_case_records::freeze(&db,"batch",1,"case").is_err(),"{variant}");
            assert_eq!(db.query_row("SELECT count(*) FROM batch_member_manifests",[],|r|r.get::<_,i64>(0)).unwrap(),0);
        }
    }
    #[test]
    fn settled_role_can_project_established_case_custody_without_legacy_job_grant() {
        for through_manifest in [false, true] {
            let db = Connection::open_in_memory().unwrap();
            fixture(&db);
            db.execute_batch("UPDATE jobs SET owner=id; UPDATE calls SET state='succeeded' WHERE id IN ('tester','reviewer');").unwrap();
            let artifact = json!({"invocation":"program","sha256":"a".repeat(64),"size":42});
            call(
                &db,
                "program",
                "artifact.put.v1",
                artifact.clone(),
                Some(&"a".repeat(64)),
            );
            if through_manifest {
                refresh(&db, "case", "program").unwrap();
            } else {
                crate::case_records::ensure_case(&db, "case").unwrap();
                crate::case_records::put_validated(
                    &db,
                    "case",
                    "draft/tester.flow.v1/program",
                    0,
                    &json!({"artifact":artifact}),
                    "tester",
                    Some("tester"),
                    "pin",
                    "program",
                )
                .unwrap();
            }
            assert!(!crate::capabilities::accessible(&db, "jr", "program").unwrap());
            assert!(retained_artifact(&db, "jr", &artifact).unwrap());
            assert!(!retained_artifact(&db, "jo", &artifact).unwrap());
            let check = json!({"regression":artifact,"passed":true});
            db.execute("INSERT INTO calls VALUES('later-check','case.check.v1','jr','succeeded','{}',?,NULL)",[check.to_string()]).unwrap();
            db.execute(
                "INSERT INTO assignment_calls VALUES('later-check','reviewer')",
                [],
            )
            .unwrap();
            refresh(&db, "case", "later-check").unwrap();
            // A forged current result cannot bootstrap custody for an unrelated artifact.
            db.execute(
                "INSERT INTO calls VALUES('secret','artifact.put.v1','jo','succeeded','{}',?,?)",
                params![
                    json!({"invocation":"secret","sha256":"b".repeat(64),"size":9}).to_string(),
                    "b".repeat(64)
                ],
            )
            .unwrap();
            let forged =
                json!({"regression":{"invocation":"secret","sha256":"b".repeat(64),"size":9}});
            db.execute(
                "INSERT INTO calls VALUES('forged','case.check.v1','jr','succeeded','{}',?,NULL)",
                [forged.to_string()],
            )
            .unwrap();
            db.execute(
                "INSERT INTO assignment_calls VALUES('forged','reviewer')",
                [],
            )
            .unwrap();
            assert!(refresh(&db, "case", "forged")
                .unwrap_err()
                .to_string()
                .contains("lacks settled custody"));
        }
    }

    #[test]
    fn historical_catalog_registered_read_revision_immutability_and_case_custody() {
        let db = Connection::open_in_memory().unwrap();
        fixture(&db);
        let regression = json!({"invocation":"regression","sha256":"a".repeat(64),"size":12});
        let program = json!({"invocation":"program","sha256":"b".repeat(64),"size":13});
        call(
            &db,
            "regression",
            "artifact.put.v1",
            regression.clone(),
            regression["sha256"].as_str(),
        );
        call(
            &db,
            "program",
            "artifact.put.v1",
            program.clone(),
            program["sha256"].as_str(),
        );
        call(
            &db,
            "baseline",
            "case.check.v1",
            json!({"regression":regression,"passed":false}),
            None,
        );
        call(
            &db,
            "plan",
            "case.report.v1",
            json!({"detail":json!({"program":"program","criteria":["keep pins"]}).to_string()}),
            None,
        );
        let first = refresh(&db, "case", "plan").unwrap();
        let selected = catalog(&db, "case", Some(1), Some("source_regression"), 0, 1).unwrap();
        assert_eq!(selected["entries"][0]["reference"], regression);
        assert_eq!(
            selected["entries"][0]["provenance"]["source"]["source"],
            "exact-review-source"
        );
        assert_eq!(
            catalog(&db, "case", Some(1), Some("installed_program"), 0, 16).unwrap()["entries"][0]
                ["reference"],
            program
        );
        assert!(readable_artifact(&db, "jr", &regression).unwrap());
        assert!(readable_receipt(&db, "reviewer", "plan").unwrap());
        assert!(!readable_receipt(&db, "other", "plan").unwrap());
        assert!(!readable_artifact(&db, "jo", &regression).unwrap());
        assert!(!readable_artifact(
            &db,
            "jr",
            &json!({"invocation":"regression","sha256":"b".repeat(64),"size":12})
        )
        .unwrap());
        let db = Mutex::new(db);
        crate::case_records::run(&db,std::path::Path::new("."),&work("read","case.record.read.v1",json!({"section":"reviewed/manifest","revision":1,"purpose":"installed_program","limit":1}))).unwrap();
        assert!(crate::case_records::run(
            &db,
            std::path::Path::new("."),
            &work(
                "foreign-read",
                "case.record.read.v1",
                json!({"section":"reviewed/manifest","revision":1})
            )
        )
        .is_err());
        let db = db.lock().unwrap();
        call(
            &db,
            "new-report",
            "case.report.v1",
            json!({"detail":"later findings"}),
            None,
        );
        let second = refresh(&db, "case", "new-report").unwrap();
        assert_eq!(second["revision"], 2);
        assert_eq!(
            crate::case_records::read(&db, "case", "reviewed/manifest", Some(1))
                .unwrap()
                .unwrap(),
            first
        );
        assert!(db
            .execute("UPDATE case_record_revisions SET content='{}'", [])
            .is_err());
    }
    #[test]
    fn selective_evidence_uses_the_admitted_pin_and_preserves_exact_results() {
        let db = Connection::open_in_memory().unwrap();
        fixture(&db);
        let regression = json!({"invocation":"regression","sha256":"a".repeat(64),"size":12});
        call(&db, "regression", "artifact.put.v1", regression.clone(), regression["sha256"].as_str());
        for i in 0..24 {
            call(&db, &format!("irrelevant-{i}"), "case.report.v1", json!({"detail":"unrelated"}), None);
        }
        let baseline = json!({"regression":regression,"patch":null,"passed":false,
            "base":"pinned-base","tree":"baseline-tree","criteria":["exact-test"]});
        call(&db, "baseline", "case.check.v1", baseline.clone(), None);
        call(&db, "pending", "case.check.v1", baseline.clone(), None);
        db.execute("UPDATE calls SET state='running' WHERE id='pending'", []).unwrap();
        let patch = json!({"invocation":"patch","sha256":"b".repeat(64),"size":23});
        call(&db, "patch", "artifact.put.v1", patch.clone(), patch["sha256"].as_str());
        let mut passing = baseline.clone();
        passing["passed"] = json!(true);
        passing["tree"] = json!("candidate-tree");
        passing["patch"] = patch;
        call(&db, "passing", "case.check.v1", passing.clone(), None);
        let old = json!({"invocation":"old-regression","sha256":"c".repeat(64),"size":11});
        call(&db, "old-regression", "artifact.put.v1", old.clone(), old["sha256"].as_str());
        passing["regression"] = old;
        passing["criteria"] = json!(["superseded-test"]);
        call(&db, "superseded", "case.check.v1", passing, None);
        call(&db, "unapproved", "case.report.v1",
            json!({"detail":r#"{"batch_plan":"foreign-plan"}"#}), None);
        db.execute("UPDATE occurrences SET request=json_set(request,'$.test_evidence',json(?1)) WHERE id='reviewer'",
            [r#"{"baseline":"baseline","patch":"patch"}"#]).unwrap();
        let manifest = refresh(&db, "case", "baseline").unwrap();
        let pin = manifest["revision"].as_u64().unwrap();
        crate::case_records::put_validated(&db, "case", "reviewed/handoff-reviewer", 0,
            &json!({"manifest":{"section":"reviewed/manifest","revision":pin}}),
            "core:handoff", Some("reviewer"), "", "reviewer").unwrap();
        let query = |purpose, criterion, offset, limit| {
            test_evidence(&db, "case", "reviewer", None, purpose, criterion, offset, limit).unwrap()
        };
        let selected = query(Some("active_regression"), None, 0, 8);
        assert_eq!(selected["entries"][0]["reference"], regression);
        assert_eq!(selected["entries"][0]["provenance"]["source"]["source"], "exact-review-source");
        let first = query(Some("source_check"), Some("exact-test"), 0, 1);
        assert_eq!(first["entries"][0]["status"], "failed");
        assert_eq!(first["entries"][0]["tree"], "baseline-tree");
        assert_eq!(first["next"], 1);
        let second = query(Some("source_check"), Some("exact-test"), 1, 1);
        assert_eq!(second["entries"][0]["status"], "passed");
        assert_eq!(second["entries"][0]["tree"], "candidate-tree");
        assert!(second["next"].is_null());
        assert_eq!(query(Some("candidate_result"), None, 0, 8)["entries"], second["entries"]);
        assert_eq!(query(Some("approval_bindings"), None, 0, 8)["entries"], json!([]));
        assert!(!readable_receipt(&db, "reviewer", "pending").unwrap());
        assert!(!readable_receipt(&db, "other", "baseline").unwrap());
        assert!(!readable_receipt(&db, "reviewer", "foreign-plan").unwrap());
        call(&db, "later", "case.check.v1", baseline, None);
        let later = refresh(&db, "case", "later").unwrap()["revision"].as_u64().unwrap();
        assert_ne!(later, pin);
        assert!(test_evidence(&db, "case", "reviewer", Some(later), Some("source_check"), None, 0, 8).is_err());
        assert_eq!(query(Some("source_check"), Some("exact-test"), 0, 1), first);
        assert!(!readable_receipt(&db, "reviewer", "later").unwrap());
        assert!(readable_artifact(&db, "jr", &regression).unwrap());
    }

    #[test]
    fn scratch_clear_preserves_exact_case_artifact_for_fresh_role() {
        let db = Connection::open_in_memory().unwrap();
        fixture(&db);
        db.execute_batch("INSERT INTO calls VALUES('scratch','scratch.write.v1','jt','running','{}',NULL,NULL),('clear','scratch.clear.v1','jt','running','{}',NULL,NULL);
            INSERT INTO assignment_calls VALUES('scratch','tester'),('clear','tester');").unwrap();
        let db = Mutex::new(db);
        let state =
            std::env::temp_dir().join(format!("ascin-manifest-scratch-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&state);
        crate::contexts::scratch(
            &db,
            &state,
            &work(
                "scratch",
                "scratch.write.v1",
                json!({"name":"fixture.json","content":"exact fixture\n"}),
            ),
        )
        .unwrap();
        crate::contexts::scratch(&db, &state, &work("clear", "scratch.clear.v1", json!({})))
            .unwrap();
        let db = db.lock().unwrap();
        assert_eq!(
            db.query_row("SELECT COUNT(*) FROM job_scratch", [], |r| r
                .get::<_, u64>(0))
                .unwrap(),
            0
        );
        refresh(&db, "case", "scratch").unwrap();
        let entry = &catalog(&db, "case", None, Some("scratch_work"), 0, 16).unwrap()["entries"][0];
        let reference = &entry["reference"];
        assert!(readable_artifact(&db, "jr", reference).unwrap());
        assert_eq!(
            std::fs::read_to_string(
                state
                    .join("artifacts")
                    .join(reference["sha256"].as_str().unwrap())
            )
            .unwrap(),
            "exact fixture\n"
        );
        std::fs::remove_dir_all(state).unwrap();
    }
    #[test]
    fn durable_full_scope_order_survives_restart_and_replacement() {
        let path = std::env::temp_dir().join(format!("ascin-scope-{}.sqlite", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let root = env!("CARGO_MANIFEST_DIR");
        let pin = String::from_utf8(
            std::process::Command::new("git")
                .args(["-C", root, "rev-parse", "HEAD"])
                .output()
                .unwrap()
                .stdout,
        )
        .unwrap()
        .trim()
        .to_owned();
        let exact =
            crate::authoring::read_file(std::path::Path::new(root), &pin, "Cargo.toml").unwrap();
        let reason = "selected scope reason ".repeat(40);
        let instructions=json!({"instruction":"Preserve these exact scope lines.","required_references":["plan"],"read_first":["scope seven","scope one"],"evidence":[{"id":"plan","scope":"criterion-seven"}]}).to_string();
        {
            let db = Connection::open(&path).unwrap();
            fixture(&db);
            db.execute_batch("ALTER TABLE jobs ADD COLUMN receiver TEXT DEFAULT 'receiver';
                ALTER TABLE jobs ADD COLUMN job_type TEXT DEFAULT 'development';
                ALTER TABLE jobs ADD COLUMN source_set TEXT DEFAULT 'source';ALTER TABLE jobs ADD COLUMN candidate TEXT;
                ALTER TABLE occurrences ADD COLUMN worker TEXT DEFAULT 'worker';
                CREATE TABLE job_shared_sources(job TEXT,source_set TEXT);CREATE TABLE job_start_here(job TEXT,hints TEXT);
                CREATE TABLE source_members(source_set TEXT,role TEXT,operation TEXT,path TEXT);
                CREATE TABLE assignment_context(assignment TEXT,job TEXT);
                CREATE TABLE agent_actions(role TEXT,tool TEXT);
                CREATE TABLE agent_roles(id TEXT,job_type TEXT,source_set TEXT);
                CREATE TABLE participants(id TEXT,receiver TEXT,role TEXT);
                INSERT INTO agent_actions VALUES('reviewer.flow.v1','source.read.v1');
                INSERT INTO job_actions VALUES('development','source.read.v1','code','read');").unwrap();
            db.execute("UPDATE assignments SET settings=json_insert(settings,'$.tools[#]',json('{\"id\":\"source.read.v1\"}')) WHERE invocation='reviewer'",[]).unwrap();
            db.execute(
                "INSERT INTO source_members VALUES('source','code','read',?)",
                [root],
            )
            .unwrap();
            db.execute(
                "INSERT INTO job_source_commits VALUES('jr','code',?)",
                [&pin],
            )
            .unwrap();
            let hints=(1..=7).rev().map(|line|json!({"source_set":"source","role":"code","commit":pin,"path":"Cargo.toml","start_line":line,"end_line":line,"reason":reason})).collect::<Vec<_>>();
            db.execute(
                "INSERT INTO job_start_here VALUES('jr',?)",
                [json!(hints).to_string()],
            )
            .unwrap();
            call(
                &db,
                "plan",
                "case.report.v1",
                json!({"detail":"settled plan"}),
                None,
            );
            let record = bind_handoff(&db, "reviewer", &instructions).unwrap();
            assert_eq!(record["revision"], 1);
        }
        let db = Connection::open(&path).unwrap();
        let saved = crate::case_records::read(&db, "case", "reviewed/handoff-reviewer", Some(1))
            .unwrap()
            .unwrap();
        let mut material = String::new();
        for chunk in saved["content"]["scope_chunks"].as_array().unwrap() {
            let part =
                crate::case_records::read(&db, "case", chunk["section"].as_str().unwrap(), Some(1))
                    .unwrap()
                    .unwrap();
            material.push_str(part["content"]["text"].as_str().unwrap());
        }
        let material: Value = serde_json::from_str(&material).unwrap();
        assert_eq!(material["instructions"], instructions);
        assert_eq!(material["start_here"].as_array().unwrap().len(), 7);
        assert_eq!(material["start_here"][0]["reference"]["reason"], reason);
        assert_eq!(
            material["start_here"][0]["text"],
            exact.split_inclusive('\n').nth(6).unwrap()
        );
        assert_eq!(material["start_here"][6]["reference"]["start_line"], 1);
        assert_eq!(material["required_references"], json!(["plan"]));
        assert_eq!(material["read_first"], json!(["scope seven", "scope one"]));
        let db = Mutex::new(db);
        crate::case_records::run(
            &db,
            std::path::Path::new("."),
            &work(
                "read",
                "case.record.read.v1",
                json!({"section":"reviewed/handoff-reviewer","revision":1}),
            ),
        )
        .unwrap();
        assert!(crate::case_records::run(
            &db,
            std::path::Path::new("."),
            &work(
                "foreign-read",
                "case.record.read.v1",
                json!({"section":"reviewed/handoff-reviewer","revision":1})
            )
        )
        .is_err());
        drop(db);
        std::fs::remove_file(path).unwrap();
    }
}
