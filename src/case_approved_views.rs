//! Selective projections of the immutable assignment envelope and its admitted predecessors.
use super::{put_validated, read};
use crate::store::Result;
use rusqlite::{params, Connection, OptionalExtension};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

pub(super) const PREFIX: &str = "reviewed/assignment-";

pub(super) fn prefix(occurrence: &str) -> String {
    format!("{PREFIX}{occurrence}/")
}

struct Snapshot<'a> {
    db: &'a Connection,
    case: &'a str,
    occurrence: &'a str,
    prefix: String,
    pin: String,
}

impl Snapshot<'_> {
    fn put(&self, section: &str, content: &Value, receipt: &str) -> Result<()> {
        put_validated(
            self.db, self.case, section, 0, content, "core:assignment-context",
            Some(self.occurrence), &self.pin, receipt,
        )?;
        Ok(())
    }

    fn retain(&self, view: &str, content: &Value, receipt: &str) -> Result<Value> {
        let section = format!("{}{view}", self.prefix);
        let text = content.to_string();
        if text.len() <= 16384 {
            self.put(&section, content, receipt)?;
        } else {
            let page_prefix = format!("{section}/page-");
            let mut pages = 0;
            let mut start = 0;
            while start < text.len() {
                let mut end = (start + 7000).min(text.len());
                while !text.is_char_boundary(end) {
                    end -= 1;
                }
                self.put(
                    &format!("{page_prefix}{pages}"), &json!({"text": &text[start..end]}), receipt,
                )?;
                start = end;
                pages += 1;
            }
            self.put(
                &section,
                &json!({"page_section_prefix":page_prefix, "page_revision":1, "pages":pages,
                    "sha256":format!("{:x}",Sha256::digest(text.as_bytes())),
                    "format":"concatenate page text in order, then parse JSON"}),
                receipt,
            )?;
        }
        Ok(json!({"section":section, "revision":1}))
    }

    fn decisions(&self) -> Result<(Value, Value)> {
        // A continuation is sealed by its successor. Start at the admitted parent so
        // neither a decision on this occurrence nor one on a later occurrence can enter.
        let mut query = self.db.prepare(
            "WITH RECURSIVE ancestors(id,parent,depth) AS (
                SELECT p.id,p.parent,1
                FROM occurrences o JOIN occurrences p ON p.id=o.parent
                WHERE o.id=?1 AND p.issue=o.issue AND p.definition=o.definition
                    AND p.dispatcher=o.dispatcher
                UNION ALL
                SELECT p.id,p.parent,a.depth+1
                FROM ancestors a JOIN occurrences p ON p.id=a.parent
                JOIN occurrences o ON o.id=?1
                WHERE p.issue=o.issue AND p.definition=o.definition AND p.dispatcher=o.dispatcher
             )
             SELECT a.id,o.report,c.owner,c.answer
             FROM ancestors a JOIN continuations c ON c.parent=a.id
             JOIN occurrences o ON o.id=a.id
             ORDER BY a.depth",
        )?;
        let rows = query.query_map([self.occurrence], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, Option<String>>(1)?,
                r.get::<_, String>(2)?, r.get::<_, String>(3)?))
        })?;
        let mut decisions = Vec::new();
        for (index, row) in rows.enumerate() {
            let (parent, report, owner, answer) = row?;
            let rationale = self.retain(
                &format!("decision-{index}"), &json!({"case_continuation":answer}), &parent,
            )?;
            let answer = serde_json::from_str::<Value>(&answer).unwrap_or(Value::Null);
            decisions.push(json!({"parent":parent, "report":report, "owner":owner,
                "choice":answer["choice"].as_str(), "rationale":rationale}));
        }
        let latest = decisions.first().cloned().unwrap_or(Value::Null);
        Ok((latest, json!(decisions)))
    }
}

fn retain_batch_evidence(snapshot: &Snapshot<'_>, frozen: &Value) -> Result<Value> {
    let receipt = snapshot.occurrence;
    let mut evidence = serde_json::Map::new();
    if let Some(fields) = frozen.as_object() {
        for (index, (key, value)) in fields.iter().enumerate() {
            let view = format!("batch-evidence-{index}");
            let pointer = if key == "members" {
                let mut entries = Vec::new();
                for (n, member) in value.as_array().ok_or("missing frozen member evidence")?.iter().enumerate() {
                    entries.push(json!({"issue":member["issue"], "reference":
                        snapshot.retain(&format!("{view}/member-{n}"), member, receipt)?}));
                }
                snapshot.retain(&view, &json!(entries), receipt)?
            } else if matches!(key.as_str(), "programs" | "program_results") && value.is_object() {
                let mut entries = serde_json::Map::new();
                for (n, (issue, item)) in value.as_object().unwrap().iter().enumerate() {
                    entries.insert(issue.clone(), snapshot.retain(&format!("{view}/member-{n}"), item, receipt)?);
                }
                snapshot.retain(&view, &json!(entries), receipt)?
            } else {
                snapshot.retain(&view, value, receipt)?
            };
            evidence.insert(key.clone(), pointer);
        }
    }
    snapshot.retain("batch-evidence", &json!(evidence), receipt)
}

/// The frozen batch remains the admission authority. Project its validated
/// envelope into independent reads, without merging different members' programs,
/// criteria, manifests, or results. No new receipt or artifact grants are made here.
fn batch_snapshot(snapshot: &Snapshot<'_>, job: &str, request: &Value,
    context: &Value, manifest: &Value) -> Result<Value> {
    let receipt = snapshot.occurrence;
    let mut inputs = serde_json::Map::new();
    let fields = context.as_object().ok_or("missing batch control context")?;
    for (key, value) in fields {
        if matches!(key.as_str(), "instruction" | "stage" | "evidence" |
            "assignment" | "batch_evidence" | "members") {
            continue;
        }
        inputs.insert(key.clone(), snapshot.retain(&format!("task-input/{key}"), value, receipt)?);
    }
    let members = context["members"].as_array().ok_or("missing frozen membership")?;
    let mut membership = Vec::new();
    for (index, member) in members.iter().enumerate() {
        membership.push(json!({"issue":member["issue"],
            "reference":snapshot.retain(&format!("member-{index}"), member, receipt)?}));
    }
    let membership = snapshot.retain("members", &json!(membership), receipt)?;
    inputs.insert("members".into(), membership.clone());

    let evidence = retain_batch_evidence(snapshot, &context["batch_evidence"])?;
    inputs.insert("batch_evidence".into(), evidence.clone());
    let scope = snapshot.retain("scope", &json!({"batch":context["batch"],
        "revision":context["revision"], "members":membership}), receipt)?;
    let plan = snapshot.retain("plan", &json!({"definition":request["definition"],
        "stage":context["stage"], "source":context["source"], "prior":inputs["prior"],
        "batch_evidence":evidence}), receipt)?;
    let criteria = snapshot.retain("criteria", &json!({"members":membership,
        "batch_evidence":evidence, "purpose":"Read each member's approved batch_acceptance and its scoped results; no pending criterion is waived."}), receipt)?;
    let decision = snapshot.retain("decision", &json!({"prior":inputs["prior"],
        "batch_evidence":evidence}), receipt)?;
    let instruction = if request["role"] == crate::production_batch::MIGRATION_MEDIATOR
        && context["batch_evidence"]["planning_hold"].is_object()
    {
        json!("Resolve the scoped source/check-planning hold, not a migration or composition conflict. Read the planning_hold field through batch_evidence. Inspect the exact prior receipt, blocked report and every evidence receipt listed in its outcome; cite your own receipt.inspect.v1 invocations in the case.report evidence. If an in-scope correction is authorized, report passed with JSON detail containing exactly action (retry-planning), binding (copy the held binding verbatim), blocked_report (the held report receipt), and correction (bounded nonempty instructions for the same planner). Do not alter frozen membership, revision, source pin or acceptance requirements; for unresolved or out-of-authority decisions report clarification with the reason. Never approve delivery or waive acceptance.")
    } else if context["batch_evidence"]["planning_retry"].is_object() {
        json!(format!("{}\nRead the planning_retry field of batch_evidence and inspect the exact mediation report. Apply its bounded correction within the same planning stage and pinned scope; return the normal planning report and required evidence, including your inspection of the mediation receipt. Do not waive any later gate.",
            context["instruction"].as_str().unwrap_or_default()))
    } else { context["instruction"].clone() };
    let task = snapshot.retain("task", &json!({"stage":context["stage"],
        "instruction":instruction, "inputs":inputs,
        "lookup":"Read only the named input references needed for the task. batch_evidence is a catalog of references by field name. Its members view lists individual member evidence references; programs and program_results give references by member issue. Read the exact receipt or artifact with the existing tools. A paged view gives the format and immutable page references."}), receipt)?;
    let bound = crate::jobs::lookup(snapshot.db, job)?.ok_or("admitted batch context job unavailable")?;
    let worker: String = snapshot.db.query_row("SELECT worker FROM occurrences WHERE id=?", [receipt],
        |row| row.get(0))?;
    let hints = crate::jobs::durable_start_here(snapshot.db,
        &crate::participants::Actor::Participant(worker), &bound)?;
    let start_here = snapshot.retain("start-here", &json!(hints), receipt)?;
    let mut catalog = json!({"task":task, "start_here":start_here, "approved_scope":scope,
        "plan":plan, "decision":decision, "criteria":criteria, "members":membership,
        "batch_evidence":evidence, "manifest":manifest,
        "evidence":{"section":"reviewed/test-evidence","revision":manifest["revision"],"limit":8}});
    if request["role"].as_str().is_some_and(|role| role.contains("mediator")) {
        catalog["owner_test_exceptions"] = json!({"section":crate::owner_test_scope::VIEW, "current":true,
            "purpose":"Check authenticated standing owner exceptions before escalating; Core must validate each application."});
    }
    snapshot.retain("catalog", &catalog, receipt)?;
    Ok(catalog)
}

pub(super) fn materialize(
    db: &Connection, case: &str, occurrence: &str, job: &str,
    request: &Value, context: &Value, manifest: Option<&Value>,
) -> Result<Value> {
    let prefix = prefix(occurrence);
    if let Some(catalog) = read(db, case, &format!("{prefix}catalog"), Some(1))? {
        return Ok(catalog["content"].clone());
    }
    let (intake, definition, pin): (String, String, String) = db.query_row(
        "SELECT l.initial_request,o.definition,
            (SELECT json_group_object(role,commit_id) FROM job_source_commits WHERE job=?3)
         FROM logical_cases l JOIN occurrences o ON o.id=?2 WHERE l.case_id=?1",
        params![case, occurrence, job],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
    )?;
    let intake: Value = serde_json::from_str(&intake)?;
    let snapshot = Snapshot { db, case, occurrence, prefix, pin };
    if let Some(manifest) = manifest.filter(|_| request["role"].as_str()
        .is_some_and(crate::production_batch::is_batch_role)) {
        return batch_snapshot(&snapshot, job, request, context, manifest);
    }
    let (decision, history) = snapshot.decisions()?;
    let applied = &context["applied_scope"];
    let addendum = context["case_addenda"].as_array().and_then(|entries| entries.last());
    let correction = if let Some(item) = addendum {
        let detail: Option<String> = db.query_row(
            "SELECT json_extract(r.result,'$.detail')
             FROM occurrences o JOIN occurrences p ON p.id=?2 AND p.issue=o.issue
                 AND p.definition=o.definition AND p.dispatcher=o.dispatcher AND p.rowid<o.rowid
             JOIN calls r ON r.id=p.report AND r.id=?3 AND r.state='succeeded'
             WHERE o.id=?1 AND json_extract(r.result,'$.outcome')='passed'
                 AND json_extract(p.request,'$.role')='mediator.flow.v1'",
            params![occurrence, item["occurrence"].as_str(), item["receipt"].as_str()],
            |r| r.get(0),
        ).optional()?.flatten();
        Some(json!({
            "occurrence":item["occurrence"], "receipt":item["receipt"],
            "decision":detail.or_else(|| item["decision"].as_str().map(str::to_owned)),
        }))
    } else {
        None
    };
    let scope = snapshot.retain("scope", &json!({
        "intake":{"section":"reviewed/intake", "revision":1},
        "request":intake.get("request").unwrap_or(&intake),
        "applied_scope":applied, "mediator_addendum":correction,
    }), occurrence)?;

    let approval = &request["review_approval"];
    let batch = context.get("batch_acceptance").filter(|value| value.is_object())
        .unwrap_or(&approval["batch_acceptance"]);
    let recipe = context.get("selected_recipe").unwrap_or(&approval["recipe"]);
    let route = context.get("route_work").map(|work| json!({
        "revision":context["routing_contract"]["revision"],
        "selection":context["selected_route"], "work":work,
    }));
    let plan = snapshot.retain("plan", &json!({
        "definition":definition, "stage":context["stage"], "checkpoint":context["continuation_delta"],
        "batch_acceptance":batch, "recipe":recipe,
        "installed_baseline":context["installed_baseline"],
        "review_approval":approval, "mediation_route":context["mediation_route"],
        "route":route,
    }), occurrence)?;

    let initial_criteria = intake.get("criteria").or_else(|| intake.get("acceptance_criteria"));
    let criteria = snapshot.retain("criteria", &json!({
        "criteria":applied.get("revised_criteria").or(initial_criteria),
        "outstanding_checks":applied["outstanding_checks"],
        "batch_acceptance":batch.get("plan").map(|plan| json!({
            "criterion":plan["criterion"], "assertions":plan["assertions"],
            "stage":"batch-test-acceptor", "status":"pending",
        })),
    }), occurrence)?;

    let history = snapshot.retain("decision-history", &history, occurrence)?;
    let decision = snapshot.retain("decision", &json!({
        "decision":decision, "history":history,
    }), occurrence)?;
    let mut catalog = json!({"approved_scope":scope,"plan":plan,"decision":decision,"criteria":criteria});
    if request["role"].as_str().is_some_and(|role|role.contains("mediator")) {
        catalog["owner_test_scope"] = json!({"section":"reviewed/owner-test-scope", "current":true,
            "purpose":"For an unsupported test, offer an exact owner-responsibility proposal rather than repeating a capability blocker."});
        catalog["owner_test_exceptions"] = json!({"section":crate::owner_test_scope::VIEW,
            "current":true,"purpose":"Check authenticated standing owner exceptions before escalating the same unsupported test. Each application still requires Core validation."});
    }
    if let Some(manifest) = manifest {
        // Keep each immediate input separately readable. The task view has pointers,
        // not the old prompt or receipt inventory. Exact grants remain on the occurrence.
        let mut inputs = serde_json::Map::new();
        if let Some(fields) = context.as_object() {
            for (key, value) in fields {
                if matches!(key.as_str(), "instruction" | "stage" | "request" | "history" |
                    "evidence" | "case_owner_decisions" | "assignment" | "issue") {
                    continue;
                }
                let value = if key == "routing_contract" {
                    request["test_evidence"].get("routing_contract").unwrap_or(value)
                } else { value };
                let pointer = snapshot.retain(&format!("task-input/{key}"), value, occurrence)?;
                inputs.insert(key.clone(), pointer);
            }
        }
        let task = snapshot.retain("task", &json!({"stage":context["stage"],
            "instruction":context["instruction"], "inputs":inputs}), occurrence)?;
        let bound = crate::jobs::lookup(db, job)?.ok_or("admitted context job unavailable")?;
        let worker: String = db.query_row("SELECT worker FROM occurrences WHERE id=?", [occurrence],
            |row| row.get(0))?;
        let hints = crate::jobs::durable_start_here(db, &crate::participants::Actor::Participant(worker), &bound)?;
        catalog["task"] = task;
        catalog["start_here"] = snapshot.retain("start-here", &json!(hints), occurrence)?;
        catalog["intake"] = json!({"section":"reviewed/intake","revision":1});
        catalog["manifest"] = manifest.clone();
        catalog["evidence"] = json!({"section":"reviewed/test-evidence","revision":manifest["revision"],"limit":8});
    }
    snapshot.retain("catalog", &catalog, occurrence)?;
    Ok(catalog)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn batch_evidence_is_split_by_field_and_frozen_member() -> Result<()> {
        let db = Connection::open_in_memory()?;
        db.execute_batch("CREATE TABLE calls(id TEXT PRIMARY KEY); CREATE TABLE tools(id TEXT);
            CREATE TABLE job_actions(job TEXT, tool TEXT, role TEXT, operation TEXT);")?;
        db.execute_batch(include_str!("case_records.sql"))?;
        db.execute_batch("INSERT INTO calls VALUES('generation'),('assignment');
            INSERT INTO logical_cases VALUES('generation','{}','{}');")?;
        let snapshot = Snapshot { db: &db, case: "generation", occurrence: "assignment",
            prefix: prefix("assignment"), pin: "{}".into() };
        let frozen = json!({"members":[
            {"issue":"one","batch_acceptance":{"plan":{"assertions":["first"]},"program":{"invocation":"p1"}}},
            {"issue":"two","batch_acceptance":{"plan":{"assertions":["second"]},"program":{"invocation":"p2"}}}
        ], "programs":{"one":{"program":{"invocation":"p1"}},"two":{"program":{"invocation":"p2"}}},
            "program_results":{"one":{"id":"result-one"},"two":{"id":"result-two"}},
            "history":"x".repeat(9000)});
        let lookup = |reference: &Value| -> Result<Value> {
            Ok(read(&db, "generation", reference["section"].as_str().unwrap(), Some(1))?
                .unwrap()["content"].clone())
        };
        let catalog = lookup(&retain_batch_evidence(&snapshot, &frozen)?)?;
        assert!(!catalog.to_string().contains("result-one"));
        assert!(!catalog.to_string().contains("first"));
        let members = lookup(&catalog["members"])?;
        for (index, expected) in frozen["members"].as_array().unwrap().iter().enumerate() {
            assert_eq!(lookup(&members[index]["reference"])?, *expected);
        }
        let programs = lookup(&catalog["programs"])?;
        assert_eq!(lookup(&programs["two"])?, frozen["programs"]["two"]);
        let results = lookup(&catalog["program_results"])?;
        assert_eq!(lookup(&results["one"])?, frozen["program_results"]["one"]);
        // A later attempted re-projection cannot replace the admitted revision.
        let mut changed = frozen.clone();
        changed["members"][0]["batch_acceptance"]["plan"]["assertions"] = json!(["draft"]);
        retain_batch_evidence(&snapshot, &changed)?;
        assert_eq!(lookup(&members[0]["reference"])?, frozen["members"][0]);
        Ok(())
    }
}
