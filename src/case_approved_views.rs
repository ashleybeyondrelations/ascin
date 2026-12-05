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
