"""SQLite backup and historical continuity checks for offline migration rehearsals.

The caller owns staging, migration, artifact/Git verification and rollback. No
helper starts coordination or permits a running invocation to change state.
"""

from contextlib import closing
import hashlib
import json
from pathlib import Path
import sqlite3


# Queries and identities are fixed; none comes from a database or caller.
# The version is when a category first became part of the coordination schema.
_CATEGORIES = (
    ("mediator_log_events", "SELECT * FROM mediator_log_events ORDER BY id", ("id",), 49),
    ("compact_flow_status", "SELECT * FROM compact_flow_status ORDER BY issue", ("issue",), 48),
    ("retired_observations", "SELECT * FROM retired_observations ORDER BY invocation", ("invocation",), 48),
    ("retired_call_identities", "SELECT * FROM retired_call_identities ORDER BY id", ("id",), 48),
    ("retired_job_identities", "SELECT * FROM retired_job_identities ORDER BY id", ("id",), 48),
    ("logical_cases", "SELECT * FROM logical_cases ORDER BY case_id", ("case_id",), 45),
    ("case_record_revisions", "SELECT * FROM case_record_revisions ORDER BY case_id,section,revision", ("case_id", "section", "revision"), 45),
    ("batch_case_occurrences", "SELECT * FROM batch_case_occurrences ORDER BY occurrence", ("occurrence",), 47),
    ("batch_member_manifests", "SELECT * FROM batch_member_manifests ORDER BY job,placement_revision,issue", ("job", "placement_revision", "issue"), 47),
    ("job_start_here", "SELECT * FROM job_start_here ORDER BY job", ("job",), 37),
    ("assignment_usage", "SELECT * FROM assignment_usage ORDER BY assignment", ("assignment",), 30),
    ("office_usage", "SELECT * FROM office_usage ORDER BY day", ("day",), 30),
    ("allowance_extensions", "SELECT * FROM allowance_extensions ORDER BY assignment,request", ("assignment","request"), 30),
    ("allowance_pauses", "SELECT * FROM allowance_pauses ORDER BY id", ("id",), 43),
    ("production_eligibility", "SELECT * FROM production_eligibility ORDER BY issue", ("issue",), 31),
    ("production_batches", "SELECT * FROM production_batches ORDER BY id", ("id",), 31),
    ("dispatch_origins", "SELECT * FROM dispatch_origins ORDER BY dispatcher,receiver,tool", ("dispatcher","receiver","tool"), 29),
    ("dispatch_grants", "SELECT * FROM dispatch_grants ORDER BY dispatcher,worker", ("dispatcher","worker"), 29),
    ("occurrences", "SELECT * FROM occurrences ORDER BY id", ("id",), 29),
    (
        "occurrence_handoffs",
        "SELECT * FROM occurrence_handoffs ORDER BY assignment,invocation",
        ("assignment", "invocation"),
        42,
    ),
    ("continuations", "SELECT * FROM continuations ORDER BY parent", ("parent",), 29),
    ("job_scratch", "SELECT * FROM job_scratch ORDER BY source_set,name", ("source_set","name"), 28),
    ("scoped_roles", "SELECT * FROM scoped_roles ORDER BY role", ("role",), 27),
    ("tools", "SELECT * FROM tools ORDER BY id", ('id',), 0),
    ("job_types", "SELECT * FROM job_types ORDER BY id", ('id',), 1),
    ("source_sets", "SELECT * FROM source_sets ORDER BY id", ('id',), 1),
    ("job_actions", "SELECT * FROM job_actions ORDER BY job_type,tool", ('job_type', 'tool'), 1),
    ("receiver_bindings", "SELECT * FROM receiver_bindings ORDER BY receiver,job_type", ('receiver', 'job_type'), 1),
    ("agent_actions", "SELECT * FROM agent_actions ORDER BY role,tool", ('role', 'tool'), 4),
    ("agent_profiles", "SELECT * FROM agent_profiles ORDER BY id", ('id',), 4),
    ("agent_roles", "SELECT * FROM agent_roles ORDER BY id", ('id',), 4),
    ("rollout_gate", "SELECT * FROM rollout_gate ORDER BY singleton", ('singleton',), 7),
    ("source_members", "SELECT * FROM source_members ORDER BY source_set,role,operation", ("source_set","role","operation"), 1),
    ("git_sources", "SELECT * FROM git_sources ORDER BY source_set,role", ("source_set","role"), 2),
    ("workspace", "SELECT * FROM workspace ORDER BY path", ("path",), 0),
    ("jobs", "SELECT * FROM jobs ORDER BY id", ("id",), 1),
    (
        "job_source_commits",
        "SELECT * FROM job_source_commits ORDER BY job, role",
        ("job", "role"),
        2,
    ),
    ("calls", "SELECT * FROM calls ORDER BY id", ("id",), 0),
    (
        "assignments",
        "SELECT * FROM assignments ORDER BY invocation",
        ("invocation",),
        4,
    ),
    (
        "assignment_calls",
        "SELECT * FROM assignment_calls ORDER BY invocation",
        ("invocation",),
        4,
    ),
    ("tool_revisions", "SELECT * FROM tool_revisions ORDER BY id", ("id",), 8),
    ("tool_revision_validations", "SELECT * FROM tool_revision_validations ORDER BY invocation", ("invocation",), 8),
    ("tool_bindings", "SELECT * FROM tool_bindings ORDER BY receiver,tool", ("receiver", "tool"), 8),
    ("tool_sets", "SELECT * FROM tool_sets ORDER BY id", ("id",), 9),
    ("receiver_credentials", "SELECT * FROM receiver_credentials ORDER BY receiver", ("receiver",), 11),
    ("receiver_attempts", "SELECT * FROM receiver_attempts ORDER BY invocation", ("invocation",), 11),
    ("participants","SELECT * FROM participants ORDER BY id",("id",),12),
    ("handoffs","SELECT * FROM handoffs ORDER BY invocation,recipient",("invocation","recipient"),12),
    ("grant_managers","SELECT * FROM grant_managers ORDER BY id",("id",),14),
    ("grants","SELECT * FROM grants ORDER BY id",("id",),14),
    ("grant_requests","SELECT * FROM grant_requests ORDER BY id",("id",),14),
    ("kinds","SELECT * FROM kinds ORDER BY kind,revision",("kind","revision"),14),
    ("kind_defaults","SELECT * FROM kind_defaults ORDER BY kind",("kind",),14),
    ("instances","SELECT * FROM instances ORDER BY id",("id",),14),
    ("cancelled_jobs","SELECT * FROM cancelled_jobs ORDER BY job",("job",),14),
    ("call_lifetimes","SELECT * FROM call_lifetimes ORDER BY invocation",("invocation",),14),
    ("packets","SELECT * FROM packets ORDER BY position",("position",),15),
    ("subscriptions","SELECT * FROM subscriptions ORDER BY id",("id",),15),
    ("deliveries","SELECT * FROM deliveries ORDER BY subscription,packet",("subscription","packet"),15),
    ("schedules","SELECT * FROM schedules ORDER BY id",("id",),15),
    ("connector_receivers","SELECT * FROM connector_receivers ORDER BY receiver",("receiver",),16),
    ("connector_bindings","SELECT * FROM connector_bindings ORDER BY receiver,revision",("receiver","revision"),16),
    ("assignment_wait_options","SELECT * FROM assignment_wait_options ORDER BY assignment",("assignment",),22),
    ("transfer_blobs", "SELECT * FROM transfer_blobs ORDER BY sha256", ('sha256',), 25),
    ("transfer_pulls", "SELECT * FROM transfer_pulls ORDER BY link,id", ('link', 'id'), 25),
    ("transfer_exports", "SELECT * FROM transfer_exports ORDER BY link,id", ('link', 'id'), 25),
    ("source_queries", "SELECT * FROM source_queries ORDER BY invocation", ('invocation',), 25),
    ("poll_source_pins","SELECT * FROM poll_source_pins ORDER BY invocation",("invocation",),26),
    ("shared_git_pins", "SELECT * FROM shared_git_pins ORDER BY job,source_set,role", ('job', 'source_set', 'role'), 25),
    ("job_shared_sources", "SELECT * FROM job_shared_sources ORDER BY job,source_set", ('job', 'source_set'), 25),
    ("shared_sources", "SELECT * FROM shared_sources ORDER BY receiver,job_type,source_set", ('receiver', 'job_type', 'source_set'), 25),
    ("connector_sources", "SELECT * FROM connector_sources ORDER BY source_set,role", ('source_set', 'role'), 25),
    ("provider_waits","SELECT * FROM provider_waits ORDER BY invocation",("invocation",),25),
    ("queue_defaults", "SELECT * FROM queue_defaults ORDER BY tool", ('tool',), 25),
    ("composition_intents", "SELECT * FROM composition_intents ORDER BY receiver,name", ("receiver","name"), 24),
    ("compositions", "SELECT * FROM compositions ORDER BY id", ('id',), 23),
    ("removed_bindings", "SELECT * FROM removed_bindings ORDER BY receiver,tool", ("receiver","tool"), 23),
    ("composition_members", "SELECT * FROM composition_members ORDER BY composition,tool", ('composition', 'tool'), 23),
    ("composition_validations", "SELECT * FROM composition_validations ORDER BY invocation", ('invocation',), 23),
    ("composition_bindings", "SELECT * FROM composition_bindings ORDER BY receiver,name", ('receiver', 'name'), 23),
    ("invocation_waits","SELECT * FROM invocation_waits ORDER BY id",("id",),22),
    ("receiver_operations","SELECT * FROM receiver_operations ORDER BY receiver,tool",("receiver","tool"),21),
    ("connector_pins","SELECT * FROM connector_pins ORDER BY invocation",("invocation",),16),
    ("worker_pools","SELECT * FROM worker_pools ORDER BY receiver,tool",("receiver","tool"),17),
    ("workers","SELECT * FROM workers ORDER BY id",("id",),17),
    ("worker_ready","SELECT * FROM worker_ready ORDER BY worker,revision",("worker","revision"),17),
    ("pool_calls","SELECT * FROM pool_calls ORDER BY invocation",("invocation",),17),
    ("worker_claims","SELECT * FROM worker_claims ORDER BY worker,request",("worker","request"),17),
    ("hub_identity","SELECT * FROM hub_identity",("id",),18),
    ("bridges","SELECT * FROM bridges ORDER BY id",("id",),18),
    ("bridge_offers","SELECT * FROM bridge_offers ORDER BY id",("id",),18),
    ("imports","SELECT * FROM imports ORDER BY job,packet",("job","packet"),18),
    ("migration_previews","SELECT * FROM migration_previews ORDER BY id",("id",),18),
    ("kind_readiness","SELECT * FROM kind_readiness ORDER BY kind,revision",("kind","revision"),18),
    ("outgoing_transfers","SELECT * FROM outgoing_transfers ORDER BY link,id",("link","id"),18),
    ("incoming_transfers","SELECT * FROM incoming_transfers ORDER BY link,id",("link","id"),18),
    ("chains","SELECT * FROM chains ORDER BY id",("id",),19),
    ("chain_access","SELECT * FROM chain_access ORDER BY chain,participant",("chain","participant"),19),
    ("assignment_context","SELECT * FROM assignment_context ORDER BY assignment",("assignment",),20),
    ("chain_runs","SELECT * FROM chain_runs ORDER BY id",("id",),19),
    ("step_bindings","SELECT * FROM step_bindings ORDER BY invocation",("invocation",),19),
    ("native_pins","SELECT * FROM native_pins ORDER BY invocation",("invocation",),13),
    ("tool_checks","SELECT * FROM tool_checks ORDER BY tool",("tool",),13),
    ("retirement_policy", "SELECT * FROM retirement_policy ORDER BY singleton", ("singleton",), 11),
    ("retirement", "SELECT * FROM retirement ORDER BY publication", ("publication",), 11),
    ("role_completion", "SELECT * FROM role_completion ORDER BY role", ("role",), 11),
    ("tool_set_validations", "SELECT * FROM tool_set_validations ORDER BY invocation", ("invocation",), 9),
    ("tool_set_bindings", "SELECT * FROM tool_set_bindings ORDER BY receiver", ("receiver",), 9),
    ("tool_set_dependencies", "SELECT * FROM tool_set_dependencies ORDER BY parent", ("parent",), 9),
    ("batch_drafts", "SELECT * FROM batch_drafts ORDER BY job", ("job",), 35),
    ("batch_placements", "SELECT * FROM batch_placements ORDER BY job,issue,revision", ("job","issue","revision"), 35),
    ("batch_units", "SELECT * FROM batch_units ORDER BY issue", ("issue",), 35),
    ("batch_deferrals", "SELECT * FROM batch_deferrals ORDER BY job,revision,issue", ("job","revision","issue"), 35),
    ("batch_followup_groups", "SELECT * FROM batch_followup_groups ORDER BY id", ("id",), 40),
    ("batch_followup_children", "SELECT * FROM batch_followup_children ORDER BY child", ("child",), 40),
    ("job_release_manifests", "SELECT * FROM job_release_manifests ORDER BY job,revision", ("job","revision"), 35),
)


def _readonly(database: Path) -> sqlite3.Connection:
    # Do not use immutable=1: committed pages may still be in the live WAL.
    return sqlite3.connect(database.resolve().as_uri() + "?mode=ro", uri=True)


def backup_database(source: Path, destination: Path) -> None:
    """Take a consistent, WAL-aware backup into a new destination file.

    The parent directory must exist. Refuse to overwrite an existing file.
    Connections are closed even if SQLite reports an error.
    """
    with closing(_readonly(source)) as original:
        destination.touch(exist_ok=False)
        try:
            with closing(sqlite3.connect(destination)) as snapshot:
                original.backup(snapshot)
        except BaseException:
            destination.unlink()
            raise


def _git_pins(records, call_paths):
    pins = set()
    roles = {(r["source_set"], r["role"]): r["path"] for r in records["source_members"]}
    for category in ("shared_git_pins", "poll_source_pins"):
        for row in records[category]:
            if row["commit_id"] is not None:
                pins.add((roles[row["source_set"],row["role"]],row["commit_id"]))
    jobs = {j["id"]: j["source_set"] for j in records["jobs"]}
    for row in records["job_source_commits"]:
        pins.add((roles[jobs[row["job"]], row["role"]], row["commit_id"]))
    for row in records["tool_revisions"]:
        pins.add((row["repository"], row["commit_id"]))

    def step(path, commit, sources):
        if commit is not None:
            pins.add((path, commit))
        pins.update((s["repository"], s["commit"]) for s in sources.values())

    for row in records["chain_runs"]:
        for item in json.loads(row["bindings"]):
            step(item["path"], item["commit"], item["sources"])
    for row in records["step_bindings"]:
        step(row["path"], row["commit_id"], json.loads(row["source_refs"]))

    for call in records["calls"]:
        if call["state"] != "succeeded" or not call.get("result"):
            continue
        if call["tool"] in ("source.apply.v1","case.check.v1","case.publish.v1"):
            result = json.loads(call["result"])
            pins.update((call_paths[call["id"]], result[field]) for field in ("base", "commit") if result.get(field))
        elif call["tool"] in ("release.publish.v1","release.publish.v2"):
            source = json.loads(call["result"])["manifest"]["source"]
            pins.add((source["repository"], source["commit"]))
    return sorted(pins)


def verify_git_pins(pins, registered):
    """Check both the retained reference and its commit in the enrolled checkout."""
    import os
    import subprocess
    for repo, oid in pins:
        if repo not in registered:
            raise ValueError(f"unregistered repository for retained Git pin {repo} {oid}")
        if len(oid) not in (40, 64) or not set(oid) <= set("0123456789abcdef"):
            raise ValueError(f"invalid Git pin {repo} {oid}")
        ref = f"refs/ascin/pins/{oid}"
        check = subprocess.run(["git", "-C", repo, "rev-parse", "--verify", f"{ref}^{{commit}}"],
                               capture_output=True, text=True, timeout=5,
                               env=dict(os.environ, GIT_NO_REPLACE_OBJECTS="1"))
        if check.returncode or check.stdout.strip() != oid:
            raise ValueError(f"missing or mismatched retained Git pin {repo} {oid}")


def release_pins(snapshot_pins, releases):
    return sorted(set(snapshot_pins) | {(source["repository"], source["commit"]) for source in releases})


def preflight(request):
    inventory = snapshot_inventory(Path(request["snapshot"]))
    pins = release_pins(inventory["repository_pins"], request["releases"])
    verify_git_pins(pins, set(request["registered"]))
    return pins


def snapshot_inventory(database: Path) -> dict:
    """Return a plain dict of schema version, records and external references.

    Records contain the actual columns present in each schema, including raw
    input/result JSON and assignment settings/session evidence. Missing tables
    are optional only before the migration that introduced them. The read
    transaction keeps all categories at the same SQLite snapshot.

    retained_git_commits and artifact_sha256s are sorted, deduplicated reference
    lists for the caller to verify; this helper does not access those objects.
    """
    with closing(_readonly(database)) as connection:
        connection.row_factory = sqlite3.Row
        connection.execute("BEGIN")
        version = connection.execute("PRAGMA user_version").fetchone()[0]
        tables = {
            row[0]
            for row in connection.execute(
                "SELECT name FROM sqlite_schema WHERE type='table' AND name NOT GLOB 'sqlite_*'"
            )
        }
        unknown = tables - {name for name, *_ in _CATEGORIES}
        if unknown:
            raise ValueError(f"unclassified migration tables: {sorted(unknown)}")
        records = {}
        for category, query, identity, introduced in _CATEGORIES:
            if category not in tables:
                if version >= introduced:
                    raise ValueError(
                        f"schema {version} is missing required table {category}"
                    )
                records[category] = []
            else:
                records[category] = [
                    dict(row) for row in connection.execute(query)
                ]

        imports=[]
        if version>=25:
            imports=[row[0] for row in connection.execute("SELECT sha256 FROM live_transfer_blobs ORDER BY sha256")]
            missing=connection.execute("""SELECT reference FROM incoming_transfers WHERE complete AND cached AND NOT released
                AND (retained OR json_extract(envelope,'$.expires')>unixepoch()) AND NOT EXISTS(
                SELECT 1 FROM transfer_blobs WHERE sha256=json_extract(envelope,'$.sha256')) LIMIT 1""").fetchone()
            if missing:raise ValueError(f"missing transfer content: {missing[0]}")
        call_paths = {}
        if version >= 3:
            paths = ("SELECT c.id,s.path FROM calls c JOIN call_sources s ON s.id=c.id" if version >= 19 else
                     "SELECT c.id,s.path FROM calls c JOIN job_tool_sources s ON s.job=c.job AND s.tool=c.tool")
            call_paths = dict(connection.execute(paths + " WHERE c.tool IN ('source.apply.v1','case.check.v1','case.publish.v1') AND c.state='succeeded'"))
    pins = _git_pins(records, call_paths)
    artifacts = {
        row["artifact_sha256"]
        for row in records["calls"]
        if row["artifact_sha256"] is not None
    }
    artifacts.update(json.loads(row["envelope"])["sha256"] for row in records["incoming_transfers"] if row["complete"] and not row.get("cached"))
    artifacts.update(row["digest"] for row in records["native_pins"])
    for row in records["calls"]:
        if row["state"] != "succeeded" or row.get("result") is None:
            continue
        if row["tool"] in ("release.publish.v1","release.publish.v2"):
            artifacts.add(json.loads(row["result"])["manifest"]["artifact_sha256"])

    return {
        "schema_version": version,
        "records": records,
        "transfer_sha256s":imports,
        "repository_pins": pins,
        "retained_git_commits": sorted({oid for _, oid in pins}),
        "artifact_sha256s": sorted(artifacts),
    }


def _index(rows: list, identity: tuple, category: str) -> dict:
    indexed = {}
    for row in rows:
        key = tuple(row[column] for column in identity)
        if key in indexed:
            raise ValueError(f"duplicate historical identity in {category}: {key!r}")
        indexed[key] = row
    return indexed


# Exact historical seed transitions from git_sources.sql and capabilities.sql.
_SEED_UPDATES = {
    ("receiver_bindings", ("ascin.coordination", "ascin.maintenance.v1")):
        (2, "source_set", "ascin.build-sources.v1", "ascin.build-sources.v2"),
    ("role_completion", ("tester.v1",)):
        (13, "tool", "coordination.check.v1", "tool.check.v1"),
    ("agent_roles", ("tester.v1",)):
        (13, "handoff", "Return a successful check receipt for the pinned candidate.",
         "Return independent evidence from the enrolled check for the candidate revision."),
}
_RETIRED_TESTER_ACTIONS = {("tester.v1", "coordination.check.v1"), ("tester.v1", "tool.validate.v1")}


def _upgrade_flow_start(old: dict) -> dict:
    definition = json.loads(old["definition"])
    prior = {
        "additionalProperties":False, "properties":{"request":{"type":"string"}},
        "required":["request"], "type":"object",
    }
    if definition.get("protocol") != "receiver-json.v1" or definition.get("input_schema") != prior:
        return old
    fields = ("app_user", "host", "issue", "job", "owner", "signature", "thread")
    prior["properties"] = {
        "originating_thread":{
            "additionalProperties":False, "properties":{field:{"type":"string"} for field in fields},
            "required":list(fields), "type":"object",
        },
        **prior["properties"],
    }
    definition["input_schema"] = prior
    return {**old, "definition":json.dumps(definition, ensure_ascii=False, separators=(",", ":"))}


_OWNER_SCOPE_RECEIVERS = {
    "flow.owner-scope-inbox.v1": "flow-callback-inbox",
    "flow.owner-scope-notice.v1": "flow-thread-relay",
}


def _upgrade_owner_scope_notice(old: dict) -> dict:
    def object_schema(properties, required):
        return {"additionalProperties":False, "properties":dict(sorted(properties.items())),
                "required":required, "type":"object"}

    string = {"type":"string"}
    required = ["issue", "gate", "notice", "question", "role", "enrollment", "decisions"]
    fields = dict.fromkeys(required[:5], string)
    binding = ["app_user", "host", "issue", "job", "owner", "signature", "thread"]
    fields["enrollment"] = object_schema(dict.fromkeys(binding, string), binding)
    decision = {"type":string, "non_blank":{"type":"boolean"}, "max_bytes":{"type":"integer"}}
    fields["decisions"] = {"items":object_schema(decision, list(decision)), "type":"array"}
    definition = json.loads(old["definition"])
    if (definition.get("protocol") != "receiver-json.v1"
            or definition.get("input_schema") != object_schema(fields, required)):
        return old
    fields["evidence"] = {"items":object_schema({"id":string, "tool":string}, ["id", "tool"]), "type":"array"}
    if old["id"] == "flow.owner-scope-notice.v1":
        fields.update(dict.fromkeys(("artifact", "next_action", "outcome", "report", "target"), string))
        required = ["issue", "notice", "enrollment"]
    definition["input_schema"] = object_schema(fields, required)
    return {**old, "definition":json.dumps(definition, ensure_ascii=False, separators=(",", ":"))}


def _upgrade_allowance_notice(old: dict) -> dict:
    definition = json.loads(old["definition"])
    schema = definition.get("input_schema", {})
    properties = schema.get("properties", {})
    base = ["issue", "notice", "enrollment"]
    desktop = old["id"] == "flow.owner-scope-notice.v1"
    required = base if desktop else ["issue", "gate", "notice", "question", "role", "enrollment", "decisions"]
    if (definition.get("protocol") != "receiver-json.v1" or schema.get("required") != required
            or schema.get("additionalProperties") is not False or len(properties) != (13 if desktop else 8)
            or not isinstance(properties.get("evidence"), dict) or "allowance" in properties):
        return old
    schema["properties"] = dict(sorted({**properties, "allowance":{"type":"object"}}.items()))
    schema["required"] = base
    return {**old, "definition":json.dumps(definition, ensure_ascii=False, separators=(",", ":"))}


def _upgrade_regression_replacement(old: dict) -> dict:
    definition = json.loads(old["definition"])
    prior = {'type': 'object',
     'properties': {'revision': {'type': 'integer', 'minimum': 0},
                    'steps': {'type': 'array',
                              'minItems': 1,
                              'maxItems': 8,
                              'items': {'type': 'object',
                                        'properties': {'stage': {'type': 'string'},
                                                       'work': {'type': 'string',
                                                                'maxLength': 1024},
                                                       'reason': {'type': 'string',
                                                                  'maxLength': 512},
                                                       'evidence': {'type': 'array',
                                                                    'minItems': 1,
                                                                    'maxItems': 16,
                                                                    'items': {'type': 'string'}}},
                                        'required': ['stage', 'work', 'reason', 'evidence'],
                                        'additionalProperties': False}},
                    'resume_stage': {'type': ['string', 'null']},
                    'revised_criteria': {'type': 'array',
                                         'minItems': 1,
                                         'maxItems': 4,
                                         'items': {'type': 'string', 'maxLength': 256}},
                    'outstanding_checks': {'type': 'array',
                                           'minItems': 1,
                                           'maxItems': 4,
                                           'items': {'type': 'string', 'maxLength': 256}}},
     'required': ['revision', 'steps', 'resume_stage'],
     'additionalProperties': False}
    if definition.get("protocol") != "tool-revision.v1" or definition.get("input_schema") != prior:
        return old
    definition["input_schema"] = {'type': 'object',
     'properties': {'revision': {'type': 'integer', 'minimum': 0},
                    'steps': {'type': 'array',
                              'minItems': 1,
                              'maxItems': 8,
                              'items': {'type': 'object',
                                        'properties': {'stage': {'type': 'string'},
                                                       'work': {'type': 'string',
                                                                'maxLength': 1024},
                                                       'reason': {'type': 'string',
                                                                  'maxLength': 512},
                                                       'evidence': {'type': 'array',
                                                                    'minItems': 1,
                                                                    'maxItems': 16,
                                                                    'items': {'type': 'string'}}},
                                        'required': ['stage', 'work', 'reason', 'evidence'],
                                        'additionalProperties': False}},
                    'resume_stage': {'type': ['string', 'null']},
                    'revised_criteria': {'type': 'array',
                                         'minItems': 1,
                                         'maxItems': 4,
                                         'items': {'type': 'string', 'maxLength': 256}},
                    'outstanding_checks': {'type': 'array',
                                           'minItems': 1,
                                           'maxItems': 4,
                                           'items': {'type': 'string', 'maxLength': 256}},
                    'regression_replacement': {'type': 'object',
                                               'properties': {'previous': {'type': 'object'},
                                                              'regression': {'type': 'object'},
                                                              'baseline': {'type': 'string'},
                                                              'reason': {'type': 'string',
                                                                         'maxLength': 768}},
                                               'required': ['previous',
                                                            'regression',
                                                            'baseline',
                                                            'reason'],
                                               'additionalProperties': False}},
     'required': ['revision', 'steps', 'resume_stage'],
     'additionalProperties': False}
    definition["input_schema"] = json.loads(json.dumps(definition["input_schema"], sort_keys=True))
    return {**old, "definition":json.dumps(definition, ensure_ascii=False, separators=(",", ":"))}


def _upgrade_source_sections(old: dict) -> dict:
    """Mirror source_sections.sql's exact input-only seed transition at schema46."""
    definition = json.loads(old["definition"])
    prior = {"additionalProperties": False, "properties": {"path": {"type": "string"}},
             "required": [], "type": "object"}
    # SQL migration46 deliberately guards the exact stored JSON representation.
    # Reordered/custom schemas that migration46 leaves intact must stay historical.
    with closing(sqlite3.connect(":memory:")) as guard:
        stored_schema = guard.execute("SELECT json_extract(?,'$.input_schema')",
                                      (old["definition"],)).fetchone()[0]
    if (definition.get("protocol") != "json-stdio.v1"
            or stored_schema != json.dumps(prior, separators=(",", ":"))):
        return old
    definition["input_schema"] = {
        **prior, "properties": {name: {"type": kind} for name, kind in (
            ("blob", "string"), ("length", "integer"), ("offset", "integer"),
            ("path", "string"), ("side", "string"))},
    }
    return {**old, "definition": json.dumps(definition, ensure_ascii=False, separators=(",", ":"))}


def _upgrade_callback_queue_ack(old: dict) -> dict:
    definition = json.loads(old["definition"])
    if definition.get("protocol") != "receiver-json.v1" or definition.get("output_schema") != {'type': 'object', 'properties': {'follow_up': {'type': 'string'}, 'notice': {'type': 'string'}, 'thread': {'type': 'string'}}, 'required': ['thread', 'notice', 'follow_up'], 'additionalProperties': False}:
        return old
    definition["output_schema"] = {'type': 'object', 'properties': {'delivery': {'type': 'string'}, 'diagnostic': {'type': 'string'}, 'follow_up': {'type': 'string'}, 'notice': {'type': 'string'}, 'processing': {'type': 'string'}, 'queue_id': {'type': 'string'}, 'thread': {'type': 'string'}}, 'required': ['thread', 'notice'], 'additionalProperties': False}
    return {**old, "definition":json.dumps(definition, ensure_ascii=False, separators=(",", ":"))}


def _upgrade_managed_job_open(old: dict) -> dict:
    definition = json.loads(old["definition"])
    prior = {
        "additionalProperties": False,
        "properties": {"candidate": {"type": "string"}, "job": {"type": "string"}},
        "required": ["job"], "type": "object",
    }
    if definition.get("protocol") != "tool-revision.v1" or definition.get("input_schema") != prior:
        return old
    fields = {name: {"type": "string"} for name in ("source_set", "role", "commit", "path", "reason")}
    fields.update((name, {"type": "integer"}) for name in ("start_line", "end_line"))
    prior["properties"]["start_here"] = {
        "items": {
            "additionalProperties": False, "properties": dict(sorted(fields.items())),
            "required": ["source_set", "role", "commit", "path", "start_line", "end_line"],
            "type": "object",
        },
        "type": "array",
    }
    definition["input_schema"] = prior
    return {**old, "definition": json.dumps(definition, ensure_ascii=False, separators=(",", ":"))}


def verification_patch(manifest: dict, previous: dict, generation: int):
    """Bind a version-1 verification patch to a serving generation and exact build."""
    patch = manifest.get("migration_patch")
    if patch is None:
        return None
    if (not isinstance(patch, dict) or set(patch) != {"version", "base", "target", "tool_inputs"}
            or type(patch["version"]) is not int or patch["version"] != 1):
        raise ValueError("invalid migration verification patch")
    base = {key: previous[key] for key in ("release_id", "manifest_sha256", "schema_version")}
    base["generation"] = generation
    target = {key: manifest[key] for key in ("artifact_sha256", "schema_version")}
    if (type(generation) is not int or not isinstance(patch["base"], dict)
            or type(patch["base"].get("generation")) is not int
            or patch["base"] != base or patch["target"] != target):
        raise ValueError("migration patch does not match the serving generation or target artifact")
    inputs = patch["tool_inputs"]
    if not isinstance(inputs, dict) or not 1 <= len(inputs) <= 32:
        raise ValueError("migration patch requires one to 32 tool input additions")
    return patch


def verification_patch_digest(patch: dict) -> str:
    data = json.dumps(patch, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode()
    return hashlib.sha256(data).hexdigest()


def _add_optional_input(old: dict, change: dict) -> dict:
    if not isinstance(change, dict) or set(change) != {"before", "add_optional"}:
        raise ValueError("invalid migration patch tool input rule")
    definition = json.loads(old["definition"])
    schema = definition.get("input_schema")
    additions = change["add_optional"]
    if (not isinstance(schema, dict) or schema.get("type") != "object"
            or schema != change["before"] or not isinstance(schema.get("properties"), dict)
            or not isinstance(additions, dict) or not additions or schema["properties"].keys() & additions.keys()
            or not all(isinstance(value, dict) for value in additions.values())):
        raise ValueError("migration patch requires the exact prior schema and new optional properties")
    schema["properties"].update(additions)
    return {**old, "definition":json.dumps(definition, sort_keys=True, ensure_ascii=False, separators=(",", ":"))}


def verify_continuity(before: dict, after: dict, patch: dict | None = None) -> None:
    """Raise ValueError if any historical record or reference was lost/changed.

    Schema versions may differ and new rows/columns are allowed. Every column
    recorded before migration must survive the declared seed transitions, including
    NULLs, queued inputs, result text and running invocation state. Columns
    introduced by an additive migration have no historical value to compare.
    """
    start, end = before["schema_version"], after["schema_version"]
    changes = dict(patch["tool_inputs"]) if patch else {}
    if patch and (patch["base"]["schema_version"], patch["target"]["schema_version"]) != (start, end):
        raise ValueError("migration patch schema pair differs from the observed migration")
    for category, query, identity, introduced in _CATEGORIES:
        old_rows = _index(before["records"][category], identity, category)
        new_rows = _index(after["records"][category], identity, category)
        for key, old in old_rows.items():
            if category == "agent_actions" and start < 13 <= end and key in _RETIRED_TESTER_ACTIONS:
                if key in new_rows:
                    raise ValueError(f"retired tester action still present: {key!r}")
                continue
            update = _SEED_UPDATES.get((category, key))
            if update:
                version, column, previous, replacement = update
                if start < version <= end and old.get(column) == previous:
                    old = {**old, column: replacement}
            patched_tool = category == "tools" and key[0] in changes
            if patched_tool:
                old = _add_optional_input(old, changes.pop(key[0]))
            elif (patch is None and category == "tools" and key == ("flow.start.v1",) and start < 34 <= end
                    and any(row["receiver"] == "flow" and row["tool"] == key[0]
                            for row in before["records"]["receiver_operations"])):
                old = _upgrade_flow_start(old)
            elif category == "tools" and key == ("job.open.v1",) and start < 38 <= end:
                old = _upgrade_managed_job_open(old)
            elif (category == "tools" and start < 41 <= end and key[0] in _OWNER_SCOPE_RECEIVERS
                    and any(row["receiver"] == _OWNER_SCOPE_RECEIVERS[key[0]] and row["tool"] == key[0]
                            for row in before["records"]["receiver_operations"])):
                old = _upgrade_owner_scope_notice(old)
            if (not patched_tool and category == "tools" and start < 43 <= end
                    and key[0] in _OWNER_SCOPE_RECEIVERS
                    and any(row["receiver"] == _OWNER_SCOPE_RECEIVERS[key[0]] and row["tool"] == key[0]
                            for row in before["records"]["receiver_operations"])):
                old = _upgrade_allowance_notice(old)
            if not patched_tool and category == "tools" and start < 44 <= end:
                if key == ("case.route.v1",):
                    old = _upgrade_regression_replacement(old)
                elif key == ("flow.owner-scope-notice.v1",) and any(
                        row["receiver"] == "flow-thread-relay" and row["tool"] == key[0]
                        for row in before["records"]["receiver_operations"]):
                    old = _upgrade_callback_queue_ack(old)
            if (not patched_tool and category == "tools" and start < 46 <= end
                    and key == ("source.read.v1",)):
                old = _upgrade_source_sections(old)
            if key not in new_rows:
                raise ValueError(f"missing historical record in {category}: {key!r}")
            new = new_rows[key]
            missing_columns = old.keys() - new.keys()
            if missing_columns:
                raise ValueError(
                    f"missing historical columns in {category}: "
                    f"{sorted(missing_columns)!r}"
                )
            # Explicitly project the shared columns, rather than comparing whole
            # rows: an additive migration can give the new row extra fields.
            shared_columns = old.keys() & new.keys()
            for column in sorted(shared_columns):
                if patched_tool and column == "definition":
                    if json.loads(old[column]) == json.loads(new[column]):
                        continue
                if old[column] != new[column]:
                    raise ValueError(
                        f"changed historical record in {category}: "
                        f"{key!r}, column {column}"
                    )

    if changes:
        raise ValueError("migration patch names a missing historical tool")
    for field in ("repository_pins", "retained_git_commits", "artifact_sha256s"):
        missing = set(before[field]) - set(after[field])
        if missing:
            raise ValueError(f"lost {field}: {sorted(missing)!r}")
