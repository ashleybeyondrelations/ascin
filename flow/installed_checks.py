"""Declarative disposable checks and the evidence binding shared by Flow and its receiver."""
import hashlib
import json
import re


SCHEMA = "ascin.installed-check-recipe.v1"
MAX_BYTES = 8192
HUB_FIELDS = ("draining", "generation", "release", "schema_version")
FIXTURE_FIELDS = ("receiver", "job_type", "commit")
MANIFEST_HISTORY = "fixture.manifest-history.v1"
MANIFEST_HISTORY_FIELDS = ("history_matches_publications", "empty_history")
MANAGED_HINTS = "fixture.managed-hints.v1"
MANAGED_HINTS_FIELDS = ("ordered_readback", "identical_retry", "unhinted_open")
BOUND_FIELDS = ("generation", "release", "artifact_sha256", "commit")
STEP_ID = r"[a-z][a-z0-9-]{0,39}"
_UNENROLLED_OPERATION = "requests an unenrolled operation."
_UNENROLLED_FIELD = "requests a field outside receiver policy."


class HandoffError(ValueError):
    def __init__(self, role, reason):
        self.role = role
        super().__init__(f"{role} must resolve installed checks. {reason}")


def unavailable_capability(detail):
    # Receiver failures cross the connector as receipt detail strings.
    return detail.startswith("Tester must resolve installed checks. Step ") and detail.endswith(
        (" " + _UNENROLLED_OPERATION, " " + _UNENROLLED_FIELD))


def exported(occurrence, tool, predicate):
    return [entry for entry in occurrence.get("exports", [])
            if entry["tool"] == tool and predicate(entry)]


def reference(value, limit=512 * 1024):
    return (isinstance(value, dict) and set(value) == {"invocation", "sha256", "size"}
            and isinstance(value["invocation"], str)
            and re.fullmatch(r"[A-Za-z0-9-]{1,64}", value["invocation"])
            and isinstance(value["sha256"], str) and re.fullmatch(r"[a-f0-9]{64}", value["sha256"])
            and type(value["size"]) is int and 0 < value["size"] <= limit)


def receipt(entry):
    return {"occurrence": entry["id"], "report": entry["report_id"]}


def batch_plan_author(batch):
    return batch["tester"] if "tester" in batch else batch["mediator"]


def batch_plan(detail, *, role="Mediator"):
    """An installed test obligation, independent of provisioning its runner."""
    try:
        outer = json.loads(detail)
    except (TypeError, ValueError):
        return None
    if not isinstance(outer, dict) or "batch_acceptance" not in outer:
        return None
    plan = outer["batch_acceptance"]
    if (set(outer) != {"batch_acceptance"} or not isinstance(plan, dict)
            or set(plan) != {"criterion", "assertions", "reason"}
            or any(not isinstance(plan[k], str) or not plan[k].strip() or len(plan[k].encode()) > 768
                   for k in ("criterion", "reason"))
            or not isinstance(plan["assertions"], list) or not 1 <= len(plan["assertions"]) <= 8
            or not all(isinstance(name, str) and re.fullmatch(STEP_ID, name) for name in plan["assertions"])
            or len(set(plan["assertions"])) != len(plan["assertions"])):
        raise HandoffError(role, "Record a criterion, reason and distinct batch assertion IDs.")
    return plan


def individual_recipe(checks, raw, reads):
    if checks.get("batch_acceptance"):
        if raw is not None or checks.get("recipe") is not None:
            raise HandoffError("Reviewer", "A batch-only scenario cannot be executed at individual verification.")
        recipe = {"schema": SCHEMA, "steps": [
            {"id": "serving-generation", "operation": "hub.field.v1", "field": "generation",
             "equals": {"bound": "generation"}}]}
        if "disposable_registry" in checks["batch_acceptance"]:
            recipe["disposable_registry"] = registry_checks(checks["batch_acceptance"]["disposable_registry"])
        return recipe
    return decode_checked_recipe(raw, checks["recipe"], reads)


def registry_checks(value, role="Tester"):
    """Allow only exact utility tool-check registrations by the disposable validator."""
    if not isinstance(value, list) or not 1 <= len(value) <= 8:
        raise HandoffError(role, "Declare one to eight exact disposable utility checks.")
    tools = set()
    for check in value:
        if (not isinstance(check, dict) or set(check) != {"id", "definition"}
                or not isinstance(check["id"], str) or len(check["id"]) > 80
                or not re.fullmatch(r"utility\.[a-z][a-z0-9-]*(?:\.[a-z0-9-]+)*\.v[0-9]+", check["id"])
                or not isinstance(check["definition"], dict)
                or set(check["definition"]) != {"input", "expected"}
                or len(json.dumps(check, ensure_ascii=False).encode()) > 4096
                or check["id"] in tools):
            raise HandoffError(role, "Disposable utility checks need distinct versioned IDs and exact input and expected values.")
        tools.add(check["id"])
    return value


def late_registry_checks(detail):
    try:
        report = json.loads(detail)
    except (TypeError, ValueError):
        return None
    if isinstance(report, dict) and "disposable_registry" in report:
        return registry_checks(report["disposable_registry"], "Acceptor")
    return None


def baseline(tester, *, required=True):
    for check in tester.get("exports", []):
        result = check.get("result") or {}
        if (check["tool"] == "case.check.v1" and result.get("passed") is False
                and result.get("patch") is None and result.get("base")):
            regression = result.get("regression")
            if reference(regression) and exported(tester, "artifact.put.v1", lambda e:
                    e["id"] == regression["invocation"] and e["result"] == regression):
                return {"tester": receipt(tester), "baseline": check["id"],
                        "base": result["base"], "regression": regression}
    if required:
        raise HandoffError("Tester", "Export the original regression and its failing baseline receipt.")
    return None


def regression_digests(original, history):
    digests = {original["regression"]["sha256"]}
    for step in history:
        for check in exported(step, "case.check.v1", lambda e: e.get("result")):
            regression = check["result"].get("regression")
            if reference(regression):
                digests.add(regression["sha256"])
    return digests


def recipe_reference(tester, original, *, saved=None):
    regressions = regression_digests(original, [tester])
    recipes = exported(tester, "artifact.put.v1", lambda e:
        reference(e["result"], MAX_BYTES) and e["result"]["sha256"] not in regressions
        and e["id"] == e["result"]["invocation"])
    if not recipes and saved:
        return saved
    if len(recipes) != 1:
        raise HandoffError("Tester", f"Export exactly one recipe artifact within {MAX_BYTES} bytes beside the regression.")
    return recipes[0]["result"]


def program_reference(tester, regressions, saved):
    try:
        detail = json.loads(tester["report"]["detail"])
    except (TypeError, ValueError):
        detail = None
    if not isinstance(detail, dict) or "program" not in detail:
        return saved
    programs = exported(tester, "artifact.put.v1", lambda e:
        e["id"] == detail["program"] and reference(e["result"], 64 * 1024)
        and e["id"] == e["result"]["invocation"] and e["result"]["sha256"] not in regressions)
    if len(programs) != 1:
        raise HandoffError("Tester", "Name the exported installed program receipt separately from source regressions.")
    return programs[0]["result"]


def program_requirements(value):
    """Bounded operation declarations, independent of future execution evidence."""
    if not isinstance(value, list) or len(value) > 96:
        raise HandoffError("Tester", "Declare a bounded list of program_requirements.")
    seen = set()
    for item in value:
        if not isinstance(item, dict):
            raise HandoffError("Tester", "Each program requirement must name an operation.")
        operation = item.get("operation")
        fields = ({"operation", "identity", "method", "route" if "route" in item else "path"} if operation == "request" else
                  {"operation", "name", "receiver", "role"} if operation == "identity" else
                  {"operation"} if operation in ("restart", "rehearsal") else
                  {"operation", "tool"} if operation == "utility" else
                  {"operation", "name"} if operation in ("log", "diagnostics") else {"operation", "action"})
        if operation == "log" and "root" in item:
            fields.add("root")
        if operation == "fixture" and item.get("action") == "flow-stage" and "stage" in item:
            fields.add("stage")
        if operation == "fixture" and item.get("action") == "owner-notice" and "kind" in item:
            fields.add("kind")
        if set(item) != fields or operation not in ("request", "restart", "utility", "action", "fixture", "identity", "log", "diagnostics", "rehearsal"):
            raise HandoffError("Tester", "Invalid program operation declaration.")
        if any(not isinstance(v, str) or not v or len(v) > 256 for v in item.values()):
            raise HandoffError("Tester", "Program declarations need bounded string values.")
        if "kind" in item and item["kind"] not in ("scope", "acceptance"):
            raise HandoffError("Tester", "Declare the owner notice kind as scope or acceptance.")
        if operation == "request" and (item["method"] not in ("GET", "PUT", "DELETE") or
                ("path" in item and not re.fullmatch(r"/[A-Za-z0-9_-]+(?:/[A-Za-z0-9_-]+)*", item["path"]))):
            raise HandoffError("Tester", "Declare a disposable API method and an exact path or enrolled route.")
        key = json.dumps(item, sort_keys=True)
        if key in seen:
            raise HandoffError("Tester", "Program requirements must be distinct.")
        seen.add(key)
    return value


def tester_program_requirements(tester, saved=None):
    try:
        detail = json.loads(tester["report"]["detail"])
    except (TypeError, ValueError):
        return saved
    if isinstance(detail, dict) and "program_requirements" in detail:
        return program_requirements(detail["program_requirements"])
    return saved


def utility_requests(value, issue, assertions):
    if not isinstance(value, list) or not 1 <= len(value) <= 16:
        raise HandoffError("Tester", "List one request per missing utility, up to 16 per case.")
    tools = set()
    for request in value:
        if (not isinstance(request, dict) or not {"utility", "issue", "assertion", "purpose"} <= set(request)
                or set(request) - {"utility", "issue", "assertion", "purpose", "repairs", "dependencies"}
                or not issue or request["issue"] != issue or request["assertion"] not in assertions):
            raise HandoffError("Tester", "Tie each utility request to this case's approved assertion.")
        if "dependencies" in request:
            selected = request["dependencies"]
            # Individual Tester knows only its own approved plan. Cross-member
            # selections are validated later by Core against a frozen batch.
            if (not isinstance(selected, list) or len(selected) != 1
                    or not isinstance(selected[0], dict) or set(selected[0]) != {"issue", "assertions"}
                    or selected[0]["issue"] != issue or not isinstance(selected[0]["assertions"], list)
                    or not 1 <= len(selected[0]["assertions"]) <= 256
                    or any(not isinstance(a, str) or a not in assertions for a in selected[0]["assertions"])
                    or len(set(selected[0]["assertions"])) != len(selected[0]["assertions"])
                    or request["assertion"] not in selected[0]["assertions"]):
                raise HandoffError("Tester", "Select distinct approved assertions of this individual case; shared selections require the frozen batch.")
        tool, purpose = request["utility"], request["purpose"]
        if (not isinstance(tool, str) or len(tool) > 80 or
                not re.fullmatch(r"utility\.[a-z][a-z0-9-]*(?:\.[a-z0-9-]+)*\.v[0-9]+", tool)):
            raise HandoffError("Tester", "Use a versioned utility ID for each requested tool.")
        if "repairs" in request:
            original = request["repairs"]
            if (not isinstance(original, str) or len(original) > 80 or original == tool or
                    not re.fullmatch(r"utility\.[a-z][a-z0-9-]*(?:\.[a-z0-9-]+)*\.v[0-9]+", original)):
                raise HandoffError("Tester", "Repair an enrolled utility using a distinct versioned ID.")
        if tool in tools or not isinstance(purpose, str) or not purpose.strip() or len(purpose.encode()) > 1024:
            raise HandoffError("Tester", "Give each distinct utility one purpose of 1 to 1024 UTF-8 bytes. Keep longer design details in the case record.")
        tools.add(tool)
    return value


REVIEW_APPROVAL = "ascin.reviewer-approval.v1"


def approval_fields(original, recipe, patch, batch):
    """Describe the exact report detail accepted for the validated review inputs."""
    if bool(recipe) == bool(batch):
        raise HandoffError("Reviewer", "Resolve the missing or conflicting installed acceptance plan.")
    plan_field, binding = (("batch_plan", batch_plan_author(batch)["report"]) if batch
                           else ("recipe_sha256", recipe["sha256"]))
    fields = {
        plan_field: {"equals": binding},
        "patch": {"equals": patch},
        "check": {"passing_check": {"passed": True, "base": original["base"],
                                    "patch": patch, "regression": original["regression"]}},
        "reason": "non_blank",
    }
    if batch and (program := batch.get("program")):
        fields["program_sha256"] = {"equals": program["sha256"]}
    if batch:
        for name, value in (("program_requirements", batch.get("program_requirements")),
                            ("disposable_registry", batch.get("disposable_registry"))):
            if value is not None:
                if name == "disposable_registry":
                    value = registry_checks(value)
                data = json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
                fields[f"{name}_sha256"] = {"equals": hashlib.sha256(data.encode()).hexdigest()}
    return fields


def reviewed(reviewer, original, tester, recipe, patch, batch=None, *, assigned_fields=None):
    fields = approval_fields(original, recipe, patch, batch)
    if assigned_fields is not None and assigned_fields != fields:
        raise HandoffError("Reviewer", "The assignment approval contract differs from the current validated inputs.")
    duplicates = set()

    def collect(pairs):
        nonlocal duplicates
        duplicates = set()
        obj = {}
        for key, value in pairs:
            if key in obj:
                duplicates.add(key)
            obj[key] = value
        return obj

    try:
        approval = json.loads(reviewer["report"]["detail"], object_pairs_hook=collect)
    except (TypeError, ValueError, RecursionError):
        approval = None
    keys = set(approval) if isinstance(approval, dict) else set()
    allowed = ", ".join(sorted(fields))
    if keys != fields.keys() or duplicates:
        missing = ", ".join(sorted(fields.keys() - keys)) or "none"
        unexpected = ", ".join(sorted(keys - fields.keys())) or "none"
        repeated = ", ".join(sorted(duplicates)) or "none"
        raise HandoffError("Reviewer", f"Approval detail must be a JSON object. Missing keys: {missing}. "
                           f"Unexpected keys: {unexpected}. Duplicate keys: {repeated}. Allowed keys: {allowed}.")
    wrong = [key for key, rule in fields.items()
             if isinstance(rule, dict) and "equals" in rule and approval[key] != rule["equals"]]
    if not isinstance(approval["reason"], str) or not approval["reason"].strip():
        wrong.append("reason")
    if wrong:
        raise HandoffError("Reviewer", f"Incorrect values for {', '.join(sorted(wrong))}. "
                           f"Use the assignment bindings and a non-blank scope rationale. Allowed keys: {allowed}.")
    checks = exported(reviewer, "case.check.v1", lambda e: e["id"] == approval["check"])
    checked = checks[0]["result"] if len(checks) == 1 else {}
    expected = fields["check"]["passing_check"]
    if (not checked or checked.get("passed") is not True
            or not isinstance(checked.get("commit"), str) or not checked["commit"]
            or any(checked.get(key) != value for key, value in expected.items())):
        raise HandoffError("Reviewer", "Incorrect check. Export the current independent passing check for "
                           f"the exact patch on the active approved regression. Allowed keys: {allowed}.")
    ledger = []
    for entry in exported(reviewer, "case.check.v1", lambda e: e.get("result")):
        result = entry["result"]
        if (result.get("passed") is True and reference(result.get("regression"))
                and result.get("tree") == checked.get("tree")
                and ((result.get("patch") == patch and result.get("base") == checked.get("base"))
                     or (result.get("patch") is None and result.get("base") == checked.get("commit")))):
            ledger.append({"check": entry["id"], "regression": result["regression"]})
    ledger.sort(key=lambda item: item["check"])
    bindings = {"original": original, "tester": receipt(tester), "recipe": recipe,
                "reviewer": receipt(reviewer), "check": approval["check"], "patch": patch,
                "source_regressions": ledger}
    if batch:
        bindings["batch_acceptance"] = batch
    return bindings, {key: checked[key] for key in ("base", "commit", "tree", "patch", "regression")}


def artifact_bytes(ref, content, role):
    if not isinstance(content, str) or not reference(ref):
        raise HandoffError(role, "The artifact reference or content is malformed.")
    raw = content.encode("utf-8")
    if len(raw) != ref["size"] or hashlib.sha256(raw).hexdigest() != ref["sha256"]:
        raise HandoffError(role, "The artifact bytes differ from the approved reference.")
    return raw


def scalar(value):
    return type(value) in (bool, int, str, type(None)) and (not isinstance(value, str) or len(value) <= 256)


def enrolled_fields(reads, operation):
    if operation == "hub.field.v1":
        return HUB_FIELDS
    if operation == "fixture.job-open.v1":
        return FIXTURE_FIELDS
    if operation == "fixture.handoff-marker.v1":
        return ("fixture_marker",)
    enrollment = reads.get(operation)
    if operation == MANIFEST_HISTORY:
        return MANIFEST_HISTORY_FIELDS if enrollment else ()
    if operation == MANAGED_HINTS:
        return MANAGED_HINTS_FIELDS if enrollment else ()
    if enrollment:
        return tuple(enrollment["fields"])
    return ()


def decode_recipe(raw, ref, reads):
    return decode_checked_recipe(raw, ref, reads)["steps"]


def decode_checked_recipe(raw, ref, reads, *, combined=False):
    if (not reference(ref, MAX_BYTES) or len(raw) != ref["size"]
            or hashlib.sha256(raw).hexdigest() != ref["sha256"]):
        raise HandoffError("Reviewer", "Recipe bytes differ from the reviewed digest.")
    try:
        def unique(pairs):
            result = dict(pairs)
            if len(result) != len(pairs):
                raise ValueError("duplicate JSON field")
            return result

        recipe = json.loads(raw.decode("utf-8"), object_pairs_hook=unique)
    except (ValueError, RecursionError) as error:
        raise HandoffError("Tester", "Recipe must contain valid UTF-8 JSON with unique fields.") from error
    optional = {"scenarios", "programs", "program_utilities", "program_actions", "program_requirements", "production_observations"} if combined else {"disposable_registry"}
    if (not isinstance(recipe, dict) or not {"schema", "steps"} <= set(recipe)
            or set(recipe)-{"schema", "steps"}-optional or recipe["schema"] != SCHEMA
            or ("scenarios" in recipe and not isinstance(recipe["scenarios"], dict))
            or ("programs" in recipe and (not isinstance(recipe["programs"], list)
                or not all(isinstance(issue,str) for issue in recipe["programs"])
                or len(set(recipe["programs"])) != len(recipe["programs"])))
            or not isinstance(recipe["steps"], list) or not 1 <= len(recipe["steps"]) <= 7):
        raise HandoffError("Tester", "Recipe needs the installed-check schema and one to seven steps.")
    if "disposable_registry" in recipe:
        registry_checks(recipe["disposable_registry"])
    for field, pattern in (("program_actions", STEP_ID), ("program_utilities", r"utility\.[a-z0-9.-]+")):
        if field not in recipe:
            continue
        names = recipe[field]
        if (not recipe.get("programs") or not isinstance(names, list) or not 1 <= len(names) <= 16
                or not all(isinstance(name, str) and len(name) <= 80 and re.fullmatch(pattern, name)
                           for name in names) or len(set(names)) != len(names)):
            raise HandoffError("Tester", f"{field} must list distinct reviewed program capabilities.")
    if "program_requirements" in recipe:
        requirements = recipe["program_requirements"]
        if not isinstance(requirements, dict) or not set(requirements) <= set(recipe.get("programs", [])):
            raise HandoffError("Tester", "Program requirements must name selected program members.")
        for value in requirements.values():
            program_requirements(value)
    ids, fixtures = set(), 0
    for step in recipe["steps"]:
        if (not isinstance(step, dict) or set(step) != {"id", "operation", "field", "equals"}
                or not isinstance(step["id"], str) or not re.fullmatch(r"[a-z][a-z0-9-]{0,39}", step["id"])
                or step["id"] in ids or not isinstance(step["operation"], str)
                or not isinstance(step["field"], str)):
            raise HandoffError("Tester", "Each step needs a unique ID, operation, field and expected value.")
        ids.add(step["id"])
        operation = step["operation"]
        fields = enrolled_fields(reads, operation)
        if not fields:
            raise HandoffError("Tester", f"Step {step['id']} {_UNENROLLED_OPERATION}")
        if step["field"] not in fields:
            raise HandoffError("Tester", f"Step {step['id']} {_UNENROLLED_FIELD}")
        value = step["equals"]
        if not (scalar(value) or (isinstance(value, dict) and set(value) == {"bound"}
                                  and value["bound"] in BOUND_FIELDS)):
            raise HandoffError("Tester", f"Step {step['id']} needs a bounded scalar or serving-identity reference.")
        fixtures += operation == "fixture.job-open.v1"
    if fixtures > 1:
        raise HandoffError("Tester", "A recipe may open at most one disposable fixture job.")
    return recipe


def terminal_deployment(detail):
    try:
        record = json.loads(detail)
    except (TypeError, ValueError):
        return False
    return (isinstance(record, dict) and set(record) == {"disposition", "reason"}
            and record["disposition"] == "terminal" and isinstance(record["reason"], str)
            and bool(record["reason"].strip()))


def flow_runtime_matches(deployment):
    evidence = deployment.get("flow_runtime")
    if evidence is None:
        return True
    if not isinstance(evidence, dict):
        return False
    reviewed, serving = evidence.get("reviewed"), evidence.get("serving")
    if not isinstance(reviewed, dict) or not isinstance(serving, dict):
        return False
    sha = reviewed.get("sha256")
    return (bool(deployment.get("fresh_target")) and reviewed.get("source") == deployment.get("commit")
            and isinstance(sha, str) and re.fullmatch(r"[a-f0-9]{64}", sha) is not None
            and (serving.get("component"), serving.get("source"), serving.get("hub"), serving.get("generation"))
            == (sha, reviewed["source"], deployment.get("target_hub"), deployment.get("generation")))


def operation_match(result, deployment, checks):
    if not isinstance(result, dict):
        return False
    return (result.get("installed_checks") == checks
            and result.get("flow_runtime") == deployment.get("flow_runtime") and flow_runtime_matches(deployment)
            and result.get("disposable_vm") == deployment.get("disposable_vm")
            and all(result.get(k) is not None and result[k] == deployment.get(k)
                    for k in ("commit", "generation", "release", "artifact_sha256", "publication_receipt",
                              "target_hub"))
            and reference(result.get("probe_result")) and type(result.get("passed")) is bool
            and isinstance(result.get("api_evidence"), list) and bool(result["api_evidence"]))


def proof_matches(proof, result, deployment, checks, verification, delivery):
    return (isinstance(proof, dict) and proof.get("verification") == verification
            and proof.get("deployment") == delivery and proof.get("attempt")
            and proof.get("observations") and proof["observations"] == result.get("api_evidence")
            and all(proof.get(field) == expected for field, expected in result.items()
                    if field != "probe_result" and field != "api_evidence")
            and operation_match(result, deployment, checks))


def observations_match(recipe, result):
    # The receiver applied its operation and field policy to these exact bytes.
    if not isinstance(recipe, dict) or recipe.get("schema") != SCHEMA or not isinstance(recipe.get("steps"), list):
        return False
    steps, actual = recipe["steps"], result.get("api_evidence")
    if not isinstance(actual, list) or not steps or len(steps) != len(actual):
        return False
    for step, observed in zip(steps, actual):
        if not isinstance(step, dict) or not isinstance(observed, dict) or "equals" not in step:
            return False
        expected = step["equals"]
        if isinstance(expected, dict):
            if expected.get("bound") not in BOUND_FIELDS:
                return False
            expected = result[expected["bound"]]
        if (any(observed.get(k) != step.get(k) for k in ("id", "field", "operation"))
                or observed.get("passed") is not True or "observed" not in observed
                or type(observed["observed"]) is not type(expected) or observed["observed"] != expected):
            return False
    return True
