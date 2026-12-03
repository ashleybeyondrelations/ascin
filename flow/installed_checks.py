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


def recipe_reference(tester, original):
    # The regression and recipe have separate immutable artifact references.
    recipes = exported(tester, "artifact.put.v1", lambda e:
        e["result"] != original["regression"] and reference(e["result"], MAX_BYTES)
        and e["id"] == e["result"]["invocation"])
    if len(recipes) != 1:
        raise HandoffError("Tester", f"Export exactly one recipe artifact within {MAX_BYTES} bytes beside the regression.")
    return recipes[0]["result"]


def reviewed(reviewer, original, tester, recipe, patch):
    try:
        approval = json.loads(reviewer["report"]["detail"])
    except (TypeError, ValueError):
        approval = None
    if not isinstance(approval, dict) or set(approval) != {"recipe_sha256", "patch", "check", "reason"}:
        raise HandoffError("Reviewer", "Record the approved recipe digest, exact patch, passing check and scope reason.")
    if (approval["recipe_sha256"] != recipe["sha256"] or approval["patch"] != patch
            or not isinstance(approval["reason"], str) or not approval["reason"].strip()):
        raise HandoffError("Reviewer", "Approval must name Tester's recipe digest and the exact candidate patch.")
    checks = exported(reviewer, "case.check.v1", lambda e: e["id"] == approval["check"])
    checked = checks[0]["result"] if len(checks) == 1 else {}
    if (not checked or checked.get("passed") is not True or not checked.get("commit")
            or checked.get("base") != original["base"] or checked.get("patch") != patch
            or checked.get("regression") != original["regression"]):
        raise HandoffError("Reviewer", "Export the passing check for this exact patch on Tester's original failing regression.")
    bindings = {"original": original, "tester": receipt(tester), "recipe": recipe,
                "reviewer": receipt(reviewer), "check": approval["check"], "patch": patch}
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
    if (not isinstance(recipe, dict) or set(recipe) != {"schema", "steps"} or recipe["schema"] != SCHEMA
            or not isinstance(recipe["steps"], list) or not 1 <= len(recipe["steps"]) <= 7):
        raise HandoffError("Tester", "Recipe needs the installed-check schema and one to seven steps.")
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
    return recipe["steps"]


def operation_match(result, deployment, checks):
    if not isinstance(result, dict):
        return False
    return (result.get("installed_checks") == checks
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
