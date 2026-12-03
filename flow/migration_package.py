"""Check migration identities and script bytes on exact retained source revisions."""
import hashlib
import re
import subprocess


CATALOG = "src/store.rs"
DECLARATION = re.compile(r"const MIGRATIONS: \[\(&str, &str\); (\d+)\] = \[(.*?)\n\];", re.S)
ENTRY = re.compile(r'\(\s*"([a-z0-9-]+\.v[0-9]+)"\s*,\s*include_str!\("([a-z0-9_/-]+\.sql)"\)\s*,?\s*\)\s*,')
VERSION = "ascin.migration-package.v1"
RECOVERY = "restore-before-write-forward-after"


def git_file(repository, commit, path):
    if not isinstance(commit, str) or not re.fullmatch(r"[a-f0-9]{40}|[a-f0-9]{64}", commit):
        raise ValueError("migration evidence requires an exact Git commit")
    result = subprocess.run(["git", "--no-replace-objects", "-C", repository, "show", f"{commit}:{path}"],
                            capture_output=True, timeout=20)
    if result.returncode:
        raise ValueError(f"migration file is missing from {commit}: {path}")
    return result.stdout


def catalog(repository, commit, schema=None):
    contents = git_file(repository, commit, CATALOG).decode()
    match = DECLARATION.search(contents)
    if not match:
        raise ValueError("the retained source has no recognized migration catalog")
    size, body = int(match[1]), match[2]
    entries = ENTRY.findall(body)
    if ENTRY.sub("", body).strip() or len(entries) != size or (schema is not None and size != schema):
        raise ValueError("migration catalog does not match the declared schema")
    result = []
    for position, (name, file) in enumerate(entries, 1):
        if name.rsplit(".v", 1)[1] != str(position) or not all(
                part and not part.startswith(".") for part in file.split("/")):
            raise ValueError("migration identity or file differs from its catalog position")
        path = "src/" + file
        script = git_file(repository, commit, path)
        result.append({"id":name, "path":path, "sha256":hashlib.sha256(script).hexdigest()})
    return result


def collision_evidence(repository, members):
    """Preserve each member's own migration delta before catalog reconciliation."""
    changes = {}
    by_version = {}
    for member in members:
        publication = member["publication"]
        before = catalog(repository, publication["base"])
        after = catalog(repository, publication["commit"])
        if after[:len(before)] != before:
            raise ValueError("a member rewrites migrations in its accepted starting history")
        if additions := after[len(before):]:
            changes[member["issue"]] = additions
            for step in additions:
                version = step["id"].rsplit(".v", 1)[1]
                by_version.setdefault(version, []).append({"issue":member["issue"], **step})
    collisions = {version:steps for version, steps in by_version.items()
                  if len({(step["id"],step["sha256"]) for step in steps}) > 1}
    return {"members":changes, "collisions":collisions}


def candidate_package(repository, commit, schema, baselines, *, target_catalog=None):
    """Bind forward-only, digest-checked paths to the exact observed starts."""
    steps = target_catalog if target_catalog is not None else catalog(repository, commit, schema)
    if len(steps) != schema:
        raise ValueError("target migration catalog does not match the reviewed schema")
    starts = []
    for baseline in baselines:
        current = baseline["schema_version"]
        history = catalog(repository, baseline["commit"], current)
        if steps[:current] != history:
            raise ValueError(f"installed migration history differs at {baseline['release']}; "
                             "retain the applied scripts and supply a reviewed forward bridge")
        starts.append({**baseline, "scripts":steps[current:], "applied":[step["id"] for step in history]})
    return {"schema":VERSION, "commit":commit, "schema_version":schema, "starts":starts,
            "recovery":RECOVERY}


def paths(package):
    return {start["release"]:[step["id"] for step in start["scripts"]]
            for start in package["starts"] if start["scripts"]}


def verify_plan(package, plan):
    if (not isinstance(plan, dict) or type(plan.get("schema_version")) is not int
            or plan["schema_version"] != package["schema_version"]
            or plan.get("paths") != paths(package)
            or not isinstance(plan.get("intent"), str) or not plan["intent"].strip()):
        raise ValueError("Migrator must approve the exact ordered paths and state the preservation intent")


def verify_member_intents(package, members, intents):
    if not isinstance(intents, dict) or intents.keys() != members.keys():
        raise ValueError("reconcile the data intent of each member that contributes a migration")
    available = {step["id"] for start in package["starts"] for step in start["scripts"]}
    # An already-applied member can identify its preserved step by the same catalog ID.
    available.update(step for start in package["starts"] for step in start["applied"])
    for issue, original in members.items():
        intent = intents[issue]
        first_version = min(int(step["id"].rsplit(".v",1)[1]) for step in original)
        if (not isinstance(intent, dict) or set(intent) != {"scripts","preserve"}
                or not isinstance(intent["preserve"],str) or not intent["preserve"].strip()
                or not isinstance(intent["scripts"],list) or not intent["scripts"]
                or any(not isinstance(step,str) or step not in available
                       or int(step.rsplit(".v",1)[1]) < first_version for step in intent["scripts"])):
            raise ValueError(f"{issue} must map reconciled scripts to expected preserved data")
