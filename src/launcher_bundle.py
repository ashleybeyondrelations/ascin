"""Build and verify revisioned Linux launcher packages."""
import hashlib
import io
import json
import os
from pathlib import Path
import re
import sys
from zipfile import ZIP_STORED, ZipFile, ZipInfo

COMPONENTS = ("host_journal.py", "host_launcher.py", "migration_snapshot.py",
              "release_check.py", "rollout_host.py")
TARGET = "linux-x86_64"
MANIFEST = "launcher.json"
MAX_COMPONENT_BYTES = 512 * 1024


def sha(data):
    return hashlib.sha256(data).hexdigest()


def canonical(record):
    return json.dumps(record, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()


def require(condition, message):
    if not condition:
        raise ValueError(message)


def component_source(source, name):
    """Package standalone utility code while keeping source imports compatible."""
    owned = source.parent / "utilities/ascin_rehearsal" / name
    return owned if name == "release_check.py" and owned.is_file() else source / name


def build(source, destination):
    contents = {name: component_source(source, name).read_bytes() for name in COMPONENTS}
    catalog = (source / "store.rs").read_text()
    current = re.search(r"const MIGRATIONS: .*?; (\d+)\] = \[",catalog)
    if current is None or not 5 <= int(current[1]) <= 1024:
        raise ValueError("launcher build requires the reviewed coordinator schema catalog")
    contents[MANIFEST] = canonical({
        "version": 1, "target": TARGET, "host_protocol": 1,
        "journal_versions": [1], "coordinator_schemas": list(range(5,int(current[1])+1)),
        "components": {name: sha(data) for name, data in contents.items()},
    })
    destination.parent.mkdir(parents=True, exist_ok=True)
    destination.write_bytes(pack(contents))


def pack(contents):
    output = io.BytesIO()
    with ZipFile(output, "w") as package:
        for name, data in sorted(contents.items()):
            require(len(data) <= MAX_COMPONENT_BYTES, "launcher package component exceeds its limit")
            entry = ZipInfo(name)
            entry.external_attr = 0o100644 << 16
            entry.compress_type = ZIP_STORED
            package.writestr(entry, data)
    return output.getvalue()


def verified_files(files):
    manifest = json.loads(files[MANIFEST])
    require(manifest["version"] == 1 and manifest["target"] == TARGET
            and manifest["host_protocol"] == 1 and 1 in manifest["journal_versions"],
            "launcher cannot read the version-1 Linux host journal")
    require(set(manifest["components"]) == set(COMPONENTS)
            and all(sha(files[name]) == manifest["components"][name] for name in COMPONENTS),
            "launcher component digest differs")
    return manifest


def extract(archive, digest, destination):
    require(bool(re.fullmatch(r"[0-9a-f]{64}", digest)), "invalid launcher digest")
    with archive.open("rb") as stream:
        require(hashlib.file_digest(stream, "sha256").hexdigest() == digest,
                "launcher archive differs from approved digest")
        stream.seek(0)
        with ZipFile(stream) as package:
            entries = package.infolist()
            require(len(entries) == len(COMPONENTS) + 1
                    and {entry.filename for entry in entries} == {*COMPONENTS, MANIFEST}
                    and all(entry.file_size <= MAX_COMPONENT_BYTES for entry in entries),
                    "launcher package contains unexpected or oversized files")
            files = {entry.filename: package.read(entry) for entry in entries}
    manifest = verified_files(files)
    install_files(destination, files, digest)
    return manifest


def install_files(destination, files, digest):
    for name, content in files.items():
        with (destination / name).open("xb") as stream:
            stream.write(content)
            stream.flush()
            os.fsync(stream.fileno())
    with (destination / "archive.sha256").open("x", encoding="ascii") as stream:
        stream.write(digest + "\n")
        stream.flush()
        os.fsync(stream.fileno())


def installed(directory, digest):
    files = {name: (directory / name).read_bytes() for name in (*COMPONENTS, MANIFEST)}
    manifest = verified_files(files)
    require((directory / "archive.sha256").read_text().strip() == digest and sha(pack(files)) == digest,
            "launcher directory is bound to the wrong release")
    return manifest


if __name__ == "__main__":
    if sys.argv[1:] != ["build"]:
        sys.exit("usage: launcher_bundle.py build")
    build(Path(__file__).parent, Path(os.environ["CARGO_TARGET_DIR"]) / "release/ascin-launcher.zip")
