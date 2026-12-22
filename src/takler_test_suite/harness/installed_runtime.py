"""Pin an installed service to its externally verified two-wheel manifest."""

from hashlib import sha256
import json
import os
from pathlib import Path
import re
import sys
from zipfile import ZipFile

from .installation import artifact, capture, verify_install

MANIFEST = "SCENARIO_TAKLER_MANIFEST"
CHECKSUM = "SCENARIO_TAKLER_MANIFEST_SHA256"


def inventory(site, name, wheel):
    """Reject foreign files even in modules that have not been imported yet."""
    location = site / name
    with ZipFile(wheel) as archive:
        installed = {
            p.relative_to(site).as_posix()
            for p in location.rglob("*")
            if p.is_file() and "__pycache__" not in p.parts
        }
        paths = [
            p
            for p in archive.namelist()
            if p.startswith(name + "/") and not p.endswith("/")
        ]
        if not paths or len(paths) != len(installed) or set(paths) != installed:
            raise ValueError(f"Unexpected {name} package contents")
        for path in paths:
            target = site / path
            if target.resolve() != target or target.read_bytes() != archive.read(path):
                raise ValueError(f"Installed file differs from wheel: {path}")


def pinned_service():
    path, expected = os.getenv(MANIFEST), os.getenv(CHECKSUM)
    if path is None and expected is None:
        return None
    if not path or not Path(path).is_absolute() or not expected:
        raise ValueError("Supply an absolute service manifest and its checksum")
    source = Path(path)
    raw = source.read_bytes()
    if sha256(raw).hexdigest() != expected:
        raise ValueError("Unexpected service manifest")
    manifest = json.loads(raw)
    names = {"takler", "takler_core_native"}
    if (
        manifest.get("format") != 2
        or set(manifest["packages"]) != names
        or not re.fullmatch(r"[a-f0-9]{40}", manifest.get("commit", ""))
    ):
        raise ValueError("Expected a complete two-wheel release")
    import takler
    import takler_core_native
    from takler._native.capabilities import supports_summary

    if not supports_summary(takler_core_native):
        raise ValueError("Missing combined receiver")
    inputs = {"manifest": source}
    record = capture("server", inputs=inputs)
    receipts = verify_install(
        record,
        program=sys.executable,
        inputs=inputs,
        manifests={name: source for name in names},
        command=record["command"]["path"] if record["command"] else None,
    )
    site = Path(takler.__file__).resolve().parent.parent
    for name, receipt in receipts.items():
        if receipt["manifest"]["sha256"] != expected:
            raise ValueError("Changed release input")
        spec = receipt["wheel"]
        wheel = source.parent / spec["wheel"]
        inventory(site, name, wheel)
        if artifact(wheel)["sha256"] != spec["sha256"]:
            raise ValueError("Changed release wheel")
    return dict(commit=manifest["commit"], dirty=False, manifest_sha256=expected)
