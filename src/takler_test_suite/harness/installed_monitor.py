"""Join installed release, full monitor and checkpoint proofs with external client samples."""

import argparse
from dataclasses import asdict
from hashlib import sha256
import json
from pathlib import Path

from ..checkpoints import batch as saves
from ..checkpoints.plan import BLOCKS
from ..full_monitor import batch as monitors
from ..schedule.plan import fingerprint
from .capacity_release import CapacityRelease, read
from .installed_windows import result
from .monitoring.evidence import require
from .monitoring.matrix_plan import configuration, group

CHECKPOINT_KEYS = {"catalog_sha256", "case_sha256", "checkpoint_sha256", "suite_sha256"}


def reference(root):
    """Freeze independently of a run, on the machine that will launch the matrix."""
    return dict(
        candidate=saves.candidate(root),
        plans={"7": fingerprint(configuration()), "8": fingerprint(saves.schedule())},
    )


def load_reference(path, digest, manifest):
    raw = path.read_bytes()
    require(sha256(raw).hexdigest() == digest, "Wrong reference digest")
    ref = json.loads(raw)
    expected = ref["candidate"]
    release = CapacityRelease.load(
        manifest,
        expected["takler"]["manifest_sha256"],
        expected["suite"]["commit"],
        expected["lock_sha256"],
    )
    release.check(expected)
    require(
        expected["logging_backend"] == dict(name="StdlibBackend", loguru=None)
        and expected["suite_sha256"] == expected["source_sha256"]
        and expected["go_monitor"]["trimpath"] is True
        and Path(expected["go_monitor"]["path"]).is_absolute()
        and Path(expected["native_path"]).is_absolute()
        and ".." not in Path(expected["native_path"]).parts
        and Path(expected["native_path"]).parts[-len(Path(release.library).parts) :]
        == Path(release.library).parts
        and Path(expected["takler_path"])
        == Path(expected["native_path"]).parents[1] / "takler/__init__.py",
        "Inconsistent monitor environment",
    )
    return ref, release


def clients(path):
    records = {}
    with path.open() as stream:
        for line in stream:
            r = json.loads(line)
            key = r["folder"], r["pid"]
            require(key not in records, "Duplicate client observation")
            records[key] = r
    return records


def bind_client(record, proc, name, machine, processes, seen):
    key = record["pid"], record["ticks"]
    role = name.split("-")[0]
    go = role == "go"
    expected = Path(machine["go_monitor"]["path"] if go else machine["executable"])
    native_path = Path(machine["native_path"])
    bindir = native_path.parents[4] / "bin"
    require(
        record["role"] == role
        and role in {"python", "go", "tui"}
        and Path(record["exe"]) == expected
        and Path(record["argv0"]) == (expected if go else bindir / "python")
        and record["pid"] == proc["pid"]
        and proc["launch"] <= record["ns"] <= proc["close"]["ns"]
        and key in processes
        and key not in seen
        and record["libraries"] in ([], [str(native_path)] if not go else []),
        "Different or unsampled monitor client",
    )
    seen.add(key)


def readers(path, stats, machine, observed, seen):
    processes = {
        (p["pid"], p["start_ticks"])
        for line in (path.parent / "resources.jsonl").read_bytes().splitlines()
        for p in json.loads(line)["processes"]
    }
    phases = [(path, stats)]
    if "recovery" in stats:
        phases.append((path / "recovered-monitor", stats["recovery"]))
    count = views = cancelled = 0
    for root, data in phases:
        driver = read(root / "monitor-driver.json")
        require(
            driver["processes"].keys() == data["readers"].keys(),
            "Changed client population",
        )
        views += data["verified"]
        for name, proc in driver["processes"].items():
            record = observed.pop((path.parent.name, proc["pid"]), None)
            require(record is not None, "Missing independent client observation")
            bind_client(record, proc, name, machine, processes, seen)
            cancelled += int(data["readers"][name]["cancelled"])
            count += 1
    return dict(readers=count, verified=views, cancelled=cancelled)


def default_writes(path, item, stats):
    """Check the default writer policy and each recovered generation separately."""
    override = path / "validation.json"
    require(not override.exists() and not override.is_symlink(), "Overridden writer")
    modes = ["primary"] if item["offset"] is None else ["backup", "primary"]
    files = stats["coverage"]["files"]
    require(
        files.keys() == stats["readback"].keys() == set(modes),
        "Missing or extra checkpoint generation",
    )
    events = read(path / "checkpoint.json")["trace"]["events"]
    writes = [e for e in events if e["stage"] == "validated"]
    for i, (mode, event) in enumerate(zip(modes, writes, strict=True), 1):
        data = read(path / f"readback-{mode}.json")
        f = files[mode]
        require(
            event["sequence"] == data["sequence"] == i
            and event["validation"] == "python"
            and event["validated_rows"] == data["nodes"] == 112643
            and event["reused_rows"] == 0
            and data["held"] is True
            and data["source"] == mode
            and data["start"] <= data["restored"] <= data["loaded"] <= data["end"]
            and f["confirmed"] == f["covered"] + f["uncovered"] == 2352
            and f["uncovered"] == len(f["missing"])
            and not any(
                f[k]
                for k in ("unknown_replies", "unknown_coverage", "unsent", "rejected")
            )
            and (mode == "backup" or f["uncovered"] == 0),
            "Incorrect validation, protection or coverage",
        )
    return dict(
        primary=1,
        backup=int("backup" in files),
        primary_covered=files["primary"]["covered"],
        backup_covered=files.get("backup", {}).get("covered", 0),
        backup_uncovered=files.get("backup", {}).get("uncovered", 0),
    )


def blocks(rows):
    """Select affected formal blocks once, using only pressure inside the traffic window."""
    required = set()
    for row in rows:
        item = row["item"]
        if item["warmup"]:
            continue
        if any(
            mark["start_ms"] < 60000
            and mark["end_ms"] > 0
            and set(mark["flags"]) - {"wall"}
            for mark in row["result"]["activity"]["marked"]
        ):
            required.add((item["round"], "P04" if item["id"] in BLOCKS[0] else "P08"))
    return required


def check_matrix(manifest, ref, checkpoint, parent):
    key = "8" if checkpoint else "7"
    expected = {
        k: v
        for k, v in ref["candidate"].items()
        if checkpoint or k not in CHECKPOINT_KEYS
    }
    require(
        manifest["environment"] == expected, "Different monitor or checkpoint build"
    )
    origin = manifest["origin" if checkpoint else "parent"]
    if parent is None:
        require(
            origin is None and fingerprint(manifest["spec"]) == ref["plans"][key],
            "Missing main batch or wrong configuration",
        )
    else:
        require(
            checkpoint
            and origin == fingerprint(parent)
            and manifest["spec"]["scope"] == "repeat",
            "Unrelated checkpoint repeat",
        )


def verify_rows(root, rows, machine, release, client_file, seen, checkpoint):
    observed = clients(client_file)
    output = []
    peer = "checkpoints.peer" if checkpoint else "full_monitor.matrix_peer"
    for row in rows:
        item = row["item"]
        require(
            row["behavior"] == "passed"
            and row["evidence"] == "complete"
            and row["cleanup"]
            and row["code"] == 0
            and row["performance"] in ("passed", "missed"),
            "Unverified behavior, client evidence or cleanup",
        )
        path = group(root, item) / row["run"]
        pid = release.processes(path, peer, seen)
        event = read(path / "replay-lifecycle.json")
        require(
            pid == read(path / "ready.json")["pid"]
            and machine["native_path"] in event["libraries"]
            and machine["executable"] == event["executable"],
            "Wrong monitor peer",
        )
        stats = row["result"]
        traffic = stats["traffic"]
        output.append(
            dict(
                run=row["run"],
                id=item["id"],
                round=item["round"],
                warmup=item["warmup"],
                passed=row["performance"] == "passed",
                authorized=traffic.get("auth", {}).get("n", 0),
                received=traffic.get("receipts", 0),
                reports=traffic.get("reports", 0),
                **readers(path, stats, machine, observed, seen),
                **(default_writes(path, item, stats) if checkpoint else {}),
            )
        )
    require(not observed, "Unattributed client observation")
    return output


def review(root, samples, ref, release, checkpoint, repeats):
    require(not (root / "stopped.json").exists(), "Interrupted monitor batch")
    seen = set()
    if checkpoint:
        manifest, rows, _ = saves.replay(root)
    else:
        manifest, rows = monitors.replay(root)
    check_matrix(manifest, ref, checkpoint, None)
    data = verify_rows(
        root, rows, manifest["environment"], release, samples, seen, checkpoint
    )
    fields = ["authorized", "received", "reports", "readers", "verified", "cancelled"]
    if checkpoint:
        fields += [
            "primary",
            "backup",
            "primary_covered",
            "backup_covered",
            "backup_uncovered",
        ]
    totals = result(data, 10 if checkpoint else 24, 30 if checkpoint else 72, fields)
    required = blocks(rows) if checkpoint else set()
    extra = []
    ids = {r["run"] for r in rows}
    for folder, records in repeats:
        child, trials, _ = saves.replay(folder)
        check_matrix(child, ref, checkpoint, manifest)
        key = tuple(child["spec"]["repeat"])
        require(key in required, "Duplicate or unplanned repeat")
        required.remove(key)
        subset = verify_rows(
            folder, trials, manifest["environment"], release, records, seen, True
        )
        for item in subset:
            require(item["run"] not in ids, "Reused checkpoint run")
            ids.add(item["run"])
        extra.extend(subset)
    require(not required, "Missing diagnostic block")
    return dict(
        release=asdict(release),
        case="CAP-008" if checkpoint else "CAP-007",
        **totals,
        repeats=extra,
        processes=len(seen),
        passed=all(row["passed"] for row in data),
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--monitor", type=Path)
    group.add_argument("--checkpoints", type=Path)
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument("--reference", type=Path, required=True)
    parser.add_argument("--digest", required=True)
    parser.add_argument("--clients", type=Path, required=True)
    parser.add_argument(
        "--repeat",
        type=Path,
        nargs=2,
        action="append",
        default=[],
        metavar=("DIRECTORY", "CLIENTS"),
    )
    args = parser.parse_args()
    ref, release = load_reference(args.reference, args.digest, args.manifest)
    data = review(
        (args.monitor or args.checkpoints).resolve(),
        args.clients,
        ref,
        release,
        bool(args.checkpoints),
        args.repeat,
    )
    print(json.dumps(data, indent=2))
    return int(not data["passed"])


if __name__ == "__main__":
    raise SystemExit(main())
