"""Read-only checks for independent, installed summary and short process measurements."""

from collections import Counter
import csv
from hashlib import sha256
from itertools import pairwise
import json

from ..checkpoints.safety import Safety
from ..full_monitor.guard import resources
from .benchmark_install import MAIN, check_short, validate
from .benchmark_pages import costs, queries, read
from .monitoring.evidence import compare, require
from .monitoring.matrix_activity import activity, flags
from .process_comparison import review


def pinned(path, digest):
    raw = path.read_bytes()
    require(sha256(raw).hexdigest() == digest, f"Changed {path.name}")
    return json.loads(raw)


def check_csv(path, rows):
    """Compare every column, including blanks. Preserve duplicate counts."""
    columns = sorted({key for row in rows for key in row})

    def values(row):
        return tuple("" if row.get(k) is None else str(row[k]) for k in columns)

    with path.open(newline="") as stream:
        records = csv.DictReader(stream, strict=True)
        require(
            sorted(records.fieldnames or []) == columns, f"Wrong columns in {path.name}"
        )
        remaining = Counter(values(row) for row in rows)
        for line, record in enumerate(records, 2):
            key = values(record)
            require(
                None not in record
                and None not in record.values()
                and remaining[key] > 0,
                f"Different observation in {path.name} line {line}",
            )
            remaining[key] -= 1
    require(not any(remaining.values()), f"Incomplete {path.name}")


def clocks(begin, end):
    delta = {k: end[k] - begin[k] for k in ("mono", "raw", "utc")}
    require(delta["raw"] > 0 and delta["mono"] > 0, "Inverted measurement")
    return dict(
        duration_ns=delta["raw"],
        utc_minus_raw_ns=delta["utc"] - delta["raw"],
        monotonic_minus_raw_ns=delta["mono"] - delta["raw"],
    )


def watch(root, label, series, expected):
    watch_dir = root / "watch" / (label + "-samples")
    receipt = read(watch_dir / "exit.json")
    source = watch_dir / "resources.jsonl"
    samples = [json.loads(line) for line in source.read_bytes().splitlines()]
    begin, end = receipt["begin"], receipt["end"]
    guard = Safety()
    for sample in samples:
        guard.check(sample)
    require(
        receipt["label"] == label
        and receipt["returncode"] == 0
        and samples
        and 0 <= samples[0]["ns"] - begin["ns"] < 3e9
        and 0 <= end["ns"] - samples[-1]["ns"] < 3e9
        and len(guard.owned) == receipt["cleared"]
        and begin["clock"] == end["clock"] == "CLOCK_MONOTONIC_RAW"
        and all(s["clock"] == begin["clock"] for s in samples),
        "Invalid sampler or cleanup",
    )
    stats = dict(
        **resources(source),
        seconds=(end["ns"] - begin["ns"]) / 1e9,
        cleared=len(guard.owned),
    )
    compare(expected, stats, "resources")
    changes = [activity(a, b) for a, b in pairwise(samples)]
    counts = Counter(flag for change in changes for flag in flags(change))
    row = dict(
        series=series,
        label=label,
        start=begin["utc"],
        end=end["utc"],
        **stats,
        max_abs_clock_skew_ms=max(
            (abs(change["utc_skew_ms"]) for change in changes), default=None
        ),
        **{k: counts[k] for k in ("wall", "cpu", "io", "memory", "gap")},
    )
    return row, {pid for pid, _ in guard.owned}


def processes(folder, cell, installed):
    record = read(folder / "record.json")
    compare(cell, record["cell"])
    env = installed[cell["role"]]
    require(
        record["command"][0] == env["probe"]["program"]["path"],
        "Wrong command environment",
    )
    if cell["command"] == "local":
        (job,) = folder.glob("short-*")
        require(
            job.name == (folder / "out").read_text().strip(), "Different job directory"
        )
        checked = review(job, env, cell["transport"])
        timings = dict(ready=checked["ready"], **checked["commands"])
    else:
        modules, usage = read(folder / "modules.json"), read(folder / "usage.json")
        require(usage["exit"] == 0, "Failed command")
        check_short(modules, usage, env, cell["command"])
        checked = dict(modules=modules, usage=usage)
        timings = {cell["operation"]: usage}
    compare(record["verified"], checked, "command")
    for name, usage in timings.items():
        yield dict(
            sample=f"p{folder.name}-{name}",
            operation=name,
            phase=cell["phase"],
            trial=cell["trial"],
            warmup=cell["warmup"],
            extra=None,
            cache=None,
            transport=cell["transport"],
            group=cell["group"],
            role=cell["role"],
            side=cell["side"],
            valid=True,
            **clocks(record["begin"], record["end"]),
            **costs(usage, int(name == "reject")),
            exit_code=usage.get("exit", 0),
            job_elapsed_upper_ns=checked["job_elapsed_upper_ns"]
            if name == "ready"
            else None,
        )


def installation(frozen, reference, query):
    installed = frozen["inputs"]
    require(
        sha256(json.dumps(installed, sort_keys=True).encode()).hexdigest()
        == reference["installed"],
        "Different installation snapshot",
    )
    validate(installed)
    proof = frozen["proof"]
    for label, role in (("candidate", "s6-server"), ("control", "s5-server")):
        manifest = installed[role]["receipts"][MAIN]["manifest"]
        require(
            manifest["sha256"] == reference[label]
            and (not query or proof[label] == manifest),
            "Different build",
        )
    require(
        not query or proof["go"]["sha256"] == reference["go"], "Different Go program"
    )


def batch(root, name, ref, phase, kind, seen):
    spec = ref["batches"][name]
    folder = root / spec["name"]
    frozen = pinned(folder / "frozen.json", spec["sha256"])
    query = kind == "query"
    installation(frozen, ref, query)
    plan = frozen["plan"]
    done = read(folder / "completed.json")
    compare(frozen["proof"], done["proof"])
    tags = [f"{cell['index']:03d}" for cell in plan]
    require(
        len(plan) == len(set(tags)) == done["cells"]
        and set(tags) == {p.name for p in (folder / "cells").iterdir()},
        "Incomplete batch",
    )
    checks = read(folder / "checks.json")
    original = "measure" if phase == "repeat" else phase
    series = kind + "-" + original
    samples = []
    results = []
    if not query:
        require(len(checks) == 5, "Missing process observations")
        samples = [
            watch(folder, str(i), series, check)[0] for i, check in enumerate(checks)
        ]
    else:
        require(len(checks) == len(plan), "Missing query observations")
    for cell, tag in zip(plan, tags, strict=True):
        require(
            cell["phase"] == original
            and type(cell["trial"]) is int
            and cell["trial"] in range(5)
            and cell["warmup"] is (cell["trial"] == 0),
            "Mixed measurement rounds",
        )
        path = folder / "cells" / tag
        if query:
            check = checks[len(samples)]
            require(check["label"] == tag, "Wrong order")
            sample, pids = watch(folder, tag, series, check["resources"])
            samples.append(dict(**sample, **clocks(check["start"], check["end"])))
            results.extend(queries(path, cell, frozen, phase, pids, seen))
        else:
            results.extend(processes(path, cell, frozen["inputs"]))
    return results, samples


def observations(root, tables, ref, phase, seen):
    data = []
    samples = []
    for kind, suffix in (("query", "queries"), ("process", "processes")):
        if phase == "repeat" and kind == "process":
            continue
        rows, monitor = batch(root, kind + "-" + phase, ref, phase, kind, seen)
        check_csv(tables / f"{phase}-{suffix}.csv", rows)
        data.extend(rows)
        samples.extend(monitor)
    check_csv(tables / f"{phase}-resources.csv", samples)
    return data, dict(
        samplers=len(samples),
        **{
            k: sum(s[k] for s in samples)
            for k in ("cpu", "io", "wall", "memory", "gap", "cleared")
        },
    )
