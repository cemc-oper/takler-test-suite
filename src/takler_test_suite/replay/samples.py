"""Validate the entire frozen workload before opening a socket or building a tree."""

import hashlib
import json
from collections import Counter
from pathlib import Path

from takler_test_suite.paths import ROOT

from .eps import EXPECTED, plan_for

SAMPLES = ROOT / "cases/capacity/mixed_load/cap_005_replay/samples"
SEED = 20261216
CHILD = ("init", "done", "event")
WRITE = "alter_add_variable"
# Independent totals from the window audit. Boundaries include untouched actors.
POST = {
    "post-busy": ("04:32:52", 300, 239, 1, (615, 693, 676, 25), (2, 29, 1)),
    "post-flash": ("16:32:43", 228, 193, 2, (231, 304, 266, 5), (2, 27, 1)),
}
READS = ("news", "sync", "sync_full")


def check(valid, location):
    if not valid:
        raise ValueError(f"Invalid replay input at {location}")


def integer(value, low=0, high=112642):
    return type(value) is int and low <= value <= high


def validate_shape(shape):
    check(isinstance(shape, dict), "shape")
    for key, n in (("tasks", 106300), ("groups", 6342), ("nodes", 112642)):
        check(integer(shape.get(key)) and shape[key] == n, key)
    for key, first in (
        ("ancestor_counts_by_depth", 1),
        ("group_hist", 1),
        ("depth_hist", 2),
        ("byte_hist_by_depth", 2),
    ):
        check(
            isinstance(shape.get(key), dict)
            and set(shape[key]) == {str(i) for i in range(first, first + 6)},
            key,
        )
    parents, groups, leaves = 12, 0, 0
    for depth in range(1, 7):
        key, child = str(depth), str(depth + 1)
        count = shape["ancestor_counts_by_depth"][key]
        check(integer(count, 1) and count == parents, f"ancestor_counts_by_depth.{key}")
        rows = shape["group_hist"][key]
        check(isinstance(rows, list), f"group_hist.{key}")
        seen = subgroups = tasks = 0
        for i, row in enumerate(rows):
            check(
                isinstance(row, list)
                and len(row) == 3
                and all(integer(x) for x in row)
                and sum(row[:2])
                and row[2],
                f"group_hist.{key}[{i}]",
            )
            g, t, n = row
            seen += n
            subgroups += g * n
            tasks += t * n
        check(seen == parents, f"group_hist.{key} multiplicity")
        size = shape["depth_hist"][child]
        check(integer(size, 1) and size == tasks, f"depth_hist.{child}")
        lengths = shape["byte_hist_by_depth"][child]
        where = f"byte_hist_by_depth.{child}"
        check(isinstance(lengths, dict), where)
        for length, n in lengths.items():
            check(
                length.isascii()
                and length.isdigit()
                and len(length) <= 4
                and 10 + 6 * (depth - 1) <= int(length) <= 4096
                and integer(n, 1),
                f"{where}.{length}",
            )
        check(sum(lengths.values()) == tasks, where)
        groups += seen
        leaves += tasks
        parents = subgroups
    check(
        not parents and groups == shape["groups"] and leaves == shape["tasks"],
        "group_hist totals",
    )


def validate_plan(name, plan):
    start, incoming, outgoing, labels, children, reads = POST[name]
    check(isinstance(plan, dict), name)
    check(plan.get("start") == "2026-12-05 " + start, "start")
    check(integer(plan.get("seconds"), 60, 60), "seconds")
    check(integer(plan.get("labels"), labels, labels), "labels")
    phases = plan.get("phases")
    check(isinstance(phases, list) and len(phases) == incoming + children[0], "phases")
    for i, phase in enumerate(phases):
        check(phase in ("new", "submitted", "active"), f"phases[{i}]")
    state = phases.copy()
    written = set()
    counts = Counter()
    previous = 0
    check(isinstance(plan.get("steps"), list), "steps")
    for i, row in enumerate(plan["steps"]):
        loc = f"steps[{i}]"
        check(isinstance(row, list) and len(row) == 3, loc)
        sec, actor, action = row
        check(integer(sec, previous, 59), loc + ".second")
        previous = sec
        check(integer(actor, 0, len(phases) - 1), loc + ".actor")
        loc += f" actor {actor} {action}"
        if action == "submit":
            check(state[actor] == "new", loc)
            state[actor] = "submitted"
        elif action == WRITE:
            check(
                state[actor] == "submitted"
                and phases[actor] == "new"
                and actor not in written,
                loc,
            )
            written.add(actor)
        elif action == "init":
            check(
                state[actor] == "submitted"
                and (phases[actor] != "new" or actor in written),
                loc,
            )
            state[actor] = "active"
        elif action in ("event", "done"):
            check(state[actor] == "active", loc)
            if action == "done":
                state[actor] = "done"
        else:
            raise ValueError(f"Unknown operation at {loc}")
        counts[action] += 1
    check(
        isinstance(plan.get("after"), list) and len(plan["after"]) == len(state),
        "after",
    )
    for i, phase in enumerate(state):
        check(phase == plan["after"][i], f"after[{i}] expected {phase}")
    check(
        counts
        == dict(
            zip(("submit", *CHILD), children, strict=True),
            alter_add_variable=children[0],
        ),
        "steps counts",
    )
    check(
        len(state) - phases.count("new") == incoming
        and len(state) - state.count("done") == outgoing,
        "window balance",
    )
    check(isinstance(plan.get("reads"), list), "reads")
    previous = 0
    for i, row in enumerate(plan["reads"]):
        check(
            isinstance(row, list)
            and len(row) == 2
            and integer(row[0], previous, 59)
            and row[1] in READS,
            f"reads[{i}]",
        )
        previous = row[0]
    check(
        Counter(k for _, k in plan["reads"]) == dict(zip(READS, reads, strict=True)),
        "reads counts",
    )


def load(directory: Path = SAMPLES):
    manifest = json.loads((directory / "manifest.json").read_bytes())
    check(
        isinstance(manifest, dict)
        and integer(manifest.get("format"), 1, 1)
        and manifest.get("source_date") == "2026-12-05"
        and integer(manifest.get("seed"), SEED, SEED),
        "manifest.json",
    )
    hashes = manifest.get("sha256")
    check(
        isinstance(hashes, dict)
        and set(hashes) == {f"{name}.json" for name in ("shape", *POST, *EXPECTED)},
        "manifest.json sha256",
    )
    data = {}
    for name in ("shape", *POST, *EXPECTED):
        file = f"{name}.json"
        raw = (directory / file).read_bytes()
        try:
            value = json.loads(raw)
            if name == "shape":
                validate_shape(value)
            elif name in EXPECTED:
                value = plan_for(name, value)
            else:
                validate_plan(name, value)
            check(hashlib.sha256(raw).hexdigest() == hashes[file], "SHA-256")
        except ValueError as e:
            raise ValueError(f"{file}: {e}") from e
        data[name] = value
    return manifest, data.pop("shape"), data


if __name__ == "__main__":
    info, shape, plans = load()
    print(
        f"Verified {shape['nodes']} nodes and {', '.join(plans)} (seed {info['seed']})"
    )
