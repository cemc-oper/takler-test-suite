"""Recompute CAP-008 gates and paired differences from the public CSV files.

This is a consistency check. Only batch --verify can validate the private files,
actual request identities, permission checks and complete same-version views.
"""

import argparse
from collections import defaultdict
import csv
import json
from math import isclose, isfinite
from pathlib import Path

from ..harness.monitoring.evidence import require
from .plan import PAIRS, specification


CALLS = dict(
    source_done=120,
    source_event=120,
    source_force=120,
    source_meter=120,
    executor_init=480,
    executor_done=480,
    meter=201,
    alter_add_variable=231,
    ping=600,
    query=600,
    children=1521,
)
LIMITED = {"children", "alter_add_variable", "meter"}
FIRST = {"P03", "P04", "P07", "P08", "P09", "P10"}


def rows(folder, name):
    with (folder / (name + ".csv")).open(newline="") as f:
        yield from csv.DictReader(f)


def index(records, key):
    result = {}
    for row in records:
        label = row[key]
        require(label not in result, "duplicate " + key)
        result[label] = row
    return result


def value(row, name):
    number = float(row[name])
    require(isfinite(number), "invalid measurement")
    return number


def population(row, n, prefix=""):
    for key in ("planned", "actual", "succeeded", "n"):
        require(int(row[prefix + key]) == n > 0, "inconsistent population")
    for key in ("failed", "missing"):
        require(int(row[prefix + key]) == 0, "incomplete population")
    times = [value(row, prefix + "p" + x) for x in ("50", "95", "99", "100")]
    require(0 <= times[0] and times == sorted(times), "unordered percentiles")


def traffic(window, lanes):
    population(window, 480, "auth_")
    require(
        lanes.keys() == CALLS.keys()
        and int(window["traffic_receipts"]) == 480
        and int(window["traffic_reports"]) == 960,
        "missing traffic",
    )
    ok = (
        456 <= int(window["traffic_within_second"]) <= 480
        and value(window, "auth_p95") <= 1000
    )
    for name, row in lanes.items():
        for prefix in ("", "late_", "rpc_"):
            population(row, CALLS[name], prefix)
        if name in ("meter", "alter_add_variable"):
            require(int(row["in_peak"]) == CALLS[name], "spread-out burst")
        if name in LIMITED:
            ok &= value(row, "p95") <= 500
        if name in LIMITED | {"ping", "query"}:
            ok &= value(row, "p99") <= 1000
        ok &= 0 <= value(row, "drain_ms") <= 30000
    require(str(ok) == window["traffic_ok"], "different traffic verdict")
    return ok


def readers(cell, records):
    expected = set()
    if cell in FIRST:
        expected.add("python-1")
    if cell in ("P07", "P08"):
        expected.update(("python-2", "go-1", "tui-1"))
    require(records.keys() == expected, "missing reader")
    failed = []
    for name, r in records.items():
        require(r["phase"] == "live" and r["cancelled"] == "False", "unexpected reader")
        population(r, int(r["steady_n"]), "steady_")
        if cell == "P04":
            require(int(r["save_during"]) > 0, "missing steady installation")
        if cell in ("P08", "P10"):
            require(
                int(r["save_first_pages"]) + int(r["save_catch_up_pages"]) > 0,
                "missing cold overlap",
            )
        ok = (
            0 <= value(r, "first_ms") <= (45000 if len(records) == 4 else 30000)
            and 0 <= value(r, "release_ms") <= 5000
            and 0 <= value(r, "catch_up_ms") <= 5000
            and value(r, "steady_p95") <= 1000
            and value(r, "steady_p99") <= 2000
            and value(r, "steady_p100") <= 5000
            and 0 < value(r, "peak_bytes") <= 1536 * 2**20
        )
        if name == "tui-1":
            ok &= (
                max(
                    value(r, k)
                    for k in ("draw_base_to_data_ms", "draw_installation_to_draw_ms")
                )
                <= 2000
            )
        require(str(ok) == r["performance"], "different reader verdict")
        if not ok:
            failed.append(name)
    return failed


def files(window, reads, missing):
    saved = bool(window["save_sequence"])
    require(
        reads.keys() == ({"primary", "backup"} if saved else {"primary"})
        and int(window["stop_sequence"]) == 1 + saved
        and (not saved or int(window["save_sequence"]) == 1),
        "wrong number of files",
    )
    for name, r in reads.items():
        entries = missing.get(name, [])
        require(
            int(r["sequence"]) == (1 + saved if name == "primary" else 1)
            and int(r["nodes"]) == 112643
            and int(r["confirmed"]) == 2352 == int(r["covered"]) + len(entries)
            and (name == "backup" or not entries)
            and int(r["uncovered"]) == len(index(entries, "operation"))
            and all(
                int(r[k]) == 0
                for k in (
                    "unknown_replies",
                    "unknown_coverage",
                    "unsent",
                    "reply_after_cut",
                    "rejected",
                )
            ),
            "unaccounted recovery",
        )
        oldest = max((value(op, "age_ms") for op in entries), default=0.0)
        require(
            oldest == value(r, "exposure_ms") <= value(r, "age_ms"), "wrong exposure"
        )
    require(missing.keys() <= reads.keys(), "unrecognized file")


def paired(left, right, comparison):
    require(comparison["reference_run"] == right["run"], "wrong reference run")
    fields = [k.removesuffix("_delta") for k in comparison if k.endswith("_delta")]
    require(fields, "missing differences")
    for field in fields:
        delta = field + "_delta"
        if left.get(field) and right.get(field):
            expected = value(left, field) - value(right, field)
            require(
                isclose(value(comparison, delta), expected, abs_tol=1e-9),
                "wrong paired difference",
            )
        else:
            require(not comparison[delta], "missing observation treated as a number")


def check_stages(window, reads, events):
    expected = {k: (v, "") for k, v in reads.items()}
    if window["save_sequence"]:
        expected["window"] = window, "save_"
    expected["stop"] = window, "stop_"
    groups = defaultdict(list)
    for point in events:
        groups[point["operation"]].append(point)
    require(groups.keys() == expected.keys(), "missing operation timing")
    for name, points in groups.items():
        row, prefix = expected[name]
        stages = index(points, "stage")
        require(
            points[0]["stage"] == "request"
            and points[-1]["stage"] == "returned"
            and value(points[0], "elapsed_ms") == 0
            and all(p["sequence"] == row[prefix + "sequence"] for p in points),
            "wrong timing envelope",
        )
        for prev, cur in zip(points, points[1:]):
            dt = value(cur, "elapsed_ms") - value(prev, "elapsed_ms")
            require(
                cur["from_stage"] == prev["stage"]
                and dt >= 0
                and isclose(dt, value(cur, "wall_ms"), abs_tol=1e-9),
                "discontinuous stage",
            )
        if prefix:
            require(
                stages["outcome"]["published"] == "True"
                and stages["outcome"]["success"] == "True"
                and stages["flush"]["output_bytes"] == row[prefix + "size"]
                and isclose(
                    value(stages["published"], "elapsed_ms"),
                    value(row, prefix + "stage_published")
                    - value(row, prefix + "stage_request"),
                    abs_tol=1e-9,
                ),
                "unverified publication",
            )
        else:
            require(
                "selected" in stages
                and value(points[-1], "elapsed_ms") <= value(row, "total_ms"),
                "unverified reader",
            )


def check_costs(window, records):
    if not window["save_sequence"]:
        require(not records, "costs without an in-window save")
        return
    require(len(records) == 1, "missing or duplicate costs")
    r = records[0]
    for name, begin in (("request", "request"), ("fixed", "pinned")):
        actual = value(window, "save_stage_published") - value(
            window, "save_stage_" + begin
        )
        require(
            isclose(value(r, name + "_to_publish_ms"), actual, abs_tol=1e-9),
            "wrong publication duration",
        )
    for units in ("cpu_ms", "input_blocks", "output_blocks"):
        a, b, total = (
            value(r, who + "_" + units) for who in ("service", "worker", "combined")
        )
        require(
            a >= 0 and b >= 0 and isclose(total, a + b, abs_tol=1e-9),
            "combined process counters differ",
        )


def interactions(folder, comparisons):
    contrasts = {
        "P04": ("P03", "P02", "P01"),
        "P08": ("P07", "P06", "P05"),
        "P10": ("P09", "P06", "P05"),
    }
    for table in ("windows", "channels"):
        saved = comparisons[table]
        expected = {
            (n, a, key)
            for n, a, b, key in saved
            if a in contrasts and b == contrasts[a][0]
        }
        for row in rows(folder, table + "_interaction"):
            n, a, key = row["round"], row["id"], row["metric"]
            require((n, a, key) in expected, "extra interaction")
            expected.remove((n, a, key))
            b, c, d = contrasts[a]
            require(row["contrast"] == f"({a}-{b})-({c}-{d})", "wrong interaction")
            left, right = saved[n, a, b, key], saved[n, c, d, key]
            for field in left:
                if not field.endswith("_delta"):
                    continue
                if left[field] and right[field]:
                    require(
                        isclose(
                            value(row, field),
                            value(left, field) - value(right, field),
                            abs_tol=1e-9,
                        ),
                        "wrong interaction value",
                    )
                else:
                    require(not row[field], "missing observation used in interaction")
        require(not expected, "missing interaction")


def check_build(build):
    spec = specification(repeat=build["repeat"])
    warmups = sum(item["warmup"] for item in spec["trials"])
    require(
        build["configuration"] == "CAP-008"
        and build["scope"] == ("repeat" if spec["repeat"] else "formal")
        and build["warmups"] == warmups
        and build["trials"] == len(spec["trials"]) - warmups
        and build["matrix"] == spec["matrix"]
        and build["inputs"] == spec["trials"][0]["plan"]
        and all(build[k] == spec[k] for k in ("clock", "logging", "tls"))
        and build["operator"] == spec["monitor_identity"],
        "wrong batch",
    )
    return spec


def inspect(folder):
    spec = check_build(json.loads((folder / "build.json").read_bytes()))
    windows = list(rows(folder, "windows"))
    by_run = index(windows, "run")
    require(len(windows) == len(spec["trials"]), "missing windows")
    data = defaultdict(lambda: defaultdict(list))
    for table in (
        "channels",
        "readers",
        "readbacks",
        "uncovered",
        "stages",
        "costs",
        "intersection",
        "windows_pairs",
        "channels_pairs",
        "readers_pairs",
    ):
        path = folder / (table + ".csv")
        if table == "readers_pairs" and not path.exists():
            continue
        for row in rows(folder, table):
            w = by_run[row["run"]]
            require(
                all(row[k] == w[k] for k in ("index", "id", "round", "warmup")),
                "misplaced row",
            )
            data[w["run"]][table].append(row)

    status = []
    source = {}
    for item, w in zip(spec["trials"], windows, strict=True):
        cell = item["id"]
        require(
            all(w[k] == str(item[k]) for k in ("index", "id", "round", "warmup"))
            and w["input_sha256"] == item["plan"]
            and w["evidence"] == "complete"
            and w["behavior"] == "passed"
            and w["cleanup"] == "True"
            and w["code"] == "0"
            and bool(w["save_sequence"]) == (item["offset"] is not None),
            "unexpected window",
        )
        require(
            0 <= int(w["command_running"]) <= 16
            and 0 <= int(w["command_pending"]) <= 128
            and 0 <= int(w["command_cached"]) <= 256
            and 0 < value(w, "host_max_gap_ms") <= 3000
            and 0 < int(w["host_peak_rss"]) <= 8 * 2**30
            and int(w["host_min_available"]) >= 4 * 2**30
            and int(w["host_min_free"]) >= 20 * 2**30
            and int(w["host_max_swap_growth"]) <= 2**30,
            "resource limit",
        )
        bucket = data[w["run"]]
        metrics = source[w["round"], cell] = dict(
            windows={"all": w},
            channels=index(bucket["channels"], "channel"),
            readers=index(bucket["readers"], "reader"),
        )
        missed = readers(cell, metrics["readers"])
        if not traffic(w, metrics["channels"]):
            missed.append("traffic")
        require(
            w["performance"] == ("missed" if missed else "passed"), "different verdict"
        )
        absent = defaultdict(list)
        for op in bucket["uncovered"]:
            absent[op["source"]].append(op)
        reads = index(bucket["readbacks"], "source")
        files(w, reads, absent)
        check_stages(w, reads, bucket["stages"])
        check_costs(w, bucket["costs"])
        status.append(dict(run=w["run"], cell=cell, round=item["round"], missed=missed))
    comparisons = defaultdict(dict)
    for w in windows:
        cell = w["id"]
        number = w["round"]
        bucket = data[w["run"]]
        if ref := spec["cells"][cell]["without_save"]:
            both = index(
                [r for r in bucket["intersection"] if r["channel"] == "all"], "group"
            )
            require(
                both.keys() == {"during", "outside"}
                and int(w["requests_during"]) + int(w["requests_outside"]) == 3072
                and int(w["requests_unsent"]) == int(w["requests_unfinished"]) == 0,
                "missing control",
            )
            for k, r in both.items():
                require(
                    r["reference"] == ref
                    and r["reference_run"]
                    == source[number, ref]["windows"]["all"]["run"],
                    "wrong matched control",
                )
                for side in ("saved_", "control_"):
                    population(r, int(w["requests_" + k]), side)
        else:
            require(not bucket["intersection"], "unexpected intersection")
        for table, metrics in source[number, cell].items():
            pairs = {
                (b, key)
                for a, b in PAIRS
                if a == cell
                for key in metrics.keys() & source[number, b][table].keys()
            }
            for row in bucket[table + "_pairs"]:
                b, key = row["reference"], row["metric"]
                require((b, key) in pairs, "extra comparison")
                pairs.remove((b, key))
                paired(metrics[key], source[number, b][table][key], row)
                comparisons[table][number, cell, b, key] = row
            require(not pairs, "missing comparison")
    interactions(folder, comparisons)
    return status


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    status = inspect(parser.parse_args().folder)
    print(json.dumps(status, indent=2))
    raise SystemExit(int(any(r["missed"] for r in status)))
