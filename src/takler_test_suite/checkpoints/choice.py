"""Apply the frozen decision rules to two independently verified CAP-008 runs."""

import argparse
from collections import defaultdict
import csv
import json
from math import isfinite
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory

from ..harness.monitoring.evidence import require
from . import plan, review


def order(spec):
    for item in spec["trials"]:
        # Reverse the implementation order for each cell on alternating rounds.
        sides = ("python", "reuse")
        flip = (item["round"] + plan.IDS.index(item["id"])) % 2
        for policy in sides[::-1] if flip else sides:
            yield policy, item


def compare(metric, old, new, rule):
    require(
        len(old) == len(new) == rule["trials"]
        and all(isfinite(v) and v >= 0 for v in old + new),
        "invalid metric",
    )
    base, test = median(old), median(new)
    if metric == "rss_bytes":
        limit = rule["max_peak_rss_fraction"] * base
    else:
        limit = max(rule["latency_floor_ms"], rule["max_latency_fraction"] * base)
    return dict(
        metric=metric,
        python=base,
        reuse=test,
        python_max=max(old),
        reuse_max=max(new),
        delta=test - base,
        allowed=limit,
        passed=test <= base + limit,
    )


def decide(pairs, rule):
    """Always include failed windows. A repeat can never replace a primary pair."""
    expected = {(cell, i) for cell in plan.IDS for i in range(1, rule["trials"] + 1)}
    fractions = defaultdict(list)
    observed = defaultdict(list)
    absolute = True
    names = set()
    for pair in pairs:
        cell, number = pair["cell"], pair["round"]
        require((cell, number) in expected, "missing or repeated pair")
        expected.remove((cell, number))
        for side in ("python", "reuse"):
            row = pair[side]
            require(row["run"] not in names, "reused window")
            names.add(row["run"])
            absolute &= row["passed"] is True
        left, right = pair["python"], pair["reuse"]
        save = cell in rule["save_groups"]
        require(
            save == ("publish_ms" in left) == ("publish_ms" in right),
            "wrong save group",
        )
        if save:
            durations = left["publish_ms"], right["publish_ms"]
            require(
                all(v > 0 and isfinite(v) for v in durations), "invalid save duration"
            )
            fractions[cell].append((durations[0] - durations[1]) / durations[0])
        require(
            left["gates"].keys() == right["gates"].keys() and left["gates"],
            "different metrics",
        )
        for key in left["gates"]:
            observed[cell, key].append((left["gates"][key], right["gates"][key]))
    require(not expected, "incomplete matrix")
    changes = [
        dict(cell=cell, **compare(k, *map(list, zip(*values, strict=True)), rule))
        for (cell, k), values in sorted(observed.items())
    ]
    gains = [v for group in fractions.values() for v in group]
    require(len(gains) == rule["pairs"], "incomplete saves")
    improvement = median(gains)
    not_slower = {key: sum(v >= 0 for v in group) for key, group in fractions.items()}
    misses = [
        dict(cell=r["cell"], metric=r["metric"]) for r in changes if not r["passed"]
    ]
    passed = (
        absolute
        and not misses
        and (
            improvement >= rule["min_median_improvement"]
            and min(not_slower.values()) >= rule["min_not_slower_per_group"]
        )
    )
    return dict(
        absolute=absolute,
        paired_saves=len(gains),
        median_improvement=improvement,
        not_slower=not_slower,
        regressions=misses,
        performance_eligible=passed,
    ), changes


def measurements(folder):
    missed = {row["run"]: row["missed"] for row in review.inspect(folder)}
    by_run = defaultdict(lambda: defaultdict(list))
    for name in ("channels", "readers", "readbacks", "costs"):
        for row in review.rows(folder, name):
            by_run[row["run"]][name].append(row)
    result = {}
    for w in review.rows(folder, "windows"):
        run = w["run"]
        tables = by_run[run]
        gates = dict(
            writer_lock_ms=float(w["traffic_max_locked_ms"]),
            loop_lag_ms=float(w["live_lag_max_ms"]),
            auth_p95_ms=float(w["auth_p95"]),
            rss_bytes=int(w["host_peak_rss"]),
        )
        for v in tables["channels"]:
            if v["channel"] in (
                "children",
                "meter",
                "ping",
                "query",
                "alter_add_variable",
            ):
                gates[v["channel"] + "_p99_ms"] = float(v["p99"])
        for r in tables["readers"]:
            gates[r["reader"] + "_steady_p95_ms"] = float(r["steady_p95"])
        for r in tables["readbacks"]:
            gates[r["source"] + "_queryable_ms"] = float(r["ms"])
        record = dict(
            run=run, passed=not missed[run], gates=gates, stop_ms=float(w["stop_ms"])
        )
        if w["save_ms"]:
            (c,) = tables["costs"]
            record.update(
                publish_ms=float(c["request_to_publish_ms"]),
                cpu_ms=float(c["combined_cpu_ms"]),
                input_blocks=int(float(c["combined_input_blocks"])),
                output_blocks=int(float(c["combined_output_blocks"])),
            )
            gates.update(
                request_to_pin_ms=float(w["save_stage_pinned"])
                - float(w["save_stage_request"]),
                save_loop_gap_ms=float(w["save_gap_ms"]),
            )
        result[w["id"], int(w["round"])] = record
    return result


def save_table(path, entries):
    with path.open("x", newline="") as stream:
        w = csv.DictWriter(
            stream,
            fieldnames=sorted({k for row in entries for k in row}),
            lineterminator="\n",
        )
        w.writeheader()
        w.writerows(entries)


def summarize(folder, spec, evidence, *, output=None):
    folder = Path(folder)
    dest = output or folder
    require(
        json.loads((folder / "python" / "build.json").read_bytes())
        == json.loads((folder / "reuse" / "build.json").read_bytes()),
        "different builds or profile",
    )
    data = {side: measurements(folder / side) for side in ("python", "reuse")}
    pairs = []
    report = []
    seen = set()
    for name, item in order(spec):
        a, b = item["id"], item["round"]
        sample = data[name][a, b]
        point = evidence[name, a, b]
        require(
            sample["run"] == point["run"] and sample["run"] not in seen,
            "different implementation receipt",
        )
        seen.add(sample["run"])
        pair = {s: data[s][a, b] for s in data}
        if name != point["first"]:
            continue
        info = dict(cell=a, round=b, first=name)
        for k, m in pair.items():
            info.update(
                {k + "_" + key: value for key, value in m.items() if key != "gates"}
            )
            info.update({k + "_" + key: value for key, value in m["gates"].items()})
            q = evidence[k, a, b]
            info.update(
                {
                    k + "_" + key: value
                    for key, value in q.items()
                    if key not in ("first", "run")
                }
            )
        if "publish_ms" in sample:
            info["improvement"] = (
                1 - pair["reuse"]["publish_ms"] / pair["python"]["publish_ms"]
            )
        report.append(info)
        if b:
            pairs.append(dict(cell=a, round=b, **pair))
    save_table(dest / "pairs.csv", report)
    if spec["scope"] == "formal":
        choice, metrics = decide(pairs, spec["eligibility"])
        save_table(dest / "medians.csv", metrics)
        (dest / "decision.json").write_text(
            json.dumps(choice, indent=2, allow_nan=False) + "\n"
        )
        return choice


def review_public(folder):
    """Repeat the arithmetic using only the two public CAP-008 exports."""
    from .batch import schedule

    build = json.loads((folder / "python" / "build.json").read_bytes())
    spec = schedule(build["repeat"])
    evidence = {}
    records = review.rows(folder, "pairs")
    events = iter(order(spec))
    for item, row in zip(spec["trials"], records, strict=True):
        key = (item["id"], item["round"])
        first = row["first"]
        require(
            (row["cell"], int(row["round"])) == key and first == next(events)[0],
            "shifted comparison",
        )
        second = next(events)[0]
        for policy in (first, second):
            point = dict(first=first, run=row[policy + "_run"])
            for operation in ("window", "stop"):
                if operation == "window" and item["offset"] is None:
                    continue
                prefix = operation + "_"
                for name in ("validated_rows", "reused_rows"):
                    point[prefix + name] = int(row[policy + "_" + prefix + name])
                valid, reused = (
                    point[prefix + "validated_rows"],
                    point[prefix + "reused_rows"],
                )
                require(
                    valid + reused == 112643
                    and valid > 0
                    and reused >= 0
                    and (policy == "reuse") == bool(reused),
                    "inconsistent implementation counts",
                )
            evidence[policy, *key] = point
    with TemporaryDirectory() as tmp:
        out = Path(tmp)
        decision = summarize(folder, spec, evidence, output=out)
        for file in out.iterdir():
            require(
                file.read_bytes() == (folder / file.name).read_bytes(),
                "different " + file.name,
            )
        return decision


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    print(json.dumps(review_public(parser.parse_args().folder), indent=2))
