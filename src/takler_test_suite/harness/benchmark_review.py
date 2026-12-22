"""Reproduce repeat bounds, paired costs and decisions without the benchmark driver."""

import argparse
from collections import Counter, defaultdict
import json
from pathlib import Path
from statistics import median

from .benchmark_evidence import check_csv, observations, pinned
from .monitoring.evidence import compare, require

SCOPE = ("extra", "transport", "cache", "operation", "group")
COMPARISONS = {
    "s6-python": ("P01", "s6-combined"),
    "s6-standalone": ("P01", "s6-combined"),
    "s5-python": ("P02", "s6-python"),
    "s5-go": ("P02", "s6-go"),
}
COMMANDS = {
    "pure": ("s5-pure", "s6-pure"),
    "receiver": ("s5-standalone", "s6-combined"),
    "full": ("s5-full", "s6-combined"),
    "service": ("s5-core", "s6-combined"),
    "workflow": ("s5-server", "s6-server"),
}


def index(rows, phase):
    groups = defaultdict(dict)
    samples = set()
    for r in rows:
        n = r["trial"]
        key = (r["role"], r["side"], *(r[k] for k in SCOPE))
        require(
            type(n) is int
            and n in range(5)
            and r["warmup"] is (n == 0)
            and r["phase"] == phase
            and r["valid"] is True,
            "Mixed rounds",
        )
        require(
            n not in groups[key] and r["sample"] not in samples, "Duplicate measurement"
        )
        groups[key][n] = r
        samples.add(r["sample"])
    require(
        groups and all(set(g) == set(range(5)) for g in groups.values()),
        "Missing round",
    )
    return groups


def peers(key, phase):
    role, side, _, _, _, operation, group = key
    if group == "summary":
        if phase == "control":
            require(
                side in ("a", "b") and role in {"s5-python", "s5-standalone", "s5-go"},
                "Wrong reference receiver",
            )
            if side == "a":
                yield "control", role, "b"
        else:
            require(
                side == "" and role in {*COMPARISONS, "s6-combined", "s6-go"},
                "Wrong query group",
            )
            if role in COMPARISONS:
                yield *COMPARISONS[role], ""
    else:
        old, new = COMMANDS[group]
        if phase == "control":
            new = old
        require((role, side) in {(old, "a"), (new, "b")}, "Wrong command installation")
        if side == "a":
            case = (
                "P04" if operation in {"init", "meter", "complete", "reject"} else "P03"
            )
            yield ("control" if phase == "control" else case), new, "b"


def match(data, phase, targets=None):
    for key, trials in data.items():
        role, _, *scope = key
        metrics = ["wall_ns", "cpu_ns", "rss_kib"]
        if scope[-1] == "summary":
            metrics.extend(["first_ns", "service_ns"])
            if scope[2] == "fresh":
                metrics.append("build_ns")
        for case, other, side in peers(key, phase):
            for metric in metrics:
                group = (case, role, other, metric, *scope)
                if targets is not None and group not in targets:
                    continue
                require((other, side, *scope) in data, "Missing comparison")
                peer = data[other, side, *scope]
                for n in range(1, 5):
                    a, b = trials[n], peer[n]
                    before, after = a[metric], b[metric]
                    require(
                        type(before) is type(after) is int and min(before, after) > 0,
                        "Nonpositive measurement",
                    )
                    yield dict(
                        case=case,
                        baseline=role,
                        candidate=other,
                        metric=metric,
                        **dict(zip(SCOPE, scope, strict=True)),
                        trial=n,
                        before_id=a["sample"],
                        after_id=b["sample"],
                        before=before,
                        after=after,
                        saving=before - after,
                    )


def bucket(row):
    return (
        row["case"],
        row["baseline"],
        row["candidate"],
        row["metric"],
        *(row[k] for k in SCOPE),
    )


def bound_key(row):
    role = row["baseline"]
    if row["case"] == "P01":
        role = "s5-" + role.removeprefix("s6-")
    return json.dumps(
        [role, row["metric"], *(row[k] for k in SCOPE)], separators=(",", ":")
    )


def regroup(pairs):
    grouped = defaultdict(dict)
    for p in pairs:
        trials = grouped[bucket(p)]
        require(p["trial"] not in trials, "Repeated pair")
        trials[p["trial"]] = p
    for trials in grouped.values():
        require(trials.keys() == {1, 2, 3, 4}, "Missing formal pair")
        yield list(trials.values())


def decisions(pairs, bounds):
    for rows in regroup(pairs):
        first = rows[0]
        bound = bounds[bound_key(first)]
        diff = [r["saving"] for r in rows]
        change = median(diff)
        faster = sum(d > 0 for d in diff)
        slower = sum(d < 0 for d in diff)
        decision = "unconfirmed"
        if faster >= 3 and change > bound:
            decision = "lower"
        if slower >= 3 and -change > bound:
            decision = "higher"
        yield dict(
            **{
                k: first[k] for k in ("case", "baseline", "candidate", "metric", *SCOPE)
            },
            before=median(r["before"] for r in rows),
            after=median(r["after"] for r in rows),
            median_saving=change,
            minimum=min(diff),
            maximum=max(diff),
            median_percent=median(100 * r["saving"] / r["before"] for r in rows),
            faster=faster,
            slower=slower,
            repeat_bound=bound,
            decision=decision,
        )


def repeat_order(main, rows, targets):
    """Repeat both reads of each implicated server, in reverse order per round."""
    selected = {
        (role, shape, wire)
        for _, left, right, _, shape, wire, *_ in targets
        for role in (left, right)
    }
    expected = []
    for n in range(5):
        for r in reversed(main):
            if (
                r["trial"] == n
                and r["cache"] == "fresh"
                and (r["role"], r["extra"], r["transport"]) in selected
            ):
                expected.extend("r" + r["sample"][1:-1] + str(step) for step in (0, 1))
    require([r["sample"] for r in rows] == expected, "Wrong repeat order or selection")


def verify_comparison(tables, phase, rows, bounds, targets=None):
    data = index(rows, phase)
    costs = list(match(data, phase, targets))
    if phase == "control":
        actual = {
            bound_key(group[0]): max(abs(r["saving"]) for r in group)
            for group in regroup(costs)
        }
        compare(actual, bounds, "repeat bounds")
        require(len(actual) == 201 and len(costs) == 804, "Incomplete reference")
        summary = []
    else:
        summary = list(decisions(costs, bounds))
        if targets is None:
            require(len(summary) == 245, "Incomplete comparison")
        else:
            require({bucket(row) for row in summary} == targets, "Incomplete repeat")
        check_csv(
            tables / ("summary.csv" if phase == "measure" else "repeat-summary.csv"),
            summary,
        )
    check_csv(tables / f"{phase}-pairs.csv", costs)
    return summary, dict(
        pairs=len(costs), decisions=Counter(row["decision"] for row in summary)
    )


def review(root, tables, ref, bounds):
    seen = set()
    targets = None
    main = []
    result = {}
    for phase in ("control", "measure", "repeat"):
        rows, resources = observations(root, tables, ref, phase, seen)
        if phase == "repeat":
            repeat_order(main, rows, targets)
        summary, stats = verify_comparison(tables, phase, rows, bounds, targets)
        if phase == "measure":
            main = rows
            targets = {bucket(row) for row in summary if row["decision"] == "higher"}
            require(
                targets and all(k[-1] == "summary" for k in targets),
                "Wrong repeat selection",
            )
        reads = [r for r in rows if r["operation"] == "show"]
        result[phase] = dict(
            **stats,
            resources=resources,
            queries=len(reads),
            processes=len(rows) - len(reads),
            warmup=sum(r["warmup"] for r in rows),
            fallback_pages=sum(r["fallback_pages"] for r in reads),
            pages=sum(r["pages"] for r in reads),
            expected_rejections=sum(r["operation"] == "reject" for r in rows),
        )
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("runs-dir", "tables", "reference", "bounds"):
        parser.add_argument("--" + name, type=Path, required=True)
    parser.add_argument("--digest", required=True)
    args = parser.parse_args()
    ref = pinned(args.reference, args.digest)
    bounds = pinned(args.bounds, ref["bounds"])
    result = review(args.runs_dir, args.tables, ref, bounds)
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
