"""Join CAP-005 exports by measured round, never by file order or run ID alone."""

import argparse
import csv
import re
import sys
from collections import defaultdict
from decimal import Decimal, InvalidOperation
from pathlib import Path

from .export import OUTCOMES
from .report import goals_ms

KEY = ("backend", "level", "window", "variant", "round")
TRIAL_METRICS = (
    "operation_diffs",
    "state_diffs",
    "retries",
    "matched_force",
    "timeout_set",
    "timeout_clear",
    "timeout_missing",
    "peak_sent",
    "peak_finished",
    "requeue_offset_ms",
    "requeue_duration_ms",
    "checkpoint_version",
    "save_duration_ms",
    "drain_s",
)
CHANNEL_METRICS = (
    "planned",
    "sent",
    *OUTCOMES,
    "over_one_second",
    "total_ms_n",
    "total_ms_p50",
    "total_ms_p95",
    "total_ms_p99",
    "total_ms_max",
    "rpc_calls",
    "reply_bytes",
    "resets",
    "read_retries",
)


def records(path):
    with path.open(newline="", encoding="utf-8") as source:
        reader = csv.DictReader(source, strict=True)
        fields = reader.fieldnames or []
        if not fields or len(set(fields)) != len(fields):
            raise ValueError("Missing or duplicate CSV fields")
        for row in reader:
            if None in row or None in row.values():
                raise ValueError("Malformed CSV record")
            if not re.fullmatch(r"cap-005-[a-z0-9_]+", row["run"]):
                raise ValueError("Invalid CAP-005 run ID")
            for name in (*KEY[:-1], "channel", "result", "performance"):
                if name in row and not re.fullmatch(
                    r"[a-zA-Z][a-zA-Z0-9_-]*", row[name]
                ):
                    raise ValueError("Invalid CAP-005 label")
            if row["round"] not in ("0", "1", "2", "3") or row["warmup"] != str(
                row["round"] == "0"
            ):
                raise ValueError("Invalid CAP-005 round")
            yield tuple(row[k] for k in KEY), row


def verify_counts(row):
    counts = {k: int(row[k]) for k in ("planned", "sent", *OUTCOMES, "total_ms_n")}
    if (
        min(counts.values()) < 0
        or not counts["planned"]
        or sum(counts[k] for k in OUTCOMES) != counts["planned"]
        or counts["sent"] + counts["unsent"] != counts["planned"]
        or not counts["ok"] <= counts["total_ms_n"] <= counts["sent"]
    ):
        raise ValueError("Inconsistent CAP-005 sample counts")
    times = [row["total_ms_" + q] for q in ("p50", "p95", "p99", "max")]
    if counts["total_ms_n"]:
        values = [number(v) for v in times]
        if values != sorted(values) or values[0] < 0:
            raise ValueError("Invalid CAP-005 quantiles")
    elif any(times):
        raise ValueError("Unexpected latency without observations")


def load_tables(root):
    trials = {}
    runs = {}
    rounds = defaultdict(set)
    channels = defaultdict(dict)
    for key, row in records(root / "trials.csv"):
        if key in trials or row["run"] in runs:
            raise ValueError("Duplicate configuration or trial ID")
        trials[key] = row
        runs[row["run"]] = key
        rounds[key[:-1]].add(key[-1])
    if not rounds or any(v != {"0", "1", "2", "3"} for v in rounds.values()):
        raise ValueError(
            "Expected one warmup and three measured rounds per configuration"
        )
    for key, row in records(root / "latency.csv"):
        name = row["channel"]
        if runs.get(row["run"]) != key or name in channels[key]:
            raise ValueError("Unmatched or duplicate channel")
        verify_counts(row)
        channels[key][name] = row
    for key, trial in trials.items():
        samples = channels[key]
        required = set(goals_ms(trial["window"]))
        if trial["window"] == "eps-force":
            required.add("force")
        if trial["variant"] != "base":
            required.add(trial["variant"])
        if required - samples.keys():
            raise ValueError("Missing CAP-005 channels")
        if trial["performance"] not in ("met", "missed", "unverified"):
            raise ValueError("Invalid performance status")
        if trial["performance"] != "unverified":
            statuses = {target(trial, v) for v in samples.values()}
            expected = "missed" if "missed" in statuses else "met"
            if (
                "unverified" in statuses
                or trial["result"] != "passed"
                or any(s["ok"] != s["planned"] for s in samples.values())
                or expected != trial["performance"]
            ):
                raise ValueError("Inconsistent CAP-005 performance status")
    return {k: (t, channels[k]) for k, t in trials.items() if t["round"] != "0"}


def target(trial, sample):
    limits = goals_ms(trial["window"]).get(sample["channel"])
    if not limits:
        return "no_goal"
    if trial["performance"] == "unverified" or sample["ok"] != sample["planned"]:
        return "unverified"
    if any(number(sample["total_ms_" + q]) > limit for q, limit in limits.items()):
        return "missed"
    return "met"


def number(value):
    if not re.fullmatch(r"-?\d+(?:\.\d+)?(?:[eE][+-]?\d{1,3})?", value):
        raise ValueError("Invalid CAP-005 measurement")
    return Decimal(value)


def changes(before, after, metrics):
    result = {}
    for name in metrics:
        a = number(before[name]) if before[name] else None
        b = number(after[name]) if after[name] else None
        result["before_" + name] = a
        result["after_" + name] = b
        result["delta_" + name] = b - a if a is not None and b is not None else None
    return result


def compare(before, after, table):
    """Pair each candidate with the same configuration or its ordinary control."""
    paired = table == "pairs"
    if not paired and before.keys() != after.keys():
        raise ValueError("Different CAP-005 configurations")
    for key, (right, new) in after.items():
        if paired and right["variant"] == "base":
            continue
        base = (*key[:3], "base", key[-1]) if paired else key
        left, old = before[base]
        common = dict(
            **dict(zip(KEY, key, strict=True)),
            before_run=left["run"],
            after_run=right["run"],
            before_result=left["result"],
            after_result=right["result"],
            before_performance=left["performance"],
            after_performance=right["performance"],
        )
        if old.keys() - new.keys() or (not paired and new.keys() - old.keys()):
            raise ValueError("Different CAP-005 channel sets")
        for name, a in old.items():
            b = new[name]
            if (
                a["planned"] != b["planned"]
                and not name.startswith("save_")
                and name != "retries"
            ):
                raise ValueError("Different scheduled sample counts")
            if table == "trials":
                continue
            yield dict(
                **common,
                channel=name,
                before_target=target(left, a),
                after_target=target(right, b),
                **changes(a, b, CHANNEL_METRICS),
            )
        if table == "trials":
            yield dict(**common, **changes(left, right, TRIAL_METRICS))


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--table", required=True, choices=("trials", "latency", "pairs")
    )
    parser.add_argument("before", type=Path)
    parser.add_argument("after", type=Path, nargs="?")
    args = parser.parse_args(argv)
    if (args.table == "pairs") != (args.after is None):
        parser.error(
            "Use one directory for pairs and two for cross-version comparisons"
        )
    try:
        before = load_tables(args.before)
        after = before if args.after is None else load_tables(args.after)
        rows = list(compare(before, after, args.table))
        if not rows:
            raise ValueError("No measured comparisons")
    except (KeyError, ValueError, OSError, csv.Error, InvalidOperation) as error:
        parser.error(str(error))
    writer = csv.DictWriter(sys.stdout, fieldnames=list(rows[0]), lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)


if __name__ == "__main__":
    main()
