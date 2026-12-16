"""Export selected CAP-005 batch metrics to CSV without copying private evidence."""

import argparse
import csv
import re
import sys
from collections import Counter
from pathlib import Path

from .report import read

PLAN_KEYS = ("level", "window", "variant", "round", "warmup")
OUTCOMES = (
    "ok",
    "unsent",
    "rejected",
    "timeout",
    "unknown",
    "invalid_reply",
    "pending",
)


def collected(roots):
    """Check each completed summary against its frozen plan before combining rows."""
    seen = set()
    baseline = None
    for root in roots:
        plan = read(root, "plan.json")
        batch = read(root, "summary.json")
        trials = batch.get("trials", [])
        if (
            not trials
            or batch.get("complete") is not True
            or len(trials) != batch.get("planned")
            or len(trials) != len(plan.get("trials", []))
        ):
            raise ValueError("Expected a complete CAP-005 batch")
        machine = plan["environment"]
        signature = (
            plan["inputs"],
            {k: v for k, v in machine.items() if k != "logging_backend"},
        )
        if baseline is not None and baseline != signature:
            raise ValueError("Use separate tables for different inputs or environments")
        baseline = signature
        for expected, row in zip(plan["trials"], trials, strict=True):
            if (
                expected != {key: row[key] for key in PLAN_KEYS}
                or row["inputs"] != plan["inputs"]
                or row["versions"]["logging_backend"] != machine["logging_backend"]
                or any(machine.get(k) != v for k, v in row["versions"].items())
                or row["warmup"] != (row["round"] == 0)
            ):
                raise ValueError("Trial differs from the frozen plan")
            run = row["run"]
            if not re.fullmatch(r"cap-005-[a-z0-9_]+", run) or run in seen:
                raise ValueError("Invalid or duplicate CAP-005 run ID")
            seen.add(run)
            yield row


def identity(row):
    return dict(
        run=row["run"],
        backend=row["versions"]["logging_backend"]["name"],
        **{k: row[k] for k in PLAN_KEYS},
    )


def trials(row):
    differences = Counter(d["stage"] for d in row["differences"])
    resources = row["resources"]
    balance = row["balance"] or {}
    force = row["force"] or {}
    timeouts = force.get("by_outcome", {}).get("timeout", {})
    matched = row.get("matched")
    peak = row["peak"] or {}
    requeue = row.get("requeue", {})
    save = row.get("checkpoint", {})
    yield dict(
        **identity(row),
        result=row["result"],
        performance=row["performance"]["status"],
        observation=row["observation"],
        operation_diffs=differences["operation"],
        state_diffs=differences["public_state"],
        affected_ids=len(row["difference_ids"]),
        server_clean=row["cleanup"]["server"],
        replay_clean=row["cleanup"]["replay"],
        ping_clean=row["cleanup"].get("ping"),
        uncovered_labels=(row["uncovered"] or {}).get("label"),
        retries=(row["summary"] or {}).get("retries", {}).get("planned"),
        **{
            k: balance.get(k)
            for k in ("incoming", "new", "complete", "outgoing", "distinct_attempts")
        },
        **{
            f"matched_{k}": matched.get(k, 0) if matched is not None else None
            for k in ("init", "done", "event", "meter", "force", "alter_add_variable")
        },
        peak_sent=peak.get("sent_in_second"),
        peak_finished=peak.get("finished_in_second"),
        requeue_offset_ms=requeue.get("start_relative_to_peak_ms"),
        requeue_duration_ms=requeue.get("duration_ms"),
        checkpoint_version=save.get("version"),
        save_duration_ms=save.get("duration_ms"),
        timeout_set=timeouts.get("set", 0) if force else None,
        timeout_clear=timeouts.get("clear", 0) if force else None,
        timeout_missing=timeouts.get("missing", 0) if force else None,
        drain_s=(row["timing"] or {}).get("drain_s"),
        elapsed_s=(row["timing"] or {}).get("elapsed_s"),
        peak_rss_bytes=resources.get("peak_rss_bytes"),
        max_gap_s=resources.get("max_gap_s"),
    )


def latency(row):
    summary = row["summary"] or {}
    samples = dict(summary.get("channels", {}))
    if row.get("ping"):
        samples["ping"] = row["ping"]
        samples["ping_peak"] = row["ping"].get("peak")
    samples["child_peak"] = row["peak"]
    for group, stats in row.get("checkpoint", {}).get("groups", {}).items():
        samples[f"save_{group}"] = stats
    samples["retries"] = summary.get("retries")
    reads = (row["reads"] or {}).get("traffic_by_kind", {})
    for channel, stats in samples.items():
        if not stats or not stats.get("planned"):
            continue
        counts = stats["outcomes"]
        if (
            set(counts).difference(OUTCOMES)
            or any(type(n) is not int or n < 0 for n in counts.values())
            or sum(counts.values()) != stats["planned"]
            or stats["sent"] + counts.get("unsent", 0) != stats["planned"]
        ):
            raise ValueError("Unexpected replay outcome counts")
        traffic = reads.get(channel, {})
        yield dict(
            **identity(row),
            channel=channel,
            planned=stats["planned"],
            sent=stats["sent"],
            **{k: counts.get(k, 0) for k in OUTCOMES},
            over_one_second=stats["over_one_second"],
            **{k: traffic.get(k) for k in ("rpc_calls", "reply_bytes", "resets")},
            read_retries=traffic.get("retries"),
            **{
                f"{metric}_{q}": stats[metric].get(q)
                for metric in (
                    "before_send_ms",
                    "after_send_ms",
                    "total_ms",
                    "service_ms",
                )
                for q in ("n", "p50", "p95", "p99", "max")
            },
        )


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("batch", type=Path, nargs="+")
    parser.add_argument("--table", choices=("trials", "latency"), required=True)
    args = parser.parse_args(argv)
    table = trials if args.table == "trials" else latency
    try:
        rows = [r for t in collected(args.batch) for r in table(t)]
        if not rows:
            raise ValueError("No observations for this table")
        for row in rows:
            for value in row.values():
                if value is None or isinstance(value, (int, float)):
                    continue
                if not isinstance(value, str) or not re.fullmatch(
                    r"[a-zA-Z][a-zA-Z0-9_-]*", value
                ):
                    raise ValueError("Unexpected text in CAP-005 table")
    except (ValueError, KeyError, TypeError, OSError) as error:
        parser.error(str(error))
    writer = csv.DictWriter(sys.stdout, fieldnames=list(rows[0]), lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)


if __name__ == "__main__":
    main()
