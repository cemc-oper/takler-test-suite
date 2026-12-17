"""CAP-006 thresholds, per-input delays and predeclared resource groups."""

from collections import defaultdict

from ..replay.samples import WRITE
from .audit import distribution, require
from .evidence import need

LIMITS = dict(
    authorization_p95=1000,
    within_second=456,
    child_p95=500,
    rpc_p99=1000,
    drain_ms=30_000,
    pending=128,
    running=16,
)


def latency_rows(data, rows):
    start = data["service"]["start"]["ns"]
    plan = data["plan"]
    sources = {op["id"]: op for op in data["operations"] if "id" in op}
    for row in rows:
        item = plan["rows"][row["id"]]
        op = sources.get(item.get("actor", row["id"]))
        result = {
            k: row[k]
            for k in (
                "id",
                "execution",
                "kind",
                "position",
                "outcome",
                "order",
                "cross_flow",
                "observed_phase_ms",
                "latency_ms",
                "tick_ms",
                "time_only",
                "capacity_wait_ms",
                "other_wait_ms",
                "queue_ms",
                "submit_ms",
                "limit_wait_ms",
                "after_limit_ms",
                "withdrawn_ms",
            )
            if k in row
        }
        if op:
            result.update(
                planned_ms=(op["planned"] - start) / 1e6,
                late_ms=(op["sent"] - op["planned"]) / 1e6,
                rpc_ms=(op["ack"] - op["sent"]) / 1e6,
                response_ms=(op["ack"] - op["planned"]) / 1e6,
            )
        if plan["window"] in ("mixed", "chain"):
            observed = row["observed_phase_ms"]
            need(observed is not None and observed >= 0, "missing preceding tick")
            result.update(
                planned_phase=item["offset_ns"] // 10**9 % 10,
                phase=min(9, int(observed // 1000)),
                phase_offset_ms=observed - (item["offset_ns"] % 10**10) / 1e6,
            )
        for key in (
            "ready",
            "applied",
            "notified",
            "picked",
            "checked",
            "authorized",
            "submitted",
            "waiting",
            "retry",
            "reserved",
            "enqueued",
            "spawned",
            "accepted",
            "exited",
            "slot_free",
            "init",
            "complete",
            "tick",
            "due",
            "limit_free",
        ):
            if row.get(key) is not None:
                result[key + "_offset_ms"] = (row[key] - start) / 1e6
        for a, b, label in (
            ("applied", "notified", "notify_ms"),
            ("notified", "picked", "merge_ms"),
            ("ready", "checked", "first_check_ms"),
            ("checked", "authorized", "after_check_ms"),
            ("authorized", "accepted", "accept_ms"),
            ("accepted", "init", "init_ms"),
            ("due", "tick", "tick_delay_ms"),
            ("tick", "authorized", "after_tick_ms"),
        ):
            if row.get(a) is not None and row.get(b) is not None:
                result[label] = (row[b] - row[a]) / 1e6
        if row.get("picked") is not None:
            result["checked_before_pick"] = row["checked"] < row["picked"]
        yield result


def groups(rows):
    by = defaultdict(list)
    for row in rows:
        by["all"].append(row)
        for key in (
            "kind",
            "position",
            "phase",
            "planned_phase",
            "cross_flow",
            "time_only",
            "outcome",
        ):
            if key in row:
                by[f"{key}={row[key]}"].append(row)
    for group, items in sorted(by.items()):
        worst = max(items, key=lambda r: r["latency_ms"])
        yield dict(
            group=group,
            **distribution(r["latency_ms"] for r in items),
            within_second=sum(r["latency_ms"] <= 1000 for r in items),
            worst_id=worst["id"],
            worst_execution=worst.get("execution", 0),
        )


def performance(window, rows):
    if window in ("chain", "mixed"):
        need(
            len(rows) == 480 and {r["phase"] for r in rows} == set(range(10)),
            "missing phase or chain",
        )
        values = [r["latency_ms"] for r in rows]
        return (
            distribution(values)["p95"] <= LIMITS["authorization_p95"]
            and sum(v <= 1000 for v in values) >= LIMITS["within_second"]
        )
    if window == "clock":
        pure = [r for r in rows if r["time_only"]]
        need(len(pure) == len(rows) - 60 == 60, "missing time group")
        require(
            all(r["tick_ms"] >= 0 and r["latency_ms"] >= 0 for r in rows),
            "clock",
            "early minute",
        )
        return (
            distribution(r["latency_ms"] for r in pure)["p95"]
            <= LIMITS["authorization_p95"]
        )
    return True


def backlog(rows, deadline):
    """Last reply from the cohort due by the end of the one-second burst."""
    cohort = [r for r in rows if r["planned"] < deadline]
    return dict(
        outstanding=sum(r["ack"] > deadline for r in cohort),
        drain_ms=max(0, max(r["ack"] for r in cohort) - deadline) / 1e6,
    )


def responses(data):
    """Check high-rate child reports separately as well as the complete child mix."""
    channels = defaultdict(list)
    plan = data["plan"]
    zero = data["service"]["start"]["ns"]
    for op in data["operations"]:
        kind = plan["rows"][op["id"]]["kind"]
        channels["source_" + kind].append(op)
        if kind != "force":
            channels["children"].append(op)
    next_due = {r["path"]: r["accepted"] for r in data["receipts"]}
    for op in data["reports"]:
        need(op["planned"] == next_due[op["path"]] <= op["sent"], "callback plan")
        next_due[op["path"]] = op["ack"]
        channels["executor_" + op["kind"]].append(op)
        channels["children"].append(op)
    for op in data["traffic"]:
        channels[op["kind"]].append(op)
        if op["kind"] == "meter":
            channels["children"].append(op)
    required = dict(children=1521, meter=201, ping=600, query=600, **{WRITE: 231})
    need(
        all(len(channels[k]) == n for k, n in required.items()),
        "missing high-rate lane",
    )
    peak = zero + plan["load"]["at_ns"]
    end = peak + plan["load"]["width_ns"]
    results = []
    ok = True
    for name, items in sorted(channels.items()):
        result = dict(
            channel=name,
            **distribution((r["ack"] - r["planned"]) / 1e6 for r in items),
            **backlog(items, end),
            in_peak=sum(peak <= r["sent"] < end for r in items),
            worst_index=max(
                range(len(items)), key=lambda i: items[i]["ack"] - items[i]["planned"]
            ),
        )
        for label, a, b in (("late", "planned", "sent"), ("rpc", "sent", "ack")):
            values = distribution((r[b] - r[a]) / 1e6 for r in items)
            result.update({label + "_" + k: v for k, v in values.items() if k != "n"})
        if name in required:
            ok &= result["p99"] <= LIMITS["rpc_p99"]
            if name not in ("ping", "query"):
                ok &= result["p95"] <= LIMITS["child_p95"]
        if name in ("meter", WRITE):
            need(result["in_peak"] == required[name], "spread-out burst")
        ok &= result["drain_ms"] <= LIMITS["drain_ms"]
        results.append(result)
    return ok, results


def shell_capacity(data, rows, counts):
    spec = data["plan"]["burst"]
    samples = data["service"]["samples"]
    checkpoints = data["barriers"]
    small = [r for r in rows if r["position"] == "small"]
    large = [r for r in rows if r["position"] == "large"]
    result = dict(
        size=spec["size"],
        slow=spec["slow"],
        waiting=counts["waiting"],
        retry=counts["retry"],
        first_id=min(large, key=lambda r: r["order"])["id"],
        last_id=max(large, key=lambda r: r["order"])["id"],
        peak_pending=max(e[5] for e in samples if e[1] == "reserved"),
        peak_running=max(e[5] for e in samples if e[1] == "spawned"),
        max_cached=counts["max_cached"],
        overflows=counts["overflows"],
        overflow_checks=counts["overflow_checks"],
        recovery_ms=(checkpoints["drained"]["ns"] - checkpoints["open"]) / 1e6,
        non_shell_ms=rows[-1]["latency_ms"],
    )
    for i, r in enumerate(small, 1):
        result["small_rank_" + str(i)] = r["order"] + 1
        result["small_ms_" + str(i)] = r["latency_ms"]
    for field in ("capacity_wait_ms", "other_wait_ms", "queue_ms", "submit_ms"):
        values = distribution(r[field] for r in large)
        result.update({field + "_" + k: v for k, v in values.items() if k != "n"})
    return result
