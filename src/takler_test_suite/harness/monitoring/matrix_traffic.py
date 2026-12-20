"""Reconstruct the frozen traffic independently from each run's original records."""

from collections import defaultdict
import json
from math import isfinite

from ...replay import audit as replay
from ...replay.driver import operations, read_operations
from ...replay.ledger import Ledger
from ...replay.samples import WRITE
from ...schedule import audit, evidence, metrics
from ...schedule.fault_audit import outcomes
from .evidence import compare, require
from .qualification import CONFIG


def read(root, name):
    return json.loads((root / (name + ".json")).read_bytes())


def series(values, *, planned=None):
    values = list(values)
    n = len(values)
    require(
        all(type(v) in (float, int) and isfinite(v) and v >= 0 for v in values),
        "invalid duration",
    )
    require(n and (planned is None or n == planned), "missing measurement")
    return dict(
        planned=n if planned is None else planned,
        actual=n,
        succeeded=n,
        failed=0,
        missing=0,
        **audit.distribution(values),
        worst=values.index(max(values)),
    )


def lane(rows, expected):
    """Keep the raw order and include delayed dispatch in each total."""
    require(len(rows) == expected, "missing service request")
    for row in rows:
        require(
            row["planned"] <= row["sent"] <= row["ack"] and not row["flag"],
            "failed service request",
        )
    result = series(((r["ack"] - r["planned"]) / 1e6 for r in rows), planned=expected)
    result.update(
        late=series((r["sent"] - r["planned"]) / 1e6 for r in rows),
        rpc=series((r["ack"] - r["sent"]) / 1e6 for r in rows),
    )
    if expected < 100:
        result["over_one_second"] = [
            i for i, r in enumerate(rows) if r["ack"] - r["planned"] > 10**9
        ]
    return result


def plan_eps(plan, ledger):
    """Build new empty lanes from frozen input and match IDs including unsent ones."""
    require(not ledger["retries"], "unexpected retry")
    expected = Ledger(operations(plan) + read_operations(plan), ledger["zero"])
    require(
        len(expected.rows) == len(ledger["operations"]), "missing scheduled operation"
    )
    for template, row in zip(expected.rows.values(), ledger["operations"], strict=True):
        require(
            all(
                row[k] == v
                for k, v in template.items()
                if v is not None and k != "outcome"
            ),
            "operation or absolute time changed",
        )
        require(
            template["actor"] == row["actor"] and row["outcome"] == "ok",
            "wrong operation",
        )
        require(
            row["due"]
            <= row.get("dispatch", row["sent"])
            <= row["sent"]
            <= row["finished"],
            "response clock",
        )
        receipt = row["receipt"]
        require(
            receipt["flag"] == 0 and not receipt.get("retries"), "non-success response"
        )
        if row["kind"] == WRITE:
            require(
                row["sent"]
                <= receipt["service_started"]
                <= receipt["service_finished"]
                <= row["finished"],
                "write clock",
            )
        else:
            calls = receipt["rpcs"]
            require(
                len(calls) == receipt["rpc_calls"] > 0
                and calls[0]["start_ns"] / 1e9 == row["sent"]
                and all(
                    c["code"] == "OK"
                    and row["sent"]
                    <= c["start_ns"] / 1e9
                    <= c["end_ns"] / 1e9
                    <= row["finished"]
                    for c in calls
                )
                and sum(c["reply_bytes"] for c in calls) == receipt["reply_bytes"] > 0,
                "incomplete read evidence",
            )
        expected.rows[row["id"]] = row
    compare(expected.summary(), ledger["summary"], "EPS/summary")
    return expected


def eps(root, ready, plan, zero):
    prepared = read(root, "preparation")
    require(
        prepared["service"] == ready
        and not prepared["receipts"]
        and not prepared["fault"]
        and not prepared["retired"],
        "EPS preparation",
    )
    ledger = plan_eps(plan, read(root, "operations"))
    require(round(ledger.zero * 1e9) == zero, "EPS zero changed")
    observed = read(root, "observed")
    replayed = replay.audit_operations(plan, ledger, ready["paths"], {})
    replay.audit_reads(plan, ledger, replayed)
    replay.audit_state(plan, ready, {}, observed, replayed)
    original = read(root, "reconciliation")
    # CAP-005 accumulates Counters. The evidence stores JSON objects.
    replayed["reads"]["traffic_by_kind"] = {
        k: dict(v) for k, v in replayed["reads"]["traffic_by_kind"].items()
    }
    for k, v in replayed.items():
        compare(v, original[k], "EPS/" + k)
    require(
        not replayed["differences"]
        and replayed["matched"] == {WRITE: 287}
        and replayed["reads"]["planned"] == replayed["reads"]["succeeded"] == 2556
        and observed["nodes"] == ready["nodes"] + 1
        and original["observation"] == "complete"
        and original["summary"] == ledger.summary()
        and original["timing"]["clock"] == CONFIG["clock"]
        and original["timing"]["elapsed_s"] >= plan["seconds"],
        "EPS mismatch",
    )
    requests = defaultdict(list)
    for row in ledger.rows.values():
        receipt = row["receipt"]
        if row["kind"] == "query":
            require(
                receipt["path"] == ready["paths"][plan["meter_paths"][0]]
                and receipt["meter"] == 0,
                "wrong EPS point",
            )
        if row["kind"] in ("sync", "sync_full"):
            require(receipt["nodes"] == observed["nodes"], "incomplete EPS view")
        item = dict(
            flag=receipt["flag"],
            **{
                name: round(row[field] * 1e9)
                for name, field in (
                    ("planned", "due"),
                    ("sent", "sent"),
                    ("ack", "finished"),
                )
            },
        )
        requests[row["kind"]].append(item)
        if row["offset"] == 4:
            require(item["planned"] == zero + 4 * 10**9, "offset four")
            requests["four_" + row["kind"]].append(item)
    expected = {
        WRITE: 287,
        "query": 2509,
        "news": 10,
        "sync": 35,
        "sync_full": 2,
        "four_query": 65,
        "four_sync_full": 1,
    }
    require(set(requests) == set(expected), "EPS missing channel")
    channels = {k: lane(requests[k], v) for k, v in expected.items()}
    drain = max(
        0.0,
        max(q["ack"] for items in requests.values() for q in items) / 1e9
        - ledger.zero
        - plan["seconds"],
    )
    return dict(
        channels=channels,
        seconds=original["timing"]["elapsed_s"],
        drain_ms=drain * 1000,
        reads=replayed["reads"]["succeeded"],
        calls=replayed["reads"]["rpc_calls"],
        reply_bytes=replayed["reads"]["reply_bytes"],
        performance=channels["query"]["p99"] <= 1000
        and channels[WRITE]["p95"] <= 500
        and channels[WRITE]["p99"] <= 1000
        and drain <= CONFIG["seconds"]["drain"],
    )


def scheduled_channels(data):
    plan = data["plan"]
    rows = defaultdict(list)
    for op in data["operations"]:
        kind = plan["rows"][op["id"]]["kind"]
        rows["source_" + kind].append(op)
        if kind != "force":
            rows["children"].append(op)
    next_due = {r["path"]: r["accepted"] for r in data["receipts"]}
    for op in data["reports"]:
        require(op["planned"] == next_due[op["path"]], "executor schedule changed")
        next_due[op["path"]] = op["ack"]
        rows["executor_" + op["kind"]].append(op)
        rows["children"].append(op)
    for op in data["traffic"]:
        rows[op["kind"]].append(op)
        if op["kind"] == "meter":
            rows["children"].append(op)
    expected = {"source_" + k: 120 for k in ("done", "event", "meter", "force")}
    expected.update(executor_init=480, executor_done=480, children=1320)
    if "load" in plan:
        expected.update(children=1521, meter=201, ping=600, query=600, **{WRITE: 231})
    require(rows.keys() == expected.keys(), "missing service channel")
    return {k: lane(rows[k], v) for k, v in expected.items()}


def shell_channels(data, size):
    # CAP-006 burst callbacks run on 16 executor lanes, without a frozen due
    # time of their own. Show both queue-inclusive and actual RPC durations.
    due = {row["path"]: row["accepted"] for row in data["receipts"]}
    reports = defaultdict(list)
    for row in data["reports"]:
        reports[row["kind"]].append(dict(row, planned=due[row["path"]]))
        due[row["path"]] = row["ack"]
    return dict(
        gates=lane(data["operations"], 2),
        acceptance_to_init=lane(reports["init"], size),
        init_reply_to_done=lane(reports["done"], size),
    )


def controls(data, matched, timeline):
    ops = {
        op["kind"]: op
        for op in data["operations"]
        if op["kind"] in ("requeue", "replace")
    }
    rows = {}
    for key, i in (("requeue", 19), ("replace", 20)):
        op = ops[key]
        old, *new = [q for q in matched if q["id"] == i]
        pub = [v for v in timeline if op["sent"] <= v["ns"] <= op["ack"] and v["keys"]]
        require(pub, "missing control publication")
        applied = new[0]["ready"] if new else pub[-1]["ns"]
        require(
            op["sent"] <= applied <= op["ack"] and old["slot_free"] >= op["sent"],
            "control order",
        )
        rows[key] = dict(
            rpc_ms=(op["ack"] - op["sent"]) / 1e6,
            applied_ms=(applied - op["sent"]) / 1e6,
            published_ms=(pub[-1]["ns"] - op["sent"]) / 1e6,
            retirement_ms=(old["slot_free"] - op["sent"]) / 1e6,
            reauthorized_ms=(new[0]["authorized"] - applied) / 1e6 if new else None,
            target=pub[-1]["target"],
        )
    return rows


def scheduling(root, ready, plan, zero, timeline):
    data = audit.read(root)
    name = plan["window"]
    require(
        ready["mode"] == "candidate" and data["service"]["start"]["ns"] == zero,
        "unmeasured service",
    )
    timing = evidence.clocks(data, read(root, "boundaries"))
    evidence.service_log(root, data)
    counts = evidence.samples(data["service"])
    matched = audit.reconcile(data)
    compare(matched, read(root, "matched"), "scheduler/matched")
    items = list(metrics.latency_rows(data, matched))
    require(len(items) == counts["authorized"], "authorization denominator")
    groups = list(metrics.groups(items))
    stats = dict(
        auth=series(r["latency_ms"] for r in items),
        groups=groups,
        receipts=len(data["receipts"]),
        reports=len(data["reports"]),
        within_second=sum(r["latency_ms"] <= 1000 for r in items),
        performance=metrics.performance(name, items),
        **timing,
        visits=counts["visits"],
        visits_per_s=counts["visits"] / timing["seconds"],
        slices=counts["slices"],
        ticks=counts["tick"],
        locked_ms=counts["locked_ns"] / 1e6,
        max_locked_ms=counts["max_locked_ns"] / 1e6,
        live=evidence.resources(root, data),
    )
    if "burst" in plan:
        n = plan["burst"]["size"] + 4
        require(
            stats["receipts"] == n and stats["reports"] == 2 * n, "burst denominator"
        )
        stats["shell"] = metrics.shell_capacity(data, matched, counts)
        stats["channels"] = shell_channels(data, n)
        stats["drain_ms"] = (
            data["barriers"]["drained"]["ns"] - data["barriers"]["open"]
        ) / 1e6
        require(
            0 <= stats["drain_ms"] <= plan["drain_seconds"] * 1e3, "burst did not drain"
        )
    elif "fault" in plan:
        actual = outcomes(data)
        require(not actual["unexpected"], "fault totals changed")
        stats["faults"] = actual["actual"]
        stats["controls"] = controls(data, matched, timeline)
        stats["recovery_s"] = (
            data["recovered"]["end"] - data["recovered"]["start"]
        ) / 1e9
        require(
            stats["recovery_s"] <= plan["fault"]["recovery_seconds"]
            and timing["seconds"] <= plan["fault"]["deadline"],
            "fault deadlines",
        )
    else:
        stats["channels"] = scheduled_channels(data)
        if "load" in plan:
            evidence.probe_evidence(root, data)
            passed, channels = metrics.responses(data)
            for ch in channels:
                current = stats["channels"][ch["channel"]]
                require(
                    all(
                        current[k] == ch[k] for k in ("p50", "p95", "p99", "p100", "n")
                    ),
                    "service distribution",
                )
                current.update(
                    {k: ch[k] for k in ("drain_ms", "outstanding", "in_peak")}
                )
            stats["drain_ms"] = max(r["drain_ms"] for r in channels)
            stats["performance"] &= passed
    return stats


def check(root, cell, plan, zero, timeline, *, case="CAP-007"):
    ready = read(root, "ready")
    report = read(root, "report")
    require(report["result"] == "passed" and report["case_id"] == case, "window failed")
    evidence.cleanup(root, report, ready, cell["workload"])
    if cell["workload"] == "eps-reads":
        return eps(root, ready, plan, zero)
    return scheduling(root, ready, plan, zero, timeline)
