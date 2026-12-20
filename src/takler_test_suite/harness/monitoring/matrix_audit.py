"""Offline CAP-007 checks. Raw input and product files remain private."""

from collections import defaultdict
from hashlib import sha256
import json

from ...full_monitor.guard import resources
from ...full_monitor.matrix import load_cell
from ...full_monitor.view import position
from ...schedule.plan import fingerprint
from .evidence import require
from .matrix_readers import readers, read_gate
from .matrix_traffic import check as check_traffic, read, series
from .qualification import CONFIG


def resource_samples(directory):
    path = directory / "resources.jsonl"
    summary = resources(path)
    observed = defaultdict(list)
    content = path.read_bytes()
    rows = [json.loads(line) for line in content.splitlines()]
    # The development windows before the independent audit lack a sampling
    # receipt. They cannot be included by the formal batch runner.
    indexed = (directory / "resources-end.json").exists() or any(
        "index" in r for r in rows
    )
    if indexed:
        receipt = read(directory, "resources-end")
        require(
            receipt["clock"] == CONFIG["clock"]
            and receipt["ns"] >= rows[-1]["ns"]
            and receipt["samples"] == len(rows)
            and receipt["returncode"] == 0
            and receipt["sha256"] == sha256(content).hexdigest()
            and all(q["index"] == i for i, q in enumerate(rows)),
            "missing host sample or exit",
        )
    summary["indexed"] = indexed
    for row in rows:
        require(
            row["clock"] == CONFIG["clock"]
            and row["rss"] == sum(p["rss_bytes"] for p in row["processes"])
            and len({p["pid"] for p in row["processes"]}) == len(row["processes"]),
            "process accounting",
        )
        for p in row["processes"]:
            observed[p["pid"]].append(p)
    require(
        len(rows) >= 2 and all(a["ns"] < b["ns"] for a, b in zip(rows, rows[1:])),
        "truncated host sampling",
    )
    return rows, summary, observed


def service(trace, processes, ready, end, results):
    lo = trace["controls"]["monitor-begin"]
    stop = trace["controls"]["monitor-close"]
    duration = (end["ns"] - lo["ns"]) / 1e9
    service = processes[ready["pid"]]
    require(
        service and len({p["start_ticks"] for p in service}) == 1 and duration > 0,
        "missing service samples",
    )
    snapshots = trace["resources"]
    gaps = [(b[0] - a[0]) / 1e6 for a, b in zip(snapshots, snapshots[1:])]
    timeline = trace["published"]
    intervals = []
    by_batch = {b["batch_id"]: b for b in trace["batches"]}
    for b in trace["batches"]:
        if b.get("reused_from"):
            source = by_batch[b["reused_from"]]
            require(
                (b["shared_pin"] or source["shared_pin"])
                and b["monitor_id"] != source["monitor_id"]
                and "build_start" not in b
                and not source.get("reused_from")
                and b["proof"] == source["proof"]
                and b["owner"] == source["owner"]
                and not b["source"]
                and not source["source"]
                and b["selection_hash"] == source["selection_hash"]
                and b["target"] == source["target"]
                and source["build_end"] <= b["first_ready"],
                "different baseline or owner on reuse",
            )
        else:
            intervals.extend([(b["build_start"], 1), (b["build_end"], -1)])
    live = peak = 0
    for _, delta in sorted(intervals):
        live += delta
        require(live >= 0, "invalid encoder interval")
        peak = max(peak, live)
    require(
        live == 0 and peak <= CONFIG["resources"]["builders"],
        "too many simultaneous encoders",
    )
    require(
        max(len(s[3]) for s in snapshots) == len(results)
        and snapshots[-1][1:] == [0, 0, []]
        and all(v["release_ms"] >= 0 for v in results.values()),
        "missing peak or release evidence",
    )
    return dict(
        active_s=duration,
        active_cpu_s=(end["cpu_ns"] - lo["cpu_ns"]) / 1e9,
        peak_rss=max(stop["rss_kib"] * 1024, max(p["rss_bytes"] for p in service)),
        peak_fds=max(e["fds"] for e in service),
        peak_threads=max(e["threads"] for e in service),
        monitor_samples=len(snapshots),
        max_observation_gap_ms=max(gaps, default=None),
        builders=peak,
        jobs=max(s[2] for s in snapshots),
        readers=max(len(s[3]) for s in snapshots),
        peak_retained=max(s[1] for s in snapshots),
        peak_pending=max(p["pending"] for p in timeline),
        max_keys=max(p["largest"] for p in timeline),
        published=len(timeline),
        collect_ms=series((p["ns"] - p["start"]) / 1e6 for p in timeline),
        total_requests=len(trace["requests"]),
        batches=len(trace["batches"]),
        request_bytes=sum(r["request"] for r in trace["requests"]),
        reply_bytes=sum(r["reply"] for r in trace["requests"]),
    )


def recovery(root, cell, ready, processes, driver):
    folder = root / "recovered-monitor"
    trace = read(folder, "monitor-service")
    log = read(folder, "monitor-driver")
    restored = read(root, "recovered")
    replacement = log["ready"]
    replacement["pid"] = log["pid"]
    require(
        log["ports_free"]
        and log["pid"] == restored["pid"] != ready["pid"]
        and replacement["session_id"] != ready["session_id"]
        and restored["causes"] == ["recovery"]
        and driver["closed"]["ns"]
        <= restored["start"]
        <= log["start"]
        <= log["end"]
        <= restored["end"],
        "recovery boundary",
    )
    metrics, summary, _ = readers(
        folder, cell, replacement, trace, log, processes, recovered=True
    )
    result = dict(
        **summary,
        readers=metrics,
        service=service(trace, processes, replacement, log["closed"], metrics),
        restart_ms=(log["begin"]["ns"] - driver["closed"]["ns"]) / 1e6,
    )
    if metrics:
        installed = next(q for q in trace["requests"] if q["op"] == "ack")
        opened = next(q for q in trace["requests"] if q["op"] == "open")
        result["reachable_to_open_ms"] = (opened["begin"] - log["begin"]["ns"]) / 1e6
        result["reachable_to_ack_ms"] = (installed["end"] - log["begin"]["ns"]) / 1e6
        result["interruption_ms"] = (installed["end"] - driver["closed"]["ns"]) / 1e6
        event = log["current"]
        require(
            event["state"] == "current"
            and not event["stale"]
            and event["session_id"] == replacement["session_id"]
            and installed["end"] <= event["ns"] <= log["closed"]["ns"],
            "recovery acknowledgement",
        )
        result["reachable_to_current_ms"] = (event["ns"] - log["begin"]["ns"]) / 1e6
        limits = CONFIG["seconds"]
        for reader in metrics.values():
            reader["performance"] &= (
                result["reachable_to_current_ms"]
                <= (limits["first"] + limits["catch_up"]) * 1000
            )
    return result


def fault_visibility(controls, views, root):
    for kind, stat in controls.items():
        command = next(row for row in read(root, "operations") if row["kind"] == kind)
        stat["visible_ms"] = {}
        for v in views.values():
            covered = next(
                (
                    q
                    for q in v["installed"]
                    if position(q["position"]) >= tuple(stat["target"])
                ),
                None,
            )
            require(
                covered and covered["ns"] >= command["sent"], "missing visible control"
            )
            stat["visible_ms"][v["name"]] = (covered["ns"] - command["sent"]) / 1e6


def reported_counts(row):
    return dict(
        readers=len(row["readers"]),
        compared=row["verified"],
        pins=row["refs"],
        published=row["service"]["published"],
        batches=row["service"]["batches"],
    )


def check_report(root, result):
    # Reconstruct counts before inspecting the online verdict. A different
    # declaration cannot compensate for a missing raw observation.
    facts = dict(
        configuration=result["id"], plan=result["plan"], **reported_counts(result)
    )
    if "recovery" in result:
        facts["recovered"] = reported_counts(result["recovery"])
    if "auth" in result["traffic"]:
        auth = result["traffic"]["auth"]
        facts["authorized"] = auth["n"]
        facts["latency_ms"] = {k: auth[k] for k in ("n", "p50", "p95", "p99", "p100")}
    else:
        facts["channels"] = read(root, "operations")["summary"]["channels"]
    report = read(root, "report")
    require(
        report["profile"] == "local"
        and report["run_id"] == root.name
        and facts == report["checks"],
        "reported measurements differ from raw evidence",
    )


def verify(directory, expected):
    """Return aggregate facts only. Raise on incomplete or inconsistent evidence."""
    candidates = list(directory.glob("cap-007-*"))
    require(len(candidates) == 1, "one CAP-007 run required")
    root = candidates[0]
    cell, plan = load_cell(expected)
    return verify_trial(directory, root, cell, plan, "CAP-007")


def verify_trial(directory, root, cell, plan, case):
    """Recompute all monitor and traffic facts for a validated input cell."""
    expected = cell["id"]
    require(
        read(root, "matrix") == cell
        and fingerprint(read(root, "plan")) == fingerprint(plan),
        "matrix or plan mismatch",
    )
    driver = read(root, "monitor-driver")
    trace = read(root, "monitor-service")
    ready = read(root, "ready")
    require(
        ready["nodes"] == CONFIG["leaves"] + CONFIG["ancestors"]
        and ready["port"] != ready["http_port"],
        "matrix service mismatch",
    )
    resource, host, processes = resource_samples(directory)
    require(
        resource[0]["ns"] <= trace["published"][0]["ns"]
        and resource[-1]["ns"] >= driver["closed"]["ns"],
        "resources missed activation or drain",
    )
    require(
        not any(
            (root / q).exists() for q in ("operator-A", "operator-B", "monitor-keys")
        ),
        "operator credentials not removed",
    )
    traffic = check_traffic(
        root, cell, plan, driver["zero"], trace["published"], case=case
    )
    clients, proof, views = readers(root, cell, ready, trace, driver, processes)
    measured = service(trace, processes, ready, driver["end"], clients)
    result = dict(
        id=expected,
        workload=cell["workload"],
        transport=cell["transport"],
        reference=cell["reference"],
        start=cell["start"],
        plan=fingerprint(plan),
        evidence="complete",
        behavior="passed",
        readers=clients,
        traffic=traffic,
        host=host,
        service=measured,
        **proof,
    )
    lists = [clients]
    if cell["start"] == "cold":
        lead = driver["zero"] + read_gate(cell) - driver["release"]
        require(lead >= CONFIG["cold_lead_ms"] * 10**6, "early cold release boundary")
        result["lead_ms"] = lead / 1e6
        result["overlap"] = all(
            q["overlap"] for q in clients.values() if not q["cancelled"]
        )
    if "fault" in plan:
        fault_visibility(traffic["controls"], views, root)
        result["recovery"] = recovery(root, cell, ready, processes, driver)
        lists.append(result["recovery"]["readers"])
    check_report(root, result)
    participants = [v for batch in lists for v in batch.values()]
    result["performance"] = (
        "passed"
        if traffic["performance"] and all(v["performance"] for v in participants)
        else "missed"
    )
    return result


def main(argv=None):
    import argparse
    from pathlib import Path

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("cell")
    parser.add_argument("--runs-dir", type=Path, required=True)
    args = parser.parse_args(argv)
    try:
        result = verify(args.runs_dir, args.cell)
    except (
        OSError,
        ValueError,
        KeyError,
        TypeError,
        IndexError,
        StopIteration,
        OverflowError,
        AssertionError,
    ) as error:
        # Errors can include private paths and remote values. Never pass through
        # the offending value or even the raw key on this command line.
        print(
            json.dumps(
                dict(
                    evidence="incomplete",
                    behavior="unverified",
                    problem=type(error).__name__,
                )
            )
        )
        return 2
    print(json.dumps(result, indent=2, allow_nan=False))
    return int(result["performance"] != "passed")


if __name__ == "__main__":
    raise SystemExit(main())
