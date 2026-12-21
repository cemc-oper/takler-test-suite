"""Export only whitelisted measurements. Keep warmups and repeated pairs separate."""

from collections import defaultdict
import csv
import json
from pathlib import Path
import re
from tempfile import TemporaryDirectory

from .evidence import require
from . import matrix_tables as tables
from .matrix_plan import validate
from .qualification import CONFIG

WINDOW_DELTA = """
traffic_seconds traffic_cpu_s traffic_visits traffic_visits_per_s traffic_slices traffic_ticks
traffic_locked_ms traffic_max_locked_ms traffic_within_second traffic_drain_ms traffic_recovery_s
auth_p95 auth_p99 auth_p100 live_lag_p99_ms live_lag_max_ms live_peak_mib
host_peak_rss monitor_active_s monitor_active_cpu_s monitor_peak_rss monitor_peak_retained
monitor_total_requests monitor_request_bytes monitor_reply_bytes monitor_peak_pending
monitor_jobs monitor_builders monitor_max_observation_gap_ms collector_p99 slowest_ms
shell_recovery_ms shell_non_shell_ms shell_peak_running shell_peak_pending
"""
READER_DELTA = """
cpu_ticks peak_bytes launch_ms first_ms first_page_ms catch_up_ms end_lag_ms
requests request_bytes reply_bytes first_wait_ms worker_ms builds reuse release_ms
steady_p95 steady_p99 steady_p100 draw_base_to_data_ms draw_installation_to_draw_ms
"""


def delta(a, b, fields):
    return {
        k + "_delta": a[k] - b[k]
        if a.get(k) is not None and b.get(k) is not None
        else None
        for k in fields.split()
    }


def pairs(item, current, prior, tag):
    for ref in item["references"]:
        other = prior[item["round"], ref]
        a = current["windows"][0]
        b = other["windows"][0]
        ok = a["evidence"] == b["evidence"] == "complete"
        pair = dict(**tag, reference=ref, reference_run=b["run"], complete=ok)
        yield "pairs", dict(**pair, **delta(a, b, WINDOW_DELTA))
        if not ok:
            continue
        for table, keys, fields in (
            ("channels", ("channel",), "p50 p95 p99 p100 late_p99 rpc_p99 drain_ms"),
            (
                "controls",
                ("command",),
                "rpc_ms applied_ms published_ms retirement_ms reauthorized_ms visible_ms",
            ),
            ("readers", ("reader", "phase"), READER_DELTA),
        ):

            def index(row):
                return tuple(row[k] for k in keys)

            lookup = {index(q): q for q in other[table]}
            for row in current[table]:
                match = lookup.get(index(row))
                if match is None:
                    require(
                        table == "readers" and not other[table],
                        "unmatched reference metric",
                    )
                    continue
                yield (
                    table + "_pairs",
                    dict(
                        **pair, **{k: row[k] for k in keys}, **delta(row, match, fields)
                    ),
                )


def project(spec, rows):
    validate(spec, rows)
    by_id = {c["id"]: c for c in spec["cells"]}
    prior = {}
    result = defaultdict(list)
    for row in rows:
        item = row["item"]
        tag = tables.header(row)
        current = defaultdict(list)
        current["windows"].append(tables.window(row, by_id[item["id"]]))
        current["readers"].extend(tables.readers(row))
        for fn in (tables.traffic, tables.interference):
            for table, record in fn(row):
                current[table].append(record)
        for name, entries in current.items():
            if entries:
                result[name].extend(entries)
        for name, record in pairs(item, current, prior, tag):
            result[name].append(record)
        prior[item["round"], item["id"]] = current
    return result


def hex_value(value, length):
    require(
        re.fullmatch(r"[0-9a-f]{" + str(length) + "}", value), "invalid version digest"
    )
    return value


def metadata(manifest, rows):
    env = manifest["environment"]
    go = env["go_monitor"]
    spec = manifest["spec"]
    result = dict(
        scope=spec["scope"],
        repeat=spec["repeat"],
        configuration=spec["configuration"],
        inputs=spec["inputs"],
        matrix=spec["matrix"],
        suite=hex_value(env["suite"]["commit"], 40),
        takler=hex_value(env["takler"]["commit"], 40),
        go=hex_value(go["commit"], 40),
        monitor_probe=hex_value(go["sha256"], 64),
        api=tables.scalar(env["service_api"]),
        cpu_count=len(env["affinity"]),
        memory_bytes=tables.scalar(env["memory_bytes"]),
        tick_hz=tables.scalar(env["tick_hz"]),
        clock=CONFIG["clock"],
        logging=CONFIG["logging"],
        tls=CONFIG["tls"],
        operator=CONFIG["monitor_identity"],
        warmups=sum(r["item"]["warmup"] for r in rows),
        trials=sum(not r["item"]["warmup"] for r in rows),
    )
    if "suite_tree" in env:
        result["suite_tree"] = hex_value(env["suite_tree"], 40)
    for name in ("source", "takler", "schedule", "replay", "lock", "native"):
        key = name + "_sha256"
        result[key] = hex_value(env[key], 64)
    for key, value in (
        ("go_version", go["go"]),
        ("python", env["python"]),
        ("native", env["versions"]["takler-core-native"]),
    ):
        require(re.fullmatch(r"(go)?[0-9]+(\.[0-9]+){1,3}", value), "invalid version")
        result[key] = value
    return result


def export(manifest, rows, output):
    """Write an entire verified export at once. No free-form labels or path fields."""
    output = Path(output).resolve()
    require(not output.exists(), "refusing to overwrite output")
    data = project(manifest["spec"], rows)
    versions = metadata(manifest, rows)
    output.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=output.parent) as temporary:
        staging = Path(temporary)
        (staging / "build.json").write_text(
            json.dumps(versions, indent=2, allow_nan=False) + "\n"
        )
        for name, records in data.items():
            with (staging / f"{name}.csv").open("x", newline="") as stream:
                writer = csv.DictWriter(
                    stream, fieldnames=list(records[0]), lineterminator="\n"
                )
                writer.writeheader()
                for row in records:
                    require(
                        row.keys() == records[0].keys(), "inconsistent export schema"
                    )
                    writer.writerow(row)
        staging.rename(output)
