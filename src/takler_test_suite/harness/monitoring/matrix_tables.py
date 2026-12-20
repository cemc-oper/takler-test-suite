"""Project verified trial results into closed, value-free public table schemas."""

from datetime import datetime, timezone
from math import isfinite
import re

from .evidence import require

READERS = {"python-1", "python-2", "go-1", "tui-1"}
CHANNELS = set(
    """
source_done source_event source_meter source_force executor_init executor_done
children meter ping query alter_add_variable news sync sync_full four_query
four_sync_full gates acceptance_to_init init_reply_to_done
""".split()
)
BACKGROUND = {
    "operations",
    "reports",
    "traffic",
    "monitor",
    "query",
    "alter_add_variable",
    "news",
    "sync",
    "sync_full",
}
FLAGS = {"wall", "gap", "cpu", "io", "memory"}
GROUP = re.compile(
    r"all|cross_flow=(True|False)|kind=(done|event|force|meter|requeue)"
    r"|(planned_)?phase=[0-9]|outcome=(aborted|complete|submitted|superseded|unknown)"
    r"|position=(front|tail|large|ordinary|small|flight|hold|lost|pause|reject|replace|requeue|stop)"
)
SERVICE = """active_s active_cpu_s peak_rss peak_fds peak_threads monitor_samples max_observation_gap_ms builders jobs
readers peak_retained peak_pending max_keys published total_requests batches
request_bytes reply_bytes"""
TRIAL = """seconds cpu_s skew_ms loop_minus_raw_ms timers_start timers_end visits visits_per_s
slices ticks locked_ms max_locked_ms receipts reports within_second reads calls reply_bytes
drain_ms recovery_s"""
HOST = """samples peak_rss min_free min_available max_swap_growth max_gap_ms"""
BACKGROUND_FIELDS = """intervals flagged max_busy_pct max_iowait_pct max_abs_utc_skew_ms
max_load_one swapped_pages read_kib written_kib"""
LIVE = """rss_start_mib rss_end_mib peak_mib max_fds peak_threads loop_samples lag_p99_ms
lag_max_ms periods min_gap_s max_gap_s"""
SHELL = """size slow waiting retry first_id last_id peak_pending peak_running max_cached overflows
overflow_checks recovery_ms non_shell_ms small_rank_1 small_ms_1 small_rank_2 small_ms_2
small_rank_3 small_ms_3""" + "".join(
    f" {kind}_ms_p{percent}"
    for kind in ("capacity_wait", "other_wait", "queue", "submit")
    for percent in (50, 95, 99, 100)
)
READER = """pid_samples cpu_ticks peak_fds peak_threads peak_bytes rusage_bytes launch_ms release_ms requests request_bytes
reply_bytes cancelled_calls retries reconnects rebuilds builds reuse shared worker_ms max_pin
max_encoded first_wait_ms changes backlog catch_up_ms oldest_ms tree_changes cancelled
installations incomplete hold_ms open_to_request_ms pin_ms first_page_ms last_page_ready_ms
first_ms first_validated_to_install_ms last_ready_to_install_ms end_lag_ms first_change_ms
overlap first_pages first_bytes first_records record_bytes lead_ms performance"""
DRAW = """process_to_data_ms open_to_data_ms base_to_data_ms installation_to_draw_ms
publication_to_draw_ms complete_to_draw_ms exit_ms frames performance"""
SERIES = "planned actual succeeded failed missing n p50 p95 p99 p100 worst"


def allowed(value, choices):
    require(value in choices, "unexpected label")
    return value


def scalar(value):
    require(
        value is None
        or type(value) in (int, bool)
        or type(value) is float
        and isfinite(value),
        "non-numeric public measurement",
    )
    return value


def numbers(values, fields, prefix=""):
    return {prefix + k: scalar(values.get(k)) for k in fields.split()}


def distribution(row, prefix=""):
    row = row or {}
    result = numbers(row, SERIES, prefix)
    for i in row.get("over_one_second", []):
        require(type(i) is int and 0 <= i < row["n"], "invalid outlier index")
    result[prefix + "over_one_second"] = " ".join(
        str(i) for i in row.get("over_one_second", [])
    )
    return result


def position(row, key):
    tree, observation = row.get(key, (None, None))
    return {key + "_tree": scalar(tree), key + "_observation": scalar(observation)}


def header(row):
    item = row["item"]
    require(
        re.fullmatch(
            (r"cap-008-" if item["id"].startswith("P") else r"cap-007-")
            + r"[a-z0-9_]{8}",
            row["run"],
        ),
        "unexpected public run identifier",
    )
    return dict(
        index=item["index"],
        id=item["id"],
        round=item["round"],
        warmup=item["warmup"],
        run=row["run"],
    )


def utc(stamp):
    value = datetime.fromisoformat(stamp["utc"])
    require(value.tzinfo is not None, "missing time zone")
    return value.astimezone(timezone.utc).isoformat()


def window(row, cell):
    item = row["item"]
    result = row.get("result", {})
    traffic = result.get("traffic", {})
    service = result.get("service", {})
    recovery = result.get("recovery", {})
    readings = [
        (q["first_ms"], name)
        for name, q in result.get("readers", {}).items()
        if not q["cancelled"]
    ]
    slow = max(readings, default=(None, ""))
    return dict(
        **header(row),
        workload=cell["workload"],
        transport=cell["transport"],
        start=cell["start"],
        reference=cell["reference"],
        input_sha256=item["plan"],
        start_utc=utc(row["start"]),
        end_utc=utc(row["end"]),
        elapsed_s=(scalar(row["end"]["ns"]) - scalar(row["start"]["ns"])) / 1e9,
        code=scalar(row["code"]),
        evidence=allowed(row["evidence"], {"complete", "incomplete"}),
        behavior=allowed(row["behavior"], {"passed", "failed", "unverified"}),
        performance=allowed(row["performance"], {"passed", "missed", "unverified"}),
        problem=allowed(
            row.get("problem", ""),
            {"", "cleanup", "environment", "case", "audit", "host"},
        ),
        cleanup=scalar(row["cleanup"]),
        slowest=allowed(slow[1], READERS | {""}),
        slowest_ms=scalar(slow[0]),
        **numbers(result, "refs samples verified overlap lead_ms"),
        **numbers(traffic, TRIAL, "traffic_"),
        traffic_ok=scalar(traffic.get("performance")),
        **distribution(traffic.get("auth"), "auth_"),
        **numbers(traffic.get("live", {}), LIVE, "live_"),
        **numbers(traffic.get("shell", {}), SHELL, "shell_"),
        **numbers(
            traffic.get("faults", {}),
            "authorized spawned received rejected unknown skipped stale in_flight",
            "fault_",
        ),
        **numbers(result.get("host", {}), HOST, "host_"),
        **numbers(result.get("activity", {}), BACKGROUND_FIELDS, "guest_"),
        **numbers(service, SERVICE, "monitor_"),
        **distribution(service.get("collect_ms"), "collector_"),
        **numbers(
            recovery,
            "restart_ms reachable_to_open_ms reachable_to_ack_ms reachable_to_current_ms interruption_ms verified",
            "recovery_",
        ),
        **numbers(recovery.get("service", {}), SERVICE, "restored_"),
    )


def readers(row):
    result = row.get("result", {})
    for phase, stats in (("live", result), ("recovery", result.get("recovery", {}))):
        for name, q in stats.get("readers", {}).items():
            values = dict(
                **header(row),
                phase=phase,
                reader=allowed(name, READERS),
                **numbers(q, READER),
                **position(q, "baseline"),
                **position(q, "end"),
                **numbers(q.get("operations", {}), "open page poll ack close", "op_"),
                **numbers(q.get("draw", {}), DRAW, "draw_"),
            )
            for field in ("steady", "server_ms", "queue_ms", "build_ms"):
                values.update(distribution(q.get(field), field + "_"))
            yield values


def traffic(row):
    info = row.get("result", {}).get("traffic", {})
    for name, q in info.get("channels", {}).items():
        yield (
            "channels",
            dict(
                **header(row),
                channel=allowed(name, CHANNELS),
                **distribution(q),
                **distribution(q["late"], "late_"),
                **distribution(q["rpc"], "rpc_"),
                **numbers(q, "drain_ms outstanding in_peak"),
            ),
        )
    for q in info.get("groups", []):
        require(GROUP.fullmatch(q["group"]), "unknown group")
        yield (
            "groups",
            dict(
                **header(row),
                group=q["group"],
                **numbers(
                    q, "n within_second p50 p95 p99 p100 worst_id worst_execution"
                ),
            ),
        )
    for kind, q in info.get("controls", {}).items():
        yield (
            "controls",
            dict(
                **header(row),
                command=allowed(kind, {"requeue", "replace"}),
                **numbers(
                    q, "rpc_ms applied_ms published_ms retirement_ms reauthorized_ms"
                ),
                **position(q, "target"),
                visible_ms=scalar(q["visible_ms"].get("python-1")),
            ),
        )


def interference(row):
    info = row.get("result", {}).get("activity", {})
    for item in info.get("marked", []):
        yield (
            "intervals",
            dict(
                **header(row),
                marks=" ".join(allowed(k, FLAGS) for k in item["flags"]),
                **numbers(
                    item,
                    """start_ms end_ms gap_ms utc_skew_ms busy_pct iowait_pct load_one
                        swapped_pages read_kib written_kib cpu_stall_pct memory_stall_pct io_stall_pct""",
                ),
            ),
        )
    for lane, q in info.get("lanes", {}).items():
        yield (
            "sensitivity",
            dict(
                **header(row),
                lane=allowed(lane, BACKGROUND),
                **numbers(q, "total affected"),
                **distribution(q["unmarked"], "unmarked_"),
            ),
        )
