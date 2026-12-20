"""Project only measured intervals between adjacent stage boundaries."""

from ..harness.monitoring import matrix_tables as tables
from ..harness.monitoring.evidence import require
from ..harness.monitoring.matrix_traffic import read
from .audit import COMMON, WORKER, PREPARE, PUBLISH
from .readback import STAGES as RESTORE

STAGES = " ".join(
    (
        COMMON,
        WORKER,
        PREPARE,
        PUBLISH,
        "index process_result ready_to_publish backup backup_linked backup_file_sync backup_replace inline loop_done",
    )
)
COUNTERS = "retained_bytes reserved_bytes total_reserved_bytes compressed_bytes output_bytes cold peak_rss_bytes state_version core_serial public_revision published success"


def cuts(events, allowed):
    # One hop at a time. A handover across processes has no single CPU
    # delta. A worker thread's CPU can only be subtracted on that thread.
    previous = None
    threads = {}
    worker = None
    for p in events:
        if p["stage"] == "loop":
            continue
        stage = tables.allowed(p["stage"], allowed)
        actor = p["pid"]
        if actor != events[0]["pid"]:
            worker = worker or actor
            require(actor == worker, "additional checkpoint worker")
        thread = threads.setdefault((actor, p["tid"]), len(threads))
        metrics = dict(
            from_stage=previous["stage"] if previous else "",
            stage=stage,
            worker=actor == worker,
            thread=thread,
            elapsed_ms=(p["raw_ns"] - events[0]["raw_ns"]) / 1e6,
            wall_ms=None,
            thread_cpu_ms=None,
            process_cpu_ms=None,
            in_blocks=None,
            out_blocks=None,
            **tables.numbers(p, COUNTERS),
        )
        if previous:
            require(p["raw_ns"] >= previous["raw_ns"], "inverted stage clocks")
            metrics["wall_ms"] = (p["raw_ns"] - previous["raw_ns"]) / 1e6
            if actor == previous["pid"]:
                for name, field, divisor in (
                    ("process_cpu_ms", "process_cpu_ns", 1e6),
                    ("thread_cpu_ms", "thread_cpu_ns", 1e6),
                    ("in_blocks", "input_blocks", 1),
                    ("out_blocks", "output_blocks", 1),
                ):
                    if name == "thread_cpu_ms" and previous["tid"] != p["tid"]:
                        continue
                    if p[field] is not None and previous[field] is not None:
                        value = (p[field] - previous[field]) / divisor
                        require(value >= 0, "inverted resource counter")
                        metrics[name] = value
        yield metrics
        previous = p


def project(row, root):
    save = read(root, "checkpoint")
    tag = tables.header(row)
    for name in ("window", "stop"):
        if not save[name]:
            continue
        seq = 1 + int(name == "stop" and save["window"] is not None)
        events = [e for e in save["trace"]["events"] if e["sequence"] == seq]
        for metric in cuts(events, STAGES.split()):
            yield dict(**tag, operation=name, sequence=seq, **metric)
    for name in ("primary", "backup"):
        if name == "backup" and not save["window"]:
            continue
        data = read(root, "readback-" + name)
        for metric in cuts(data["trace"]["events"], RESTORE.split()):
            yield dict(**tag, operation=name, sequence=data["sequence"], **metric)


def costs(events):
    """CPU and block counters through publication, including other service activity.

    A window starts a fresh worker. Its last point is preparation, so worker
    teardown and the cost of returning the result are outside these totals.
    """
    points = {e["stage"]: e for e in events if e["sequence"] == 1}
    a, b = points["request"], points["published"]
    worker = points["prepared"]
    require(
        points["process_pool"]["cold"] is True
        and a["pid"] == b["pid"] != worker["pid"]
        and a["raw_ns"] < worker["raw_ns"] < b["raw_ns"],
        "not a cold preparation",
    )
    out = dict(
        request_to_publish_ms=(b["raw_ns"] - a["raw_ns"]) / 1e6,
        fixed_to_publish_ms=(b["raw_ns"] - points["pinned"]["raw_ns"]) / 1e6,
    )
    for label, field, unit in (
        ("cpu_ms", "process_cpu_ns", 1e6),
        ("input_blocks", "input_blocks", 1),
        ("output_blocks", "output_blocks", 1),
    ):
        service = (b[field] - a[field]) / unit
        prepared = worker[field] / unit
        require(service >= 0 and prepared >= 0, "invalid process counters")
        out["service_" + label] = service
        out["worker_" + label] = prepared
        out["combined_" + label] = service + prepared
    return out
