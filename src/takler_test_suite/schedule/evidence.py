"""Independent checks of identities, timing channels, resources and cleanup."""

from bisect import bisect_left
from collections import Counter
from datetime import datetime
import json
import re

from ..replay.clock import CLOCK_NAME
from ..replay.probe import check_probe
from .audit import distribution, require, token
from .traffic import ping_rows


class Incomplete(ValueError):
    """The evidence does not support a performance decision."""


def need(condition, reason):
    if not condition:
        raise Incomplete(reason)


def read_json(path, name):
    return json.loads((path / (name + ".json")).read_bytes())


def cleanup(path, report, ready, window):
    harness = report["cleanup"]
    peer = read_json(path, "replay-cleanup")
    require(
        harness["pid"] == report["server"]["pid"]
        and harness["exit_expected"]
        and harness["owned_listener_closed"]
        and harness["port_free"]
        and not harness["forced"]
        and harness["returncode"] == 0
        and peer["pid"] == ready["pid"]
        and peer["port"] == ready["port"]
        and peer["port_free"]
        and peer["fixture_closed"]
        and not peer["forced"]
        and peer["returncode"] == 0,
        "cleanup",
        "listener or process leak",
    )
    if window == "mixed":
        probe = read_json(path, "ping-cleanup")
        require(
            probe["returncode"] == 0
            and probe["pid"] == read_json(path, "ping")["pid"]
            and probe["pid"] != peer["pid"],
            "cleanup",
            "probe process",
        )


def identity(machine, ready):
    need(
        machine["clock"] == CLOCK_NAME
        and machine["logging_backend"]
        == ready["logging_backend"]
        == dict(name="StdlibBackend", loguru=None)
        and ready["mode"] == "candidate",
        "clock, logging or scheduling mode",
    )
    need(
        ready["identity"]
        == dict(
            api=machine["service_api"],
            binary=machine["native_sha256"],
            clock=CLOCK_NAME,
            level="INFO",
            schedule=machine["schedule_sha256"],
        ),
        "peer mismatch",
    )
    for key in (
        "schedule_sha256",
        "takler_sha256",
        "native_sha256",
        "lock_sha256",
        "replay_sha256",
    ):
        need(
            re.fullmatch("[0-9a-f]{64}", machine[key]),
            "missing source or binding digest",
        )
    for key in ("suite", "takler"):
        need(re.fullmatch("[0-9a-f]{40}", machine[key]["commit"]), "missing revision")


def clocks(data, handshakes):
    service = data["service"]
    for name, key in (("start", "start"), ("finish", "end")):
        pair = handshakes[name]
        server = service[key]
        for field in ("ns", "loop", "utc_ns"):
            need(
                pair["before"][field] <= server[field] <= pair["after"][field],
                "driver and service clock mismatch",
            )
        local = datetime.strptime(server["local"], "%Y-%m-%dT%H:%M:%S%z")
        need(
            server["local"].endswith("+0800")
            and abs(local.timestamp() - server["utc_ns"] / 1e9) < 1.01,
            "local clock",
        )
    start, end = service["start"], service["end"]
    need(
        data["ready"]["clock"]["ns"] <= start["ns"] < end["ns"]
        and start["loop"] < end["loop"]
        and start["utc_ns"] < end["utc_ns"]
        and start["cpu_ns"] <= end["cpu_ns"],
        "measurement span",
    )
    for name in ("reports", "operations", "traffic"):
        for row in data.get(name, []):
            need(
                start["ns"] <= row["sent"] <= row["ack"] <= end["ns"],
                "RPC outside window",
            )
    plan = data["plan"]
    if plan["window"] in ("chain", "idle", "mixed", "smoke"):
        need(end["ns"] - start["ns"] >= int(plan["seconds"] * 1e9), "short measurement")
    if plan["window"] == "clock":
        need(
            end["utc_ns"] >= data["ready"]["due_wall_ns"] + plan["seconds"] * 10**9,
            "short time window",
        )
    return dict(
        seconds=(end["ns"] - start["ns"]) / 1e9,
        cpu_s=(end["cpu_ns"] - start["cpu_ns"]) / 1e9,
        skew_ms=(end["utc_ns"] - start["utc_ns"] - end["ns"] + start["ns"]) / 1e6,
        loop_minus_raw_ms=(
            end["loop"] - start["loop"] - (end["ns"] - start["ns"]) / 1e9
        )
        * 1000,
        timers_start=start["timers"],
        timers_end=end["timers"],
    )


def samples(service):
    counts = Counter(service["counts"])
    events = service["samples"]
    need(not service["dropped"] and events and service["progress"], "missing samples")
    need(all(b[0] >= a[0] for a, b in zip(events, events[1:])), "out-of-order clock")
    actual = Counter(e[1] for e in events)
    for kind in set(actual) | set(
        "applied tick notified picked checked reserved waiting retry authorized enqueued submitted spawned exited slot_free init complete abort limit_free".split()
    ):
        need(actual[kind] == counts[kind], "sample count mismatch")
    sequence = last = 0
    for event in events:
        if event[1] == "notified":
            sequence += 1
            need(event[5] == sequence, "notification sequence")
        if event[1] == "picked":
            need(last < event[5] <= sequence, "consumption sequence")
            last = event[5]
    return counts


def idle(data, counts):
    """Compare the real ticks with the event-loop clock, including its drift."""
    service = data["service"]
    plan = data["plan"]
    flows = data["ready"]["flows"]
    start, end = service["start"], service["end"]
    points = [
        (start["ns"], start["utc_ns"], start["loop"]),
        *service["clocks"],
        (end["ns"], end["utc_ns"], end["loop"]),
    ]
    need(
        len(points) > 2
        and all(b[0] > a[0] and b[2] > a[2] for a, b in zip(points, points[1:])),
        "missing loop samples",
    )
    ticks = [s for s in service["samples"] if s[1] == "tick"]
    keys = [token("/" + flow) for flow in flows]
    periods = (len(ticks) + len(keys) - 1) // len(keys)
    span = end["loop"] - start["loop"]
    interval = plan["interval"]
    require(
        periods
        and (periods - 1) * interval <= span <= periods * interval + 0.1
        and not counts["notified"]
        and not counts["picked"]
        and not counts["authorized"],
        "idle",
        "unexpected scan or wakeup",
    )
    for i, event in enumerate(ticks):
        ns = event[0]
        j = bisect_left(points, ns, key=lambda p: p[0])
        a, b = points[j - 1], points[j]
        offset = a[2] - start["loop"] + (ns - a[0]) * (b[2] - a[2]) / (b[0] - a[0])
        require(
            event[2] == keys[i % len(keys)]
            and abs(offset - (i // len(keys)) * interval) < 0.25,
            "idle",
            "unexpected tick",
        )
    full = plan["ancestors"] + plan["leaves"] - len(flows)
    minimum = periods - 1 if span - (periods - 1) * interval < 0.25 else periods
    require(
        minimum * full <= counts["visits"] <= periods * full
        and len(ticks) >= minimum * len(keys),
        "idle",
        "unexpected traversal",
    )


def resources(path, data):
    service = data["service"]
    ready = data["ready"]
    observations = [
        json.loads(line)
        for line in (path / "replay-resources.jsonl").read_bytes().splitlines()
    ]
    procs = [
        p for row in observations for p in row["processes"] if p["pid"] == ready["pid"]
    ]
    need(
        procs and len({p["start_ticks"] for p in procs}) == 1, "missing resource sample"
    )
    if data["plan"]["window"] in ("idle", "mixed", "chain"):
        need(len(procs) >= 55, "incomplete minute")
    interval = 5 if ready["paths"] and data["plan"]["window"] != "faults" else 100
    lag = distribution(max(0, gap / 1e6 - interval) for gap in service["progress"])
    ticks = [
        e[0] for e in service["samples"] if e[1] == "tick" and e[2] == token("/f000")
    ]
    gaps = [(b - a) / 1e9 for a, b in zip(ticks, ticks[1:])]
    return dict(
        rss_start_mib=procs[0]["rss_bytes"] / 2**20,
        rss_end_mib=procs[-1]["rss_bytes"] / 2**20,
        peak_mib=max(p["rss_bytes"] for p in procs) / 2**20,
        max_fds=max(p["fds"] for p in procs),
        peak_threads=max(p["threads"] for p in procs),
        loop_samples=lag["n"],
        lag_p99_ms=lag["p99"],
        lag_max_ms=lag["p100"],
        periods=len(ticks),
        min_gap_s=min(gaps, default=None),
        max_gap_s=max(gaps, default=None),
    )


def probe_evidence(path, data):
    source = read_json(path, "ping")
    start = data["service"]["start"]["ns"]
    check_probe(source, start / 1e9, data["plan"]["seconds"])
    queries = [row for row in data["traffic"] if row["kind"] == "query"]
    need(
        [r for r in data["traffic"] if r["kind"] == "ping"]
        == list(ping_rows(source, start)),
        "independent Ping mismatch",
    )
    for row in queries:
        need(
            not row["retries"]
            and row["rpc_calls"] == len(row["rpcs"]) == 1
            and row["rpcs"][0]["code"] == "OK"
            and row["sent"] == row["rpcs"][0]["start_ns"]
            and row["sent"] <= row["rpcs"][0]["end_ns"] <= row["ack"],
            "point read evidence",
        )


def service_log(path, data):
    """Each injected error has a known producer and target, never export the text."""
    expected = []
    if "fault" in data["plan"]:
        paths = data["ready"]["paths"][5:]
        expected = [
            ("tasks.shell job failed", paths[0], "synthetic definite rejection"),
            ("tasks.shell job failed", paths[1], "synthetic missing acknowledgement"),
            (
                "tasks.shell external submission result unknown",
                paths[1],
                "synthetic missing acknowledgement",
            ),
            (
                "server.handlers error handling RPC RunCommandComplete",
                paths[19],
                "attempt_mismatch",
            ),
            ("tasks.shell job failed", paths[20], "synthetic missing acknowledgement"),
            (
                "server.handlers error handling RPC RunCommandComplete",
                paths[20],
                "attempt_mismatch",
            ),
        ]
    names = ["replay-server.log"]
    if "fault" in data["plan"]:
        names.append("recovery.log")
    for name in names:
        with (path / name).open() as stream:
            rows = 0
            expected_trace = False
            for line in stream:
                rows += 1
                require(
                    " CRITICAL " not in line
                    and (expected_trace or not line.startswith("Traceback (")),
                    "log",
                    "service exception",
                )
                expected_trace = False
                if " ERROR " not in line:
                    continue
                error = line.split(" ERROR ", 1)[1]
                match = next(
                    (
                        x
                        for x in expected
                        if error.startswith(x[0]) and x[1] in error and x[2] in error
                    ),
                    None,
                )
                require(match is not None, "log", "unexpected service error")
                expected_trace = match[0].startswith("server.handlers ")
                expected.remove(match)
            need(rows, "empty service log")
    need(not expected, "missing fault log")
