"""Verify one selected file per clean process on a private, isolated copy."""

from hashlib import sha256
import json
import os
from pathlib import Path
from resource import getrusage, RUSAGE_SELF
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory

from takler.core import Bunch
from takler.server.checkpoint import CheckpointManager, CheckpointTrace
from takler.server.scheduler import Scheduler

from ..harness.monitoring.evidence import require
from ..harness.monitoring.matrix_traffic import read
from ..replay.clock import monotonic_ns
from .ledger import reconstruct
from .oracle import check_file, restored
from .peer import identify

MODES = ("primary", "backup", "corrupt")


def original(root, mode):
    require(mode in MODES, "unknown selection")
    checkpoint = read(root, "checkpoint")
    final = mode == "primary"
    row = checkpoint["stop" if final else "window"]
    path = root / ("state.check" if final else "state.check.b")
    seq = 1 + int(final and checkpoint["window"] is not None)
    require(row and identify(path) == row["file"], "wrong original")
    ledger = read(root, "commits")
    point = ledger["saves"][seq - 1]
    events = [r for r in checkpoint["trace"]["events"] if r["sequence"] == seq]
    pins = [r for r in events if r["stage"] == "pinned"]
    require(
        len(pins) == 1
        and ledger["run"] == root.name == checkpoint["trace"]["run"]
        and point["sequence"] == seq
        and point["saved_at"] == pins[0]["saved_at"]
        and point["serial"] == pins[0]["core_serial"]
        and point["version"] == pins[0]["state_version"] == pins[0]["public_revision"]
        and pins[0]["raw_ns"] <= point["ns"] <= row["end"],
        "pin does not match ledger",
    )
    raw = (root / f"expected-{seq}.json").read_bytes()
    require(sha256(raw).hexdigest() == point["sha256"], "unsealed reference")
    return path, row["file"], point, json.loads(raw), reconstruct(ledger, point)


def verify(root, mode):
    begin = monotonic_ns()
    path, file, point, expected, states = original(root, mode)
    source = "primary" if mode == "primary" else "backup"
    with TemporaryDirectory(dir=root) as folder:
        main = Path(folder) / "selected"
        copied = main if source == "primary" else Path(str(main) + ".b")
        shutil.copyfile(path, copied)
        copied.chmod(0o600)
        if mode == "corrupt":
            main.write_bytes(b'{"format_version":3')
        require(identify(copied)["sha256"] == file["sha256"], "changed copy")
        doc = json.loads(copied.read_bytes())
        result = check_file(doc, point, expected, states)
        del expected, states
        b = Bunch()
        scheduler = Scheduler(b)
        try:
            m = CheckpointManager(
                b,
                main,
                expect_recovery=True,
                expected_sha256=file["sha256"],
                trace=CheckpointTrace(root.name),
            )
            m.query_scheduler = scheduler
            start = monotonic_ns()
            require(m.restore(), "empty recovery")
            complete = monotonic_ns()
            status = scheduler.run_request_server_status(None)
            held = (
                status.status == "halted"
                and "recovery" in status.halt_causes
                and status.restore_summary["source"] == source
                and status.restore_summary["in_flight_count"] == result["in_flight"]
            )
            require(held, "restore status unavailable")
            loaded = monotonic_ns()
            require(
                m.recovery_source.source == source
                and m.recovery_source.sha256 == file["sha256"]
                and m.restore_summary["in_flight_count"] == result["in_flight"],
                "wrong selected version",
            )
            restored(doc, b)
            trace = m.trace.snapshot()
            require(
                not trace["dropped"]
                and any(i["stage"] == "selected" for i in trace["events"]),
                "missing restore clock",
            )
        finally:
            scheduler.query_service.close()
    require(identify(path) == file, "original was changed")
    return dict(
        run=root.name,
        sequence=point["sequence"],
        mode=mode,
        source=source,
        sha256=file["sha256"],
        pid=os.getpid(),
        begin=begin,
        start=start,
        loaded=loaded,
        restored=complete,
        held=held,
        end=monotonic_ns(),
        rss=getrusage(RUSAGE_SELF).ru_maxrss * 1024,
        trace=trace,
        **result,
    )


def launch(root, mode):
    begin = monotonic_ns()
    with (root / f"readback-{mode}.log").open("xb") as log:
        subprocess.run(
            [
                sys.executable,
                "-B",
                "-m",
                "takler_test_suite.checkpoints.readback",
                str(root.resolve()),
                mode,
            ],
            check=True,
            stdout=log,
            stderr=subprocess.STDOUT,
            timeout=300,
        )
    data = read(root, "readback-" + mode)
    require(
        begin <= data["begin"] < data["end"] <= monotonic_ns()
        and data["pid"] != os.getpid(),
        "not a fresh process",
    )
    return data


def run(root, *, exercise_fallback=False):
    modes = ["primary"]
    if read(root, "checkpoint")["window"]:
        modes.append("backup")
        if exercise_fallback:
            modes.append("corrupt")
    return {name: launch(root, name) for name in modes}


STAGES = """request read_candidate read decode decoded reconstruct restore_schema restore_definition
restore_validate restore_runtime restore_references restore_bindings restore_index reconstructed selected returned"""


def audit(root, *, exercise_fallback=False):
    checkpoint = read(root, "checkpoint")
    ledger = read(root, "commits")
    writer = checkpoint["trace"]["events"][0]["pid"]
    last = checkpoint["stop"]["end"]
    pids = {writer}
    modes = ["primary"]
    if checkpoint["window"]:
        modes.append("backup")
        if exercise_fallback:
            modes.append("corrupt")
    require(
        len(ledger["saves"]) == 1 + int(bool(checkpoint["window"]))
        and ledger["run"] == root.name,
        "different references",
    )
    result = {}
    for mode in modes:
        sample = read(root, "readback-" + mode)
        final = mode == "primary"
        source = "primary" if final else "backup"
        point = ledger["saves"][-1 if final else 0]
        expected = root / f"expected-{point['sequence']}.json"
        file = checkpoint["stop" if final else "window"]["file"]
        trace = sample["trace"]
        events = trace["events"]
        stages = STAGES.split()
        if mode == "corrupt":
            stages[1:1] = ["read_candidate", "read", "decode"]
        require(
            sample["run"] == trace["run"] == root.name
            and not trace["dropped"]
            and sample["mode"] == mode
            and sample["source"] == source
            and sample["sha256"] == file["sha256"]
            and sample["sequence"] == point["sequence"]
            and sha256(expected.read_bytes()).hexdigest() == point["sha256"]
            and sample["pid"] not in pids
            and all(
                e["pid"] == sample["pid"]
                and e["run"] == root.name
                and e["entry"] == "restore"
                for e in events
            )
            and [e["stage"] for e in events] == stages
            and events[-2]["source"] == source
            and all(a["raw_ns"] <= b["raw_ns"] for a, b in zip(events, events[1:]))
            and last
            < sample["begin"]
            <= sample["start"]
            <= events[0]["raw_ns"]
            < events[-1]["raw_ns"]
            <= sample["loaded"]
            <= sample["end"],
            "readback clock, process, source or file mismatch",
        )
        require(
            len(ledger["initial"]) == sample["tracked"] <= sample["nodes"]
            and 0 <= sample["in_flight"] <= sample["nodes"],
            "readback counts",
        )
        if (root / "ready.json").is_file():
            require(
                sample["nodes"] == read(root, "ready")["nodes"] + 1, "incomplete tree"
            )
        pids.add(sample["pid"])
        last = sample["end"]
        result[mode] = dict(
            **{
                k: sample[k]
                for k in (
                    "sequence",
                    "nodes",
                    "in_flight",
                    "limits",
                    "tokens",
                    "tracked",
                    "rss",
                )
            },
            ms=(sample["loaded"] - sample["start"]) / 1e6,
            total_ms=(sample["end"] - sample["begin"]) / 1e6,
            stages_ms={
                e["stage"]: (e["raw_ns"] - sample["start"]) / 1e6 for e in events
            },
        )
    return result


if __name__ == "__main__":
    os.umask(0o077)
    directory = Path(sys.argv[1])
    mode = sys.argv[2]
    result = verify(directory, mode)
    with (directory / f"readback-{mode}.json").open("x") as target:
        json.dump(result, target)
