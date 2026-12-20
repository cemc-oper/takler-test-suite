import os
import subprocess
import time

import pytest

from takler_test_suite.harness.handoff import (
    ExitWitness,
    boot,
    classify,
    clock_changes,
    clocks,
)
from takler_test_suite.harness.jobs import process_identity, peak
from takler_test_suite.harness.runtime import RunError


def interval(start, first, last, end):
    return dict(
        bound_start_ns=start,
        first_seen_ns=first,
        last_alive_ns=last,
        bound_exit_ns=end,
        identity_verified=True,
    )


@pytest.mark.parametrize(
    ("b", "answer"),
    [
        (interval(6, 7, 9, 10), "separated"),
        (interval(5, 6, 9, 10), "separated"),
        (interval(3, 4, 9, 10), "unknown"),
        (interval(1, 2, 9, 10), "overlap"),
        ({}, "unknown"),
        (dict(interval(6, 7, 9, 10), identity_verified=False), "unknown"),
        (interval(6, 5, 9, 10), "unknown"),
    ],
)
def test_half_open_bounds(b, answer):
    assert classify(interval(0, 1, 4, 5), b) == answer


def test_clock_discontinuities_only_affect_realtime_evidence():
    samples = [
        dict(monotonic_ns=m, utc_ns=u, uncertainty_ns=1)
        for m, u in [(0, 59), (2, 61), (4, 59), (6, 61), (8, 128), (110, 230)]
    ]
    assert clock_changes(samples, step_ns=3, gap_ns=10) == [
        "missing_sample",
        "utc_reversal",
        "utc_step",
    ]
    assert clock_changes(samples[:2], step_ns=3, gap_ns=10) == []
    assert "monotonic_reversal" in clock_changes(samples[::-1], step_ns=3, gap_ns=10)
    assert clocks()["uncertainty_ns"] >= 0


@pytest.mark.parametrize("overlap", [True, False])
def test_real_exit_and_excess_concurrency(tmp_path, overlap):
    watcher = ExitWitness(tmp_path)
    records = {}
    children = []

    def start(name):
        path = tmp_path / ("shell.job" + name)
        path.write_text("read -r finish\n")
        proc = subprocess.Popen(["bash", str(path)], stdin=subprocess.PIPE)
        children.append(proc)
        ticks = process_identity(proc.pid)
        item = records[name] = dict(
            pid=proc.pid,
            start_ticks=ticks,
            start_floor_ns=ticks * 10**9 // os.sysconf("SC_CLK_TCK"),
            first_seen_ns=boot(),
        )
        watcher.bind("shell." + name, item, process_identity)
        return proc

    def sample():
        time.sleep(0.01)
        for item in records.values():
            if "bound_exit_ns" not in item:
                now = boot()
                assert process_identity(item["pid"]) == item["start_ticks"]
                item["last_alive_ns"] = now

    def end(name, proc):
        proc.communicate(b"exit\n", timeout=2)
        watcher.wait(1)
        watcher.finish(records[name], boot())

    try:
        a = start("a")
        if not overlap:
            sample()
            end("a", a)
        b = start("b")
        sample()
        if overlap:
            end("a", a)
        end("b", b)
        assert classify(records["a"], records["b"]) == (
            "overlap" if overlap else "separated"
        )
        assert peak(records, "bound_start_ns", "bound_exit_ns") == 1 + overlap
        assert peak(records, "first_seen_ns", "last_alive_ns") == 1 + overlap
        assert not watcher.active
    finally:
        watcher.close()
        for proc in children:
            if proc.poll() is None:
                proc.kill()
                proc.wait()


def test_reused_pid_and_wrong_script_are_not_bound(tmp_path):
    script = tmp_path / "x.jobattempt"
    script.write_text("read -r finish\n")
    watcher = ExitWitness(tmp_path)
    with subprocess.Popen(["bash", str(script)], stdin=subprocess.PIPE) as proc:
        try:
            item = dict(pid=proc.pid, start_ticks=process_identity(proc.pid))
            with pytest.raises(RunError, match="identity changed"):
                watcher.bind("x.attempt", item, lambda _pid: item["start_ticks"] + 1)
            with pytest.raises(RunError, match="unique"):
                watcher.bind("x.other", item, process_identity)
            assert not watcher.active
        finally:
            proc.communicate(b"exit\n", timeout=2)


def test_orvix_local_pair_requires_the_original_script(tmp_path):
    script = tmp_path / "run.job123.submit"
    script.write_text("read -r finish\n")
    watcher = ExitWitness(tmp_path)
    with subprocess.Popen(["bash", str(script)], stdin=subprocess.PIPE) as proc:
        try:
            item = dict(
                pid=proc.pid, start_ticks=process_identity(proc.pid), start_floor_ns=0
            )
            with pytest.raises(RunError, match="identity changed"):
                watcher.bind("run.123", item, process_identity)
            script.with_suffix("").touch()
            watcher.bind("run.123", item, process_identity)
            assert item["script"] == script.name
        finally:
            watcher.close()
            proc.communicate(b"exit\n", timeout=2)
