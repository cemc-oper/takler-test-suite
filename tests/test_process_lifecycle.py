import asyncio
import json
import os
import subprocess
import sys

import pytest

from takler_test_suite.harness.lifecycle import Lifecycle, check_ports
from takler_test_suite.replay.driver import session


def report(path):
    return json.loads((path / "replay-lifecycle.json").read_text())


def test_no_readiness_has_separate_exit_and_unknown_port(tmp_path):
    async def run():
        with pytest.raises(RuntimeError, match="failed to start"):
            async with session(tmp_path, peer="takler_test_suite.nonexistent"):
                pytest.fail("peer did not start")

    asyncio.run(run())
    data = report(tmp_path)
    assert data["exited_before_ready"] and not data["passed"]
    assert data["returncode"] != 0 and data["process_gone"]
    assert data["port_free"] is None and not data["cleanup_verified"]
    assert data["errors"][0]["stage"] == "before_ready"


@pytest.mark.parametrize("cancel", [False, True])
def test_replay_loaded_libraries_and_observer_outcome(tmp_path, cancel):
    async def run():
        async with session(tmp_path) as driver:
            start = report(tmp_path)
            assert start["pid"] == driver.ready["pid"] != os.getpid()
            assert start["ports"] == [driver.ready["port"]]
            assert start["listeners"] and start["ticks"] > 0
            assert len(start["native_sha256"]) == 64
            assert not start["cleanup_verified"]
            if cancel:
                raise asyncio.CancelledError

    if cancel:
        with pytest.raises(asyncio.CancelledError):
            asyncio.run(run())
    else:
        asyncio.run(run())
    data = report(tmp_path)
    assert (
        data["exit"]["monotonic_ns"]
        > data["ready"]["monotonic_ns"]
        > data["start"]["monotonic_ns"]
    )
    assert bool(data["errors"]) == cancel
    assert data["passed"] is not cancel
    assert data["cleanup_verified"] and data["port_free"]


@pytest.mark.parametrize("lost", ["port", "process"])
def test_missing_evidence_blocks_cleanup(tmp_path, monkeypatch, lost):
    with subprocess.Popen(
        [sys.executable, "-c", "import sys; sys.stdin.read()"], stdin=subprocess.PIPE
    ) as child:
        life = Lifecycle(tmp_path / "owned.json", child.pid, "test", "python", [1234])
        child.communicate(timeout=3)
    if lost == "port":

        def unavailable(_):
            raise OSError("failure")

        monkeypatch.setattr(
            "takler_test_suite.harness.lifecycle.listeners", unavailable
        )
        free = check_ports(life)
    else:
        life.data["ticks"] = None
        free = True
    assert not life.finish(child.returncode, free=free, forced=False)
    assert not life.data["passed"]
