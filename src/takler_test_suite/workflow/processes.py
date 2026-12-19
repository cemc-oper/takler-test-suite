"""Collect the kernel exit status of the local scripts after Orvix returns."""

import ctypes
import os
from pathlib import Path
import shlex
import sys
import time

import yaml

from ..harness.jobs import process_identity
from ..harness.runtime import EnvironmentBlocked, require, wait_for

_PR_SET_CHILD_SUBREAPER = 36
_PR_GET_CHILD_SUBREAPER = 37


def _children():
    children = Path(f"/proc/self/task/{os.getpid()}/children")
    return {int(pid) for pid in children.read_text().split()}


def adopt(service):
    """Adopt only orphaned descendants of this single-case Linux runner."""
    if not sys.platform.startswith("linux") or not Path("/proc/self/stat").is_file():
        raise EnvironmentBlocked(
            "EXE-004 needs Linux process identities and subreaping"
        )
    try:
        service.previous_children = _children()
    except OSError as exc:
        raise EnvironmentBlocked("EXE-004 needs Linux child process tracking") from exc
    prctl = ctypes.CDLL(None, use_errno=True).prctl
    old = ctypes.c_int()
    if prctl(_PR_GET_CHILD_SUBREAPER, ctypes.byref(old), 0, 0, 0) or prctl(
        _PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0
    ):
        raise EnvironmentBlocked("Cannot collect local job exit codes")
    service.previous_subreaper = old.value
    service.job_exits = {}


def enable(service):
    adopt(service)
    # Only change this peer's entry point. The actual operator and child
    # binaries, command handlers, core and Orvix launcher stay in use.
    launch = service.directory / "peer"
    launch.mkdir(mode=0o700)
    (launch / "takler-client-py").symlink_to(service.bin / "takler-client-py")
    entry = launch / "takler-server"
    entry.write_text(
        "#!/bin/sh\nexec "
        + shlex.quote(sys.executable)
        + ' -B -m takler_test_suite.workflow.peer "$@"\n'
    )
    entry.chmod(0o700)
    service.bin = launch


def reap(service, key, interval):
    if key in service.job_exits:
        return service.job_exits[key]
    pid = interval["pid"]

    # Match the PID and recorded start tick even while the process is a zombie.
    def ended():
        stat = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
        require(
            int(stat[19]) == interval["start_ticks"],
            "Process identity changed before waitpid",
        )
        if int(stat[1]) != os.getpid():
            return None
        owner, status = os.waitpid(pid, os.WNOHANG)
        return (owner, status) if owner == pid else None

    owner, status = wait_for("adopted script exit", ended, timeout=5, interval=0.01)
    result = dict(
        pid=owner,
        start_ticks=interval["start_ticks"],
        code=os.waitstatus_to_exitcode(status),
        reaped_ns=time.clock_gettime_ns(time.CLOCK_BOOTTIME),
    )
    service.job_exits[key] = result
    require(
        process_identity(pid) != interval["start_ticks"], "Owned script still running"
    )
    return result


def check_children(evidence, service):
    require(not (_children() - service.previous_children), "Uncollected descendants")
    evidence.report["descendants_collected"] = True


def _drain(evidence, service):
    # A failed Init can exit before the job publishes its PID file. Wait for
    # actual children named in this run's local receipts. Never signal a PID
    # read from disk, reap a pre-existing child or use a process-wide wait.
    def finished():
        pending = _children() - service.previous_children
        if not pending:
            return True
        for path in evidence.directory.rglob("*.info.yaml"):
            info = yaml.safe_load(path.read_bytes())
            if info.get("scheduler") != "local":
                continue
            pid = int(info["job_id"])
            if pid in pending and os.waitpid(pid, os.WNOHANG)[0] == pid:
                pending.remove(pid)
                evidence.record("unobserved_local_exit", pid=pid)
        return not pending and not (_children() - service.previous_children)

    wait_for(
        "final local descendants",
        finished,
        timeout=service.control_timeouts["job"],
        interval=0.05,
    )
    check_children(evidence, service)


def cleanup(evidence, service):
    """Called by the catalog runner after it has closed its listeners."""
    if not hasattr(service, "previous_subreaper"):
        return
    try:
        jobs = getattr(service, "workflow_jobs", None)
        try:
            if jobs is not None:
                (jobs.data / "stop").touch()
                for key, interval in jobs.intervals.items():
                    reap(service, key, interval)
                require(not jobs.live_processes(), "Owned processes remain")
        finally:
            evidence.write_json("kernel-exits.json", service.job_exits)
            _drain(evidence, service)
    finally:
        error = ctypes.CDLL(None, use_errno=True).prctl(
            _PR_SET_CHILD_SUBREAPER, service.previous_subreaper, 0, 0, 0
        )
        require(error == 0, "Cannot restore the process collection policy")
