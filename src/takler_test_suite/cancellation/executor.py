"""Cross-check the product supervisor using the test process's own kernel handles."""

from contextlib import contextmanager
import ctypes
import json
import os
import select
import signal

from ..harness.handoff import clocks, pidfd_open, process_identity
from ..harness.runtime import require, wait_for
from ..paths import ASSETS
from ..recovery.local import submit
from ..recovery.receipts import publish

SCRIPTS = ASSETS / "cancellation"


def tell(job, text):
    process = job.process
    require(job.alive(), "Reporting job already gone")
    process.stdin.write(text + "\n")
    process.stdin.flush()
    require(
        select.select([process.stdout], [], [], 15)[0],
        "Child held while awaiting reply",
    )
    return process.stdout.readline().strip()


def report(job, name):
    response = tell(job, "report_" + name if name in {"complete", "abort"} else name)
    require(
        response == name and job.alive(),
        f"Child did not receive {name} acknowledgement while still alive",
    )


@contextmanager
def supervised(case, target, *, controlled=True):
    # This is the executor integration under test. The process identity,
    # receipt history, CLI output and token accounting are checked separately.
    from takler.server.connect_config import RecoverySettings
    from takler.server.recovery.local import manage

    with submit(
        case.journal, target, worker=SCRIPTS / "worker.py", env=case.service.env
    ) as job:
        if not controlled:
            yield job, None
            return
        settings = RecoverySettings(**case.service.recovery)
        with manage(settings, target, target.ticket, job.process) as unit:
            require(job.unit == unit.unit, "Different supervised process")
            yield job, unit


def exited(job, unit, kind):
    if kind == "terminate":
        job.process.wait(timeout=6)
        require(
            job.process.returncode == -signal.SIGTERM
            and select.select([job.fd], [], [], 0)[0]
            and not (job.directory / "product").exists(),
            "No independent termination witness",
        )
        job.observed.update(exit=clocks(), code=job.process.returncode, product=False)
        publish(job.directory / "kernel-exit.json", json.dumps(job.observed).encode())
        job.receipt("terminated", job.observed)
    else:
        job.finish(kind)
    actual = {"complete": "completed", "abort": "failed", "terminate": "terminated"}[
        kind
    ]
    if unit:
        require(unit.exited() == actual, "Uncorroborated process outcome")
    return actual


@contextmanager
def descendant(job):
    # Take responsibility only for the child in this private process group.
    libc = ctypes.CDLL(None, use_errno=True)
    previous = ctypes.c_int()
    require(
        libc.prctl(37, ctypes.byref(previous), 0, 0, 0) == 0
        and libc.prctl(36, 1, 0, 0, 0) == 0,
        "Linux child subreaper unavailable",
    )
    child = None
    fd = None
    done = False

    def release():
        nonlocal done
        (job.directory / "release").touch()
        require(select.select([fd], [], [], 5)[0], "Descendant did not leave group")
        pid, status = os.waitpid(child, 0)
        done = True
        require(
            pid == child and os.waitstatus_to_exitcode(status) == 0,
            "Unexpected descendant exit",
        )
        publish(
            job.directory / "child-exit.json",
            json.dumps(dict(pid=pid, exit=clocks())).encode(),
        )

    try:
        child = int(tell(job, "spawn"))
        fd = pidfd_open(child)
        wait_for(
            "descendant birth",
            lambda: (job.directory / "full-child").exists(),
            timeout=5,
            interval=0.02,
        )
        require(
            os.getpgid(child) == job.process.pid
            and process_identity(child)
            and int((job.directory / "full-child").read_text()) == child,
            "Unowned descendant",
        )
        publish(
            job.directory / "child-birth.json",
            json.dumps(dict(pid=child, born=clocks(), group=job.process.pid)).encode(),
        )
        yield fd, release
    finally:
        try:
            if not done and fd is not None:
                if job.alive():
                    job.process.kill()
                    job.process.wait(timeout=5)
                release()
        finally:
            if fd is not None:
                os.close(fd)
            require(
                libc.prctl(36, previous.value, 0, 0, 0) == 0,
                "Failed to release child subreaper",
            )
