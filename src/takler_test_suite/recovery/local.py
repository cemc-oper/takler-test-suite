"""External submission fixture. No Takler modules or scheduler state are used."""

from contextlib import contextmanager
import json
import os
from pathlib import Path
import select
import subprocess
import sys

from ..harness.handoff import clocks, pidfd_open, process_identity
from ..harness.runtime import require
from ..paths import ASSETS
from .receipts import publish


def process_unit(pid):
    start = process_identity(pid)
    require(start is not None, "Missing original job process")
    return (
        f"{Path('/proc/sys/kernel/random/boot_id').read_text().strip()}:{pid}:{start}"
    )


class Job:
    def __init__(self, process, directory, target, journal, fd):
        self.process = process
        self.fd = fd
        self.directory = directory
        self.target = target
        self.journal = journal
        self.unit = process_unit(process.pid)
        self.job = str(process.pid)
        self.observed = {"start": clocks(), "unit": self.unit, "job": self.job}
        require(os.getpgid(process.pid) == process.pid, "Unowned process group")
        require(
            select.select([process.stdout], [], [], 5)[0]
            and process.stdout.readline() == "ready\n",
            "No process birth witness",
        )
        birth = json.loads((directory / "birth").read_text())
        require(
            birth == {"pid": process.pid, "attempt": target.attempt}
            and process_unit(process.pid) == self.unit,
            "Wrong child birth record",
        )
        publish(directory / "kernel-birth.json", json.dumps(self.observed).encode())
        self.receipt("accepted", birth)
        self.receipt("started", self.unit)

    def receipt(self, event, proof, *, operation=""):
        return self.journal.append(
            self.target,
            event,
            proof=proof,
            operation=operation,
            unit=self.unit,
            job=self.job,
        )

    def alive(self):
        return (
            not select.select([self.fd], [], [], 0)[0]
            and process_unit(self.process.pid) == self.unit
        )

    def finish(self, result):
        require(result in ("complete", "abort") and self.alive(), "Job not available")
        self.process.communicate(result + "\n", timeout=5)
        require(
            select.select([self.fd], [], [], 0)[0]
            and self.process.returncode == (0 if result == "complete" else 7),
            "Wrong kernel exit",
        )
        product = self.directory / "product"
        require(
            product.read_text() == self.target.attempt + "\n"
            if result == "complete"
            else not product.exists(),
            "Product mismatch",
        )
        self.observed.update(
            exit=clocks(), code=self.process.returncode, product=product.exists()
        )
        publish(self.directory / "kernel-exit.json", json.dumps(self.observed).encode())
        self.receipt("completed" if result == "complete" else "failed", self.observed)


@contextmanager
def submit(journal, target, *, worker=None, env=None):
    # The operation is durable before the fixture accepts a job. A failed
    # handshake intentionally leaves an intent for the recovery check.
    require(
        Path(target.ticket).name == target.ticket
        and target.ticket not in ("", ".", ".."),
        "Invalid ticket path",
    )
    directory = journal.path.parent / target.ticket
    directory.mkdir(mode=0o700)
    journal.append(target, "intent", proof=target.ticket)
    process = subprocess.Popen(
        [
            sys.executable,
            "-IB",
            str(worker or ASSETS / "recovery/worker.py"),
            target.attempt,
        ],
        env=env,
        text=True,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        start_new_session=True,
        cwd=directory,
    )
    try:
        fd = pidfd_open(process.pid)
        try:
            yield Job(process, directory, target, journal, fd)
        finally:
            os.close(fd)
    finally:
        if process.poll() is None:
            process.kill()
        process.wait(timeout=5)
        publish(
            directory / "reaped.json",
            json.dumps({"returncode": process.returncode, "at": clocks()}).encode(),
        )
        process.stdin.close()
        process.stdout.close()
        # A cleanup kill is deliberately never recorded as a product outcome.
