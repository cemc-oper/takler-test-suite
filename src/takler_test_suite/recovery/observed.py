"""Bind existing controlled Shell witnesses without using checkpoint identities as evidence."""

from hashlib import sha256
from pathlib import Path

from ..harness.runtime import require
from ..harness.security import secure
from .local import process_unit
from .operator import approve, inventory, resume
from .receipts import Journal, Ticket, read_history


def prepare(evidence, service):
    from takler_core_native import SERVICE_API

    require(SERVICE_API in (9, 10), "Unknown recovery pairing")
    service.receipts = None
    if SERVICE_API == 9:
        return
    secure(evidence, service)
    source = evidence.directory / "receipts.json"
    service.receipts = Journal(
        source, scope=evidence.directory.name, submitter="controlled"
    )
    service.observed = {}
    service.recovery = dict(
        receipt_file=str(source), scope=service.receipts.scope, submitter="controlled"
    )


def started(jobs, path, generation, attempt):
    """Reconstruct the ordered submission record from the script and PID witness."""
    service = jobs.service
    if service.receipts is None:
        return
    key = jobs.key(path, attempt)
    item = jobs.intervals[key]
    pid = item["pid"]
    unit = process_unit(pid)
    require(
        unit.endswith(":" + str(item["start_ticks"]))
        and key not in service.observed
        and (jobs.data / (key + ".pid")).read_text().strip() == str(pid),
        "Unbound process",
    )
    scripts = list(jobs.evidence.directory.rglob(f"*.job{attempt}"))
    require(
        len(scripts) == 1 and attempt.encode() in scripts[0].read_bytes(),
        "Missing script",
    )
    target = Ticket(path, generation, attempt)
    service.observed[key] = (target, str(pid), unit)
    service.receipts.append(
        target, "intent", proof=sha256(scripts[0].read_bytes()).hexdigest()
    )
    for event, proof in [("accepted", unit), ("started", item["first_seen_ns"])]:
        service.receipts.append(target, event, job=str(pid), unit=unit, proof=proof)


def active(jobs, view, *paths):
    for path in paths:
        item = view[path]
        runtime = item["groups"]["runtime"]
        started(
            jobs, path, item["summary"]["definition_generation"], runtime["attempt_id"]
        )


def finished(jobs, key):
    service = jobs.service
    if service.receipts is None:
        return
    target, pid, unit = service.observed[key]
    out = Path(jobs.outputs[key]).read_bytes()
    require(
        "exit_upper_ns" in jobs.intervals[key]
        and out.splitlines().count(f"SCN05_OK {target.path} {target.attempt}".encode())
        == 1,
        "Unverified terminal product",
    )
    service.receipts.append(
        target, "completed", job=pid, unit=unit, proof=sha256(out).hexdigest()
    )


def fence(jobs):
    service = jobs.service
    journal = service.receipts
    if journal is None:
        return
    require(
        service.process is None and set(service.observed) == set(jobs.intervals),
        "Missing job or live submitter",
    )
    service.expect_recovery = True
    journal.snapshot(fenced=True)
    require(
        read_history(journal.path, scope=journal.scope, submitter=journal.submitter)
        == journal.records,
        "Corrupt job history",
    )


def confirm(service):
    journal = service.receipts
    if journal is None:
        return
    resume(service, held=True)
    journal.snapshot(fenced=True)
    view = inventory(service)
    require(
        len(view["entries"]) == len(service.observed)
        and view["through"] == len(journal.records)
        and not view["unresolved"],
        "Incomplete controlled-job coverage",
    )
    result = approve(service, view)
    service.evidence.write_json("recovery-approval.json", result)
