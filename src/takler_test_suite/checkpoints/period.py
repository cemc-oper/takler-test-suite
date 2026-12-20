"""Exercise the real periodic writer, an independent submitter and a live handoff."""

import json
import os
from pathlib import Path
import time
from unittest.mock import patch
from uuid import uuid4

from takler.core import Flow

from ..harness.online import snapshot, write_definition
from ..harness.recovery import status
from ..harness.runtime import require, wait_for
from ..harness.security import secure
from ..paths import ASSETS
from ..recovery.boundaries import crash
from ..recovery.inputs import A, B
from ..recovery.local import submit
from ..recovery.matrix import child, entry
from ..recovery.operator import approve, call, inventory, resume
from ..recovery.receipts import Journal, Ticket, publish, read_history
from .peer import identify

MODES = ("normal", "error", "slow", "fallback", "held")
COUNTS = {name: 3 if name == "error" else 2 for name in MODES}
PREFLIGHT = 10


def now():
    return time.clock_gettime_ns(time.CLOCK_MONOTONIC_RAW)


def prepare(evidence, service, mode):
    require(mode in MODES, "unknown periodic group")
    root = evidence.directory
    secure(evidence, service)
    service.journal = Journal(
        root / "receipts.json", scope=root.name, submitter="controlled"
    )
    service.period = mode
    service.server_script = ASSETS / "checkpoints/periodic.py"
    service.checkpoint_interval = (
        PREFLIGHT if os.environ.get("SCENARIO_PERIOD_PREFLIGHT") == "1" else None
    )
    service.env.update(
        SCENARIO_PERIOD_DIR=str(root),
        SCENARIO_PERIOD_MODE=mode,
        SCENARIO_PERIOD_BOOT="1",
    )


def wait(service, name, seconds=10):
    path = service.directory / f"{service.generation}-{name}.json"

    def probe():
        require(service.process.poll() is None, "unexpected server exit")
        return json.loads(path.read_bytes()) if path.is_file() else None

    return wait_for(name, probe, timeout=seconds, interval=0.05)


def job(service, path):
    binding = wait(service, "binding-" + path.rsplit("/", 1)[1])
    require(binding["status"] == "submitted", "unexpected authorization status")
    task = Ticket(path, binding["generation"], binding["attempt"])
    return submit(service.journal, task), json.dumps(binding).encode()


def capture(service, records):
    def write(kind, call, **fields):
        start = now()
        call()
        records["writes"].append(dict(id=kind, start=start, ack=now(), **fields))

    evidence = service.evidence
    flow = Flow("source")
    flow.add_limit("work", 1)
    owner = flow.add_task("a")
    owner.add_meter("step", 0, 10)
    owner.add_in_limit("work")
    rival = flow.add_task("b")
    rival.add_trigger("./a == complete")
    rival.add_in_limit("work")
    doc = write_definition(evidence, flow)
    write("load", lambda: service.client("load", str(doc)))
    write("begin", lambda: service.client("begin", "source"))
    running, raw = job(service, A)
    return running, raw


def cycles(service, records, job, raw):
    mode = service.period
    evidence = service.evidence
    accepted = service.journal.records[1]
    require(accepted["event"] == "accepted" and job.alive(), "missing acceptance")
    records["writes"].append(dict(id="accepted", ack=now()))
    start = now()
    child(service, raw, "init", "--task-id", job.job)
    records["writes"].append(dict(id="init", start=start, ack=now()))

    def meter(number):
        start = now()
        child(
            service, raw, "meter", "--meter-name", "step", "--meter-value", str(number)
        )
        records["writes"].append(
            dict(id="meter-" + str(number), value=number, start=start, ack=now())
        )

    loop = wait(service, "loop")
    meter(1)
    for n in range(1, COUNTS[mode] + 1):
        result = wait(service, "period-" + str(n), seconds=loop["interval"] + 180)
        ok = not (mode == "error" and n == 2)
        require(
            result["ok"] is ok and job.alive(), "unexpected periodic result or job exit"
        )
        check = status(evidence, service, "period-" + str(n))
        require(
            ("checkpoint_failure" in check["halt_causes"]) != ok,
            "incorrect failure hold",
        )
        file = service.checkpoint
        require(identify(file)["sha256"] == result["primary"], "changed primary")
        publish(evidence.directory / f"period-{n}.check", file.read_bytes())
        meter(n + 1)
    if mode == "normal":
        records["points"]["fault"] = now()
        service.stop()
    else:
        kill = service.process.kill

        def signal():
            records["points"]["fault"] = now()
            kill()
            records["points"]["sent"] = now()

        with patch.object(service.process, "kill", signal):
            crash(service)
    records["points"]["stopped"] = now()
    require(job.alive(), "lost independent job")
    for label, suffix in (("primary", ""), ("backup", ".b")):
        path = Path(str(service.checkpoint) + suffix)
        records[label] = identify(path)
        publish(evidence.directory / (label + ".check"), path.read_bytes())
    if mode == "fallback":
        publish(service.checkpoint, b'{"truncated":')
    if mode == "normal":
        # The clean handoff covers writes through the last successful publication.
        records["points"]["handoff"] = records["points"]["stopped"]


def restart(service, records, original, raw):
    times = records["points"]
    mode = service.period
    source = "backup" if mode == "fallback" else "primary"
    journal = service.journal
    journal.snapshot(fenced=mode != "held")
    publish(service.directory / "frozen-receipts.json", journal.path.read_bytes())
    service.recovery = dict(
        receipt_file=str(journal.path), scope=journal.scope, submitter=journal.submitter
    )
    service.expect_recovery = True
    service.env["SCENARIO_PERIOD_BOOT"] = "2"
    if mode != "error":
        service.checkpoint_interval = None
    times["restart"] = now()
    service.start()
    times["ping"] = now()
    evidence = service.evidence
    checked = status(evidence, service, "held")
    first = snapshot(evidence, service, "restored")
    require(
        checked["status"] == "halted"
        and "recovery" in checked["halt_causes"]
        and first[A]["summary"]["status"] == "active"
        and first[A]["groups"]["runtime"]["attempt_id"] == original.target.attempt
        and first[B]["summary"]["status"] == "queued"
        and original.alive(),
        "recovery not safely queryable",
    )
    times["queryable"] = now()
    resume(service, held=True)
    view = inventory(service)
    evidence.write_json("initial-review.json", view)
    require(
        view["selected"]["source"] == source
        and view["selected"]["sha256"] == records[source]["sha256"],
        "wrong recovery source",
    )
    require(
        read_history(
            journal.path,
            scope=journal.scope,
            submitter=journal.submitter,
            require_fence=mode != "held",
        )
        == journal.records,
        "external evidence changed",
    )
    if mode == "held":
        require(
            "submitter_unfenced" in view["issues"] and view["unresolved"],
            "unfenced writer trusted",
        )
        time.sleep(2)
        resume(service, held=True)
        require(
            original.alive() and not (evidence.directory / "2-binding-b.json").exists(),
            "premature release",
        )
        times["observed_until"] = now()
        records["blocked"] = "submitter_unfenced"
        # A planned fixture completion after observation, still under protection.
        original.finish("complete")
        child(service, raw, "complete")
        resume(service, held=True)
        return
    entry(view, "live")
    require(not view["unresolved"] and original.alive(), "external review not complete")
    if mode == "error":
        # The successful retry pinned the earlier failure hold. Publication
        # cleared it in the old process only. The new server needs its own
        # successful save before a fresh confirmation is allowed.
        require(
            set(checked["halt_causes"]) == {"checkpoint_failure", "recovery"},
            "missing saved failure",
        )
        failed = call(
            service,
            "confirm",
            expected=33,
            operation=str(uuid4()),
            **{k: view[k] for k in ("session", "revision", "manifest", "evidence")},
        )
        require(failed["code"] == "checkpoint_failed", "confirmed before repair")
        times["blocked_confirm"] = now()
        loop = wait(service, "loop")
        retry = wait(service, "period-1", seconds=loop["interval"] + 120)
        require(retry["ok"] and original.alive(), "repair failed")
        publish(service.directory / "repaired.check", service.checkpoint.read_bytes())
        repaired = resume(service, held=True)
        evidence.write_json("repair.status.json", repaired)
        require(
            set(repaired["halt_causes"]) == {"recovery"},
            "repair lost recovery protection",
        )
        times["repaired"] = now()
        view = inventory(service)
        entry(view, "live")
        require(
            not view["unresolved"] and not view["approved"],
            "repair reused confirmation",
        )
    times["reviewed"] = now()
    approval = approve(service, view)
    evidence.write_json("approval.json", approval)
    times["approved"] = now()
    resume(service)
    times["resumed"] = now()
    require(
        original.alive() and not (evidence.directory / "2-binding-b.json").exists(),
        "premature second job",
    )
    original.finish("complete")
    times["original_exit"] = now()
    child(service, raw, "complete")
    times["original_ack"] = now()
    second, binding = job(service, B)
    times["authorized"] = json.loads(binding)["at"]["raw"]
    with second as successor:
        times["accepted"] = now()
        child(service, binding, "init", "--task-id", successor.job, path=B)
        successor.finish("complete")
        child(service, binding, "complete", path=B)
    final = snapshot(evidence, service, "drained")
    require(
        all(
            final[name]["summary"]["status"] == "complete" for name in (A, B, "/source")
        ),
        "unsettled work",
    )
    times["drained"] = now()


def run(evidence, service):
    records = dict(
        mode=service.period,
        run=evidence.directory.name,
        writes=[],
        points={},
        manual_wait_ns=0,
    )
    try:
        running, raw = capture(service, records)
        with running as original:
            cycles(service, records, original, raw)
            restart(service, records, original, raw)
        service.stop()
        records["points"]["cleanup"] = now()
        evidence.record_checks(
            mode=service.period,
            source="backup" if service.period == "fallback" else "primary",
            blocked=records.get("blocked"),
            periods=COUNTS[service.period],
        )
    finally:
        evidence.write_json("period.json", records)
