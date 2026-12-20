"""EXE-005 examines the same attempt on a real server and independent executor."""

import json
import select
import subprocess
from uuid import uuid4

from ..harness.runtime import require, wait_for
from ..recovery.inputs import A, OTHER
from ..recovery.receipts import publish
from .executor import supervised, descendant, exited, report
from .scenario import Case

GROUPS = {
    "C01": ["C01"],
    "C02": ["C02"],
    "C03": ["C03-before", "C03-after", "C03-failed"],
    "C04": ["C04"],
    "C05": ["C05"],
    "C06": ["C06"],
    "C07": ["C07"],
    "C08": ["C08-lost", "C08-timeout", "C08-unknown"],
    "C09": ["C09"],
    "C10": ["C10"],
    "C11": ["C11-complete", "C11-abort", "C11-conflict"],
    "C12": ["C12-stale", "C12-reused", "C12-wrapper"],
}


def no_call(case):
    require(
        not case.recorded("call") and not list(case.directory.glob("*.request")),
        "Unexpected external request",
    )


def exercise(case):
    case.start()
    case.begin()
    key = case.key
    if key == "C01":
        require(
            case.cancel(expected=14)["code"] == "target_changed",
            "Queued target was cancellable",
        )
        nodes = case.view("queued")
        require(
            nodes[A]["summary"]["status"] == "queued"
            and not nodes[A]["groups"]["runtime"]["attempt_id"],
            "Queue changed",
        )
        no_call(case)
        return "refused"
    if key == "C02":
        result = case.cancel()
        require(
            result["backend"] == "not_started" and not result["verified"],
            "Missing runner decision",
        )
        case.verdict("settled")
        (case.root / "release").touch()
        case.wait("drained")
        case.competitor("aborted")
        no_call(case)
        return "not_started"
    if key == "C03":
        require(
            case.cancel()["phase"] == "registered",
            "Creation was not treated as in flight",
        )
        case.held("creating", False)
        no_call(case)
        (case.root / "release").touch()
        if case.name == "C03-failed":
            case.wait("no_process")
            case.held("unconfirmed", False)
            case.journal.append(case.target, "intent", proof=case.target.ticket)
            case.journal.append(
                case.target, "not_started", proof=case.wait("no_process")
            )
            case.flush()
            case.verdict("settled")
            case.competitor("aborted")
            no_call(case)
            return "not_started"
        case.submitted()
    with supervised(case, case.target, controlled=case.name != "C12-wrapper") as (
        job,
        unit,
    ):
        return external(case, job, unit)


def timed_out(case):
    service = case.service
    args = [value for key, v in case.fields.items() for value in ("--" + key, v)]
    result = subprocess.run(
        [str(service.client_bin), "recovery", *service.address, "cancel", *args],
        cwd=case.root,
        env=service.env,
        text=True,
        capture_output=True,
        timeout=24,
    )
    case.mark("timeout", code=result.returncode, operation=case.operation)
    require(
        result.returncode == 4
        and case.operation in result.stderr
        and not result.stdout,
        "Lost response must retain the ID and report a transport failure",
    )
    require(
        case.wait("deferred")["operation"] == case.operation, "Wrong request deferred"
    )
    (case.root / "release").touch()


def finish(case, job, unit, action):
    event = exited(job, unit, action)
    case.mark("exit", unit=job.unit, terminal=event)
    case.flush()
    return event


def issue(case, job, unit):
    if case.name == "C08-timeout":
        timed_out(case)
    elif case.key not in ("C03", "C04"):
        result = case.cancel()
        require(
            result["phase"] == "registered" and not result["verified"],
            "Premature verification",
        )
    notice = wait_for("external notice", unit.request, timeout=10, interval=0.02)
    require(
        notice.operation == case.operation and job.alive(), "Wrong execution or request"
    )
    case.mark(
        "received", operation=notice.operation, binding=notice.binding, unit=job.unit
    )
    pending = case.lookup("unknown")
    require(
        pending["backend"] == "unknown" and not pending["verified"],
        "No evidence of possible delivery",
    )
    return notice


def acknowledge(case, job, unit, notice, verdict="accepted"):
    unit.reply(notice, verdict)
    case.mark("reply", verdict=verdict, operation=notice.operation)
    reply = case.verdict(verdict, 33 if verdict == "rejected" else 0)
    require(
        reply["backend"] == verdict and not reply["verified"] and job.alive(),
        "Backend acknowledgement was treated as job exit",
    )
    case.held("acknowledged", case.key not in ("C03", "C04", "C05"))
    return reply


def ordinary(case, job, unit):
    report(job, "complete")
    finish(case, job, unit, "complete")
    case.competitor("complete")


def refused(case, job, unit):
    if case.name == "C12-wrapper":
        require(
            case.cancel(expected=13)["code"] == "unsupported_backend",
            "Uncontrolled worker accepted",
        )
    elif case.name == "C12-reused":
        doc = json.loads((case.root / "visible").read_bytes())
        for row in doc["pages"][0]["rows"]:
            if row["job"]:
                row["unit"] = job.unit.rsplit(":", 1)[0] + ":1"
        from ..recovery.receipts import digest

        doc["revision"] = digest(
            {
                k: v
                for k, v in doc.items()
                if k not in {"utc_ns", "observed_ns", "revision"}
            }
        )
        body = json.dumps(doc).encode()
        publish(case.root / "reused", body)
        publish(case.root / "visible", body)
        require(
            case.cancel(expected=33)["code"] == "job_reused", "Stale identity matched"
        )
        case.flush()
    else:
        for field in ("attempt", "generation"):
            case.cancel(expected=32, **{field: str(uuid4())})
        case.cancel(expected=33, instance=str(uuid4()))
    no_call(case)
    case.held("refused", True)
    ordinary(case, job, unit)
    return "refused"


def natural(case, job, unit):
    name = case.name
    reporting = "complete" if name == "C11-complete" else "abort"
    report(job, reporting)
    case.held("reported", True)
    rows = case.recorded("persisted")
    require(
        rows[-1]["child"] == reporting and job.alive(),
        "Report was not durable before reply",
    )
    action = "complete" if name == "C11-conflict" else reporting
    finish(case, job, unit, action)
    if name == "C11-conflict":
        conflict = case.verdict("conflict", 33)
        require(
            not conflict["verified"] and conflict["code"] == "evidence_conflict",
            "Lost conflict",
        )
        case.held("conflict", True)
        return "conflict"
    result = case.verdict("settled")
    require(
        result["verified"] and result["backend"] == "exited", "Unconfirmed natural exit"
    )
    case.competitor("complete" if action == "complete" else "aborted")
    return action


def terminate(case, job, unit, notice):
    if case.key == "C06":
        from takler.server.recovery.storage import EvidenceError

        with descendant(job) as (fd, release):
            unit.terminate(notice)
            job.process.wait(timeout=4)
            require(not select.select([fd], [], [], 0)[0], "Descendant already gone")
            try:
                unit.exited()
            except EvidenceError as error:
                require(error.code == "still_running", "Unexpected unit denial")
            else:
                require(False, "A live descendant was treated as terminated")
            case.held("descendant", True)
            require(
                not case.lookup("accepted")["verified"], "Released with child alive"
            )
            release()
    else:
        unit.terminate(notice, reply_lost=case.name == "C08-lost")
    finish(case, job, unit, "terminate")
    result = case.verdict("settled")
    require(
        result["verified"]
        and result["state"] == "aborted"
        and result["backend"] == "terminated",
        "Missing confirmed termination",
    )
    nodes = case.competitor("aborted")
    if case.key == "C05":
        require(not nodes[A]["groups"]["runtime"]["task_id"], "Invented Init")
    require(case.lookup("settled") == result, "Unstable terminal query")
    return "terminate"


def external(case, job, unit):
    key = case.key
    if key == "C04":
        (case.root / "lost").touch()
        require(case.wait("marked")["unknown"], "Reply loss not recorded")
        case.cancel()
        require(case.lookup("registered")["backend"] == "not_sent", "Unbound dispatch")
        case.held("unbound", False)
        no_call(case)
    case.flush()
    if key not in ("C03", "C04", "C05"):
        report(job, "init")
        case.held("initialized", True)
    if key == "C09":
        from .observation import read_only

        read_only(case, job, unit)
    if key == "C10":
        ordinary(case, job, unit)
        require(
            case.cancel(expected=14)["code"] == "target_changed",
            "Late cancellation overrode success",
        )
        no_call(case)
        return "complete"
    if key == "C12":
        return refused(case, job, unit)
    notice = issue(case, job, unit)
    if key == "C07":
        acknowledge(case, job, unit, notice, "rejected")
        ordinary(case, job, unit)
        return "rejected"
    if case.name in ("C08-lost", "C08-unknown"):
        case.held("unanswered", True)
        require(
            not case.lookup("unknown")["verified"], "Unconfirmed reply treated as exit"
        )
        if case.name == "C08-unknown":
            require(job.alive(), "Lost original job")
            return "unknown"
    else:
        reply = acknowledge(case, job, unit, notice)
        if key == "C09":
            require(case.cancel() == reply, "Reissued a duplicate")
            require(
                case.cancel(expected=14, path=OTHER)["code"] == "operation_conflict",
                "Changed target",
            )
            require(
                case.cancel(expected=14, operation=str(uuid4()))["code"]
                == "already_pending",
                "Duplicate intent",
            )
            case.held("duplicate", True)
        elif key == "C11":
            return natural(case, job, unit)
    return terminate(case, job, unit, notice)


def run_matrix(evidence, service):
    run_branches(evidence, service, exercise)


def run_branches(evidence, service, run):
    service.stop()
    results = {}
    for name in service.variants:
        case = Case(evidence, service, name)
        evidence.record("branch_started", branch=name)
        try:
            outcome = run(case)
        finally:
            (case.root / "release").touch()
            service.stop()
        result = dict(
            id=case.run_id,
            outcome=outcome,
            generations=list(range(case.before + 1, service.generation + 1)),
        )
        results[name] = result
        evidence.record("branch_passed", branch=name, **result)
        evidence.write_json("matrix.json", results)
    require(
        all(row["cleanup_verified"] for row in evidence.report["cleanup_history"]),
        "Unverified service cleanup",
    )
    evidence.record_checks(branches=results)
