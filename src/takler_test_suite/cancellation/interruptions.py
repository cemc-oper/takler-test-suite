"""RCV-006 cuts the real service while the local executor stays independent."""

from contextlib import contextmanager
from hashlib import sha256
import json
import subprocess

from ..harness.control import batch
from ..harness.jobs import Jobs
from ..harness.runtime import require, wait_for
from ..recovery.boundaries import crash
from ..recovery.inputs import A, OTHER
from ..recovery.matrix import child, entry, old_resume
from ..recovery.operator import approve, inventory, resolve, resume
from ..recovery.receipts import publish
from .executor import exited, report, supervised
from .matrix import run_branches
from .scenario import read


NEGATIVE = {
    "missing": "record_incomplete",
    "erased": "cancel_record_mismatch",
    "corrupt": "cancel_record_mismatch",
    "rollback": "history_rollback",
}
PHASES = {
    "C13": ["registered", "unknown", "sent"],
    "C14": ["accepted", *NEGATIVE],
    "C15": ["pending", "published", "settled"],
    "C16": ["retry"],
}
GROUPS = {
    key: [f"{key}-{phase}-{src}" for phase in variants for src in ("primary", "backup")]
    for key, variants in PHASES.items()
}
BEFORE_SEND = {"registered", "unknown"}
LIVE = BEFORE_SEND | {"sent", "accepted"}
AFTER_EXIT = {"pending", "published", "settled"}


def save(case, stage):
    (case.root / ("save_" + stage)).touch()
    state = case.wait("saved_" + stage)
    raw = case.service.checkpoint.read_bytes()
    data = json.loads(raw)
    nodes = data["runtime"]["nodes"]
    task = nodes[A]
    queued = stage == "queued"
    require(
        state["success"]
        and state["status"] == ("queued" if queued else "active")
        and task["state"]["status"] == (3 if queued else 5)
        and task["attempt_id"]
        == state["attempt"]
        == (None if queued else case.target.attempt)
        and task["task_id"] == state["job"]
        and nodes[OTHER]["attempt_id"] is None
        and nodes["/source"]["limit_usage"]["work"]
        == dict(value=int(not queued), node_paths=[] if queued else [A])
        and (A in data["secrets"]["job_passwords"]) == (not queued),
        "Wrong checkpoint at " + stage,
    )
    publish(case.root / (stage + ".check"), raw)
    case.mark("saved", stage=stage, sha256=sha256(raw).hexdigest())
    return raw


def submitted(case, label):
    def ready():
        node = case.view(label)[A]
        return node if node["summary"]["status"] == "submitted" else None

    case.bind(wait_for("submission", ready, timeout=10, interval=0.12))
    case.submitted()
    case.held(label + "-held", False)


@contextmanager
def requesting(case):
    service = case.service
    args = [x for k, v in case.fields.items() for x in ("--" + k, v)]
    client = subprocess.Popen(
        [service.client_bin, "recovery", *service.address, "cancel", *args],
        cwd=case.root,
        env=service.env,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        start_new_session=True,
    )
    try:
        yield client
        out, err = client.communicate(timeout=14)
        require(
            not out and client.returncode == 4 and case.operation in err,
            "Interrupted request did not retain the ID or reported success",
        )
        case.mark("reply_lost", code=client.returncode, operation=case.operation)
    finally:
        if client.poll() is None:
            client.kill()
            client.wait(timeout=4)
        client.stdout.close()
        client.stderr.close()


def cut(case, job, unit, boundary, late):
    notice = None
    with requesting(case) as client:
        if boundary not in BEFORE_SEND:
            notice = wait_for("request", unit.request, timeout=6, interval=0.015)
            # A visible rename can precede the sender's directory fsync.
            # Cut only after the full send, including lock release.
            wait_for(
                "durable delivery",
                lambda: case.recorded("sent"),
                timeout=5,
                interval=0.01,
            )
            require(
                notice.operation == case.operation and job.alive(), "Wrong delivery"
            )
            case.mark(
                "received",
                operation=case.operation,
                binding=notice.binding,
                unit=job.unit,
            )
            if not late and boundary != "sent":
                unit.reply(notice, "accepted")
                case.mark("reply", operation=case.operation)
            if boundary in AFTER_EXIT:
                if not late:
                    wait_for(
                        "durable acceptance",
                        lambda: any(
                            r["phase"] == "accepted" for r in case.recorded("persisted")
                        ),
                        timeout=5,
                        interval=0.015,
                    )
                unit.terminate(notice, reply_lost=late)
                exited(job, unit, "terminate")
                case.flush(fenced=True)
        point = case.wait("interrupted")
        require(
            point["phase"] == boundary
            and point["operation"] == case.operation
            and point["pid"] == case.service.process.pid
            and client.poll() is None
            and job.alive() == (boundary in LIVE),
            "Missed interruption",
        )
        crash(case.service)
        case.mark("killed", boundary=boundary, pid=point["pid"], alive=job.alive())
    return notice


def install(case, source, variant):
    path = case.service.checkpoint
    current = path.read_bytes()
    publish(case.root / "interrupted.check", current)
    file = case.root / "state.check.ops"
    publish(case.root / "interrupted.ops", file.read_bytes())
    if source == "backup":
        publish(case.root / "state.check.b", (case.root / "queued.check").read_bytes())
        publish(path, b"{invalid")
    selected = (
        current if source == "primary" else (case.root / "queued.check").read_bytes()
    )
    case.mark("install", source=source, sha256=sha256(selected).hexdigest())
    if variant in ("missing", "erased"):
        file.unlink()
        if variant == "erased":
            (case.root / "state.check.ops.pending").unlink()
    elif variant == "corrupt":
        (anchor,) = case.directory.glob("*.cancellations")
        publish(anchor, b"0" * 64)
    elif variant == "rollback":
        publish(case.root / "visible", (case.root / "empty.json").read_bytes())
    return sha256(selected).hexdigest()


def guarded(case, source, selected):
    service = case.service
    service.expect_recovery = True
    service.start()
    old_resume(service)
    resume(service, held=True)
    view = inventory(service)
    require(
        view["session"] != case.instance
        and view["selected"]["source"] == source
        and view["selected"]["sha256"] == selected
        and not view["approved"],
        "Did not restore selected version under a new hold",
    )
    case.mark(
        "restarted",
        session=view["session"],
        selected=view["selected"],
        issues=view["issues"],
        unresolved=view["unresolved"],
    )
    batch(
        case.evidence,
        service,
        case.name + "-early",
        "run",
        "--force",
        A,
        OTHER,
        expected=[(p, "flow_state", "none") for p in (A, OTHER)],
    )
    return view


def still_live(case, source, view, job, variant, boundary):
    issue = NEGATIVE.get(variant, "cancel_pending")
    require(
        view["unresolved"] and issue in view["issues"] and job.alive(),
        "Lost unresolved cancellation or original job",
    )
    nodes = case.view("awaiting-proof")
    Jobs.usage(nodes, "/source", [A] if source == "primary" else [])
    require(
        not nodes[OTHER]["groups"]["runtime"]["attempt_id"]
        and nodes[A]["groups"]["runtime"]["attempt_id"]
        == (case.target.attempt if source == "primary" else None)
        and nodes[A]["summary"]["status"]
        == ("active" if source == "primary" else "queued"),
        "Invented or discarded an attempt",
    )
    if variant in NEGATIVE:
        resume(case.service, held=True)
        return
    phase = "unknown" if boundary == "sent" else boundary
    reply = case.lookup(phase)
    require(
        not reply["verified"]
        and case.cancel(expected=33)["code"] == "stale_session"
        and reply == case.lookup(phase),
        "Duplicate changed intent",
    )
    require(job.alive(), "Job gone before executor decision")


def reconcile(case, job, unit, boundary, notice):
    if boundary in BEFORE_SEND:
        require(unit.request() is None, "Restart sent an old request")
        exited(job, unit, "complete")
    else:
        if boundary == "sent":
            unit.reply(notice, "accepted")
            case.mark("reply", operation=case.operation)
            case.verdict("accepted")
        unit.terminate(notice)
        exited(job, unit, "terminate")
    case.flush(fenced=True)


def settle(case, boundary, source):
    service = case.service
    outcome = "complete" if boundary in BEFORE_SEND else "aborted"
    result = case.verdict("settled")
    require(
        result["verified"]
        and result["state"] == outcome
        and case.cancel(expected=33)["code"] == "stale_session"
        and case.lookup("settled") == result,
        "Wrong or unstable final decision",
    )
    current = inventory(service)
    if boundary == "settled" and source == "backup":
        require(current["unresolved"] == 1, "Applied later decision to earlier backup")
        resolve(service, current, entry(current, "missing_terminal"))
        current = inventory(service)
    require(
        not current["unresolved"] and not current["approved"], "Incomplete settlement"
    )
    nodes = case.view("resolved")
    Jobs.usage(nodes, "/source", [])
    state = nodes[A]["groups"]["runtime"]
    require(
        nodes[A]["summary"]["status"] == outcome
        and state["attempt_id"]
        == (case.target.attempt if source == "primary" else None)
        and state["try_no"] == int(source == "primary")
        and not nodes[OTHER]["groups"]["runtime"]["attempt_id"],
        "Wrong state or new credential after verification",
    )
    resume(service, held=True)
    if case.key == "C16" and source == "backup":
        service.client("suspend", OTHER)
        current = inventory(service)
    decision = approve(service, current)
    case.mark("approved", snapshot=decision["snapshot"])
    resume(service)
    case.mark("resumed", outcome=outcome)
    return outcome, result


def stale_child(case, active):
    service = case.service
    current = service.client_bin
    try:
        service.client_bin = service.previous
        for name in ("complete", "abort"):
            args = ("--reason", "delayed") if name == "abort" else ()
            child(service, active, name, *args, success=False)
            case.mark("stale", command=name, generation=service.generation)
    finally:
        service.client_bin = current


def retry(case, active, unit, notice, original):
    service = case.service
    previous = case.target
    service.client("requeue", A)
    submitted(case, "retry")
    service.client("resume", OTHER)
    require(
        previous.generation == case.target.generation
        and previous.attempt != case.target.attempt
        and read(case.root / previous.attempt / "binding")["password"]
        != read(case.root / case.target.attempt / "binding")["password"],
        "Retry reused previous incarnation",
    )
    with supervised(case, case.target) as (job, new_unit):
        case.flush(fenced=True)
        report(job, "init")
        before = case.held("retry-active", True)[A]["groups"]["runtime"]
        stale_child(case, active)
        unit.reply(notice, "accepted")
        case.mark("late", operation=notice.operation, attempt=previous.attempt)
        require(
            original == case.lookup("settled")
            and new_unit.request() is None
            and job.alive()
            and case.held("after-late", True)[A]["groups"]["runtime"] == before,
            "Original callbacks contaminated retry",
        )
        raw = save(case, "retry")
        pid = service.process.pid
        crash(service)
        case.mark("killed", boundary="retry", pid=pid, alive=job.alive())
        view = guarded(case, "primary", sha256(raw).hexdigest())
        require(
            not view["unresolved"]
            and view["through"] == 7
            and [item["attempt"] for item in view["entries"]] == [case.target.attempt],
            "Lost history or retry on next restart",
        )
        stale_child(case, active)
        case.held("retry-restarted", True)
        require(
            original == case.lookup("settled")
            and new_unit.request() is None
            and job.alive(),
            "Old decision affected new attempt",
        )
        report(job, "complete")
        exited(job, new_unit, "complete")
        case.flush(fenced=True)
        case.mark("retry-finished", attempt=case.target.attempt)
        approve(service)
        resume(service)
        require(original == case.lookup("settled"), "Terminal result changed")


def exercise(case):
    service = case.service
    _, variant, source = case.name.split("-")
    boundary = (
        "settled"
        if variant == "retry"
        else "accepted"
        if variant in NEGATIVE
        else variant
    )
    service.env["SCENARIO_CANCEL_BOUNDARY"] = boundary
    case.start()
    case.flush(fenced=True)
    publish(case.root / "empty.json", (case.root / "visible").read_bytes())
    # Freeze two eligible queued tasks, without persisting a node suspension
    # in the older file. The global recovery hold must protect even a free slot.
    service.client("server-halt")
    service.client("begin", "source")
    service.client("begin", "other")
    save(case, "queued")
    service.client("suspend", OTHER)
    resume(service)
    submitted(case, "original")
    if boundary in LIVE:
        service.client("resume", OTHER)
    with supervised(case, case.target) as (job, unit):
        case.flush(fenced=True)
        report(job, "init")
        case.held("initialized", True)
        active = save(case, "active")
        notice = cut(case, job, unit, boundary, variant == "retry")
        selected = install(case, source, variant)
        view = guarded(case, source, selected)
        if boundary in LIVE:
            still_live(case, source, view, job, variant, boundary)
            if variant in NEGATIVE:
                require(
                    len(case.recorded("call")) == 1 and job.alive(),
                    "Replayed missing intent",
                )
                return "held"
            reconcile(case, job, unit, boundary, notice)
        outcome, result = settle(case, boundary, source)
        if variant == "retry":
            retry(case, active, unit, notice, result)
            outcome = "complete"
        require(
            len(case.recorded("call")) == int(boundary not in BEFORE_SEND),
            "Request count changed",
        )
        if source == "primary" and boundary in AFTER_EXIT and variant != "retry":
            service.client("resume", OTHER)
        case.competitor(outcome)
        return outcome


def run_matrix(evidence, service):
    run_branches(evidence, service, exercise)
