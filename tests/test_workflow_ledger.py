"""Negative controls for the EXE-004 verifier. No synthetic run is published."""

from copy import deepcopy
import os
from types import SimpleNamespace

import pytest

from takler_test_suite.harness.runtime import RunError
from takler_test_suite.workflow.audit import PATH, _wait
from takler_test_suite.workflow.ledger import check_cleanup, check_schedule, tag
from takler_test_suite.workflow import processes


def schedule():
    rows = {}
    samples = []
    commands = []

    def call(command, **kwargs):
        commands.append(dict(command=command, transport="grpc", flag=0, **kwargs))

    call("load")
    call("begin")
    for name, start, end in (
        ("prepare", 1, 15),
        ("left", 20, 50),
        ("right", 30, 60),
        ("merge", 70, 90),
    ):
        rows[name] = dict(attempt=name, generation="flow")
        identity = dict(node=tag(PATH[name]), attempt=tag(name))
        steps = ("authorized", "enqueued", "submitted", "spawned", "exited", "init")
        for offset, kind in enumerate(steps + ("complete",)):
            ns = start + offset if kind != "complete" else end
            samples.append(
                dict(kind=kind, ns=ns, generation=tag("flow"), value=1, **identity)
            )
            if kind in ("init", "complete"):
                call(kind, arrived_ns=ns - 1, returned_ns=ns + 1, **identity)
            if kind == "init" and name == "prepare":
                for action in ("event", "meter", "meter"):
                    call(action, **identity)
        samples.append(
            dict(kind="slot_free", node=identity["node"], value=0, ns=start + 5)
        )
        if name in ("left", "right"):
            samples.append(dict(kind="limit_free", node=tag("/"), ns=end))
    commands.append(dict(command="ping", flag=None, transport="grpc", readers=0))
    trace = dict(
        commands=commands,
        samples=sorted(samples, key=lambda row: row["ns"]),
        clock="CLOCK_BOOTTIME",
        checkpoint=True,
        dropped=0,
    )
    return trace, rows, dict(child_transport="grpc", scenario="success")


@pytest.mark.parametrize(
    "change",
    [
        "duplicate",
        "early",
        "missing",
        "generation",
        "attempt",
        "dropped",
        "repeat_report",
        "late_report",
        "unreleased",
        "transport",
        "force",
        "reader",
    ],
)
def test_timing_and_child_must_agree(change):
    trace, receipts, row = schedule()
    assert check_schedule(trace, receipts, row)[2] == 11
    samples = trace["samples"]
    commands = trace["commands"]
    if change == "duplicate":
        samples.append(samples[0])
    elif change == "early":
        [entry] = [
            s
            for s in samples
            if s["kind"] == "authorized" and s["node"] == tag(PATH["merge"])
        ]
        entry["ns"] = 60
    elif change == "missing":
        samples.pop(1)
    elif change in ("generation", "attempt"):
        samples[0][change] = tag("old")
    elif change == "dropped":
        trace["dropped"] = 1
    elif change == "repeat_report":
        commands.insert(2, commands[2])
    elif change == "late_report":
        commands[-2]["arrived_ns"] = 100
    elif change == "unreleased":
        samples.remove(next(s for s in samples if s["kind"] == "slot_free"))
    elif change == "transport":
        commands[2]["transport"] = "http"
    elif change == "force":
        commands[-2]["command"] = "force"
    else:
        commands[-1]["readers"] = 1
    with pytest.raises(RunError):
        check_schedule(trace, receipts, row)


@pytest.mark.parametrize(
    "change", ["port", "forced", "identity", "exit", "child", "tick", "empty"]
)
def test_cleanup_is_a_gate(change):
    cleanup = dict(
        pid=1,
        returncode=0,
        forced=False,
        exit_expected=True,
        port_free=True,
        owned_listener_closed=True,
    )
    report = dict(cleanup=cleanup, server=dict(pid=1), descendants_collected=True)
    trace = dict(pid=1)
    jobs = dict(
        a=dict(
            pid=2,
            start_ticks=1,
            start_floor_ns=1,
            first_seen_ns=3,
            last_alive_ns=5,
            exit_upper_ns=8,
        )
    )
    exits = dict(a=dict(pid=2, start_ticks=1, reaped_ns=9))
    check_cleanup(report, trace, jobs, exits)
    if change == "port":
        cleanup["port_free"] = False
    elif change == "forced":
        cleanup["forced"] = True
    elif change == "identity":
        trace["pid"] = 7
    elif change == "exit":
        exits.clear()
    elif change == "child":
        report["descendants_collected"] = False
    elif change == "tick":
        exits["a"]["start_ticks"] = 2
    else:
        jobs["a"]["last_alive_ns"] = 3
    with pytest.raises(RunError):
        check_cleanup(report, trace, jobs, exits)


def test_failed_init_before_pid_file_drains_only_owned_child(tmp_path, monkeypatch):
    evidence = SimpleNamespace(
        directory=tmp_path, report={}, record=lambda *a, **k: None
    )
    service = SimpleNamespace(previous_children={41}, control_timeouts={"job": 1})
    jobs = tmp_path / "jobs"
    jobs.mkdir()
    for number in (41, 42, 43):
        (jobs / f"{number}.info.yaml").write_text(
            f"scheduler: local\njob_id: {number}\n"
        )
    pending = {41, 42}
    monkeypatch.setattr(processes, "_children", lambda: pending)

    def collect(pid, flags):
        assert pid == 42 and flags == os.WNOHANG
        pending.remove(pid)
        return pid, 1

    monkeypatch.setattr(processes.os, "waitpid", collect)
    processes._drain(evidence, service)
    assert pending == {41} and evidence.report["descendants_collected"]


@pytest.mark.parametrize(
    "reason",
    ["retry_observed", "unverified_completion", "submission_unknown", "reported_abort"],
)
def test_complete_label_is_insufficient(reason):
    tasks = [
        dict(
            path=path,
            status="complete",
            reason="reported_complete",
            attempt_id=key,
            try_no=1,
            started_at="start",
            ended_at="end",
        )
        for key, path in PATH.items()
    ]
    receipts = {k: dict(attempt=k, generation="g") for k in PATH}
    sample = dict(
        tasks=tasks, session_id="s", sampled_at=5, as_of="sample", status="success"
    )
    target = dict(
        scope_path="/forecast",
        definition_generation="g",
        session_id="s",
        required=list(PATH.values())[:3],
        exits=[PATH["merge"]],
        attempts={PATH[k]: k for k in ("prepare", "left", "right")},
    )
    result = dict(
        target=target,
        status="success",
        last=sample,
        started_at=1,
        finished_at=6,
        deadline=7,
        reason="required_complete",
    )
    _wait(result, receipts, "success")
    tampered = deepcopy(result)
    tampered["last"]["tasks"][2]["reason"] = reason
    with pytest.raises(RunError):
        _wait(tampered, receipts, "success")
    result["last"]["tasks"][2]["attempt_id"] = "old"
    with pytest.raises(RunError):
        _wait(result, receipts, "success")
