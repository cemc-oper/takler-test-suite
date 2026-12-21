import pytest

from takler_test_suite.harness.runtime import RunError
from takler_test_suite.recovery.control_window import at_stage, verify


def operation(command):
    queued = command == "requeue"

    def node(name, status, attempt, generation, when):
        return dict(
            path=name,
            status=status,
            attempt=attempt,
            generation=generation,
            sent=when,
            ack=when + 10,
        )

    old = node("/a", "submitted" if queued else "complete", "a1", "g", 10)
    new = node(
        "/a",
        "submitted" if queued else "queued",
        "a2" if queued else None,
        "g" if queued else "g2",
        270,
    )
    return dict(
        command=command,
        before=dict(
            target=old,
            holder=node("/b", "submitted" if queued else "active", "b1", "h", 30),
        ),
        after=dict(
            target=new,
            holder=node("/b", "active" if queued else "complete", "b1", "h", 290),
        ),
        read=dict(new, sent=120, ack=230),
        control=dict(flag=0, sent=80, ack=200, path="/a"),
        child=dict(
            kind="init" if queued else "done",
            flag=0,
            path="/b",
            sent=125,
            ack=220,
            attempt="b1",
        ),
    )


@pytest.mark.parametrize("command", ["requeue", "replace"])
@pytest.mark.parametrize("side", ["before", "after"])
def test_public_read_can_be_serialized_on_either_side(command, side):
    item = operation(command)
    item["read"].update(item[side]["target"], sent=112, ack=170)
    result = verify(item)
    assert result["read_phase"] == side


def test_requeue_can_publish_a_queued_task_between_attempts():
    item = operation("requeue")
    item["read"].update(status="queued", attempt=None)
    assert verify(item)["read_phase"] == "queued"
    for attempt in ("a1", "a2"):
        item["read"]["attempt"] = attempt
        with pytest.raises(RunError, match="mixed"):
            verify(item)


@pytest.mark.parametrize("command", ["requeue", "replace"])
@pytest.mark.parametrize(
    "path,value",
    [
        ("control.flag", 32),
        ("child.sent", 222),
        ("child.attempt", "wrong"),
        ("read.generation", "mixed"),
        ("read.sent", 79),
        ("read.path", "/b"),
        ("after.holder.status", "queued"),
        ("after.target.attempt", "a1"),
        ("before.target.ack", 120),
        ("after.holder.sent", 194),
    ],
)
def test_overlapping_control_requires_response_and_public_state(command, path, value):
    trial = operation(command)
    *parts, key = path.split(".")
    point = trial
    for part in parts:
        point = point[part]
    point[key] = value
    with pytest.raises(RunError):
        verify(trial)


def test_submission_receipts_do_not_prove_the_queued_jobs_are_ready():
    state = dict(pending=16, running=16, open_commands=16, queued=2, permits=0)
    assert not at_stage(state, "waiting")
    assert not at_stage(dict(state, pending=18, open_commands=15), "waiting")
    assert at_stage(dict(state, pending=18), "waiting")
    assert not at_stage(dict(state, pending=18), "requeued")
    assert at_stage(dict(state, pending=19, queued=3), "requeued")
