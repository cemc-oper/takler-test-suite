import pytest

from takler_test_suite.cancellation.interruptions import GROUPS
from takler_test_suite.cancellation.verify_interruptions import EXPECTED, sequence
from takler_test_suite.harness.runtime import RunError
from takler_test_suite.recovery.inputs import A, OTHER


def test_every_interruption_has_both_restore_sources():
    assert [branch for names in GROUPS.values() for branch in names] == EXPECTED
    assert len(set(EXPECTED)) == 24
    assert {name.removesuffix("-primary") for name in EXPECTED[::2]} == {
        name.removesuffix("-backup") for name in EXPECTED[1::2]
    }


def history():
    for tick, (pid, state, attempt, holders, competitor) in enumerate(
        [
            (1, "queued", None, [], None),
            (1, "active", "a", [A], None),
            (2, "queued", None, [], None),
            (2, "aborted", None, [], None),
            (2, "aborted", None, [OTHER], "b"),
            (2, "aborted", None, [], "b"),
        ],
        start=1,
    ):
        yield dict(
            pid=pid,
            boot_ns=tick,
            status=state,
            attempt=attempt,
            value=len(holders),
            holders=holders,
            competitor=competitor,
            rival="active" if holders else "complete",
        )


def test_only_an_older_restore_can_drop_a_live_token_without_terminal():
    rows = list(history())[:3]

    def verify(backup):
        return sequence(rows, "a", None, None, None, None, backup=backup, blocked=True)

    assert verify(True) == (None, [[], [A], []])
    with pytest.raises(RunError, match="rollback"):
        verify(False)
    rows[-1]["pid"] = 1
    with pytest.raises(RunError, match="rollback"):
        verify(True)


@pytest.mark.parametrize(
    ("index", "change"),
    [
        (1, {"attempt": "other"}),
        (1, {"holders": [], "value": 0}),
        (2, {"competitor": "b"}),
        (3, {"boot_ns": 3}),
        (4, {"boot_ns": 4}),
        (4, {"competitor": "different"}),
        (5, {"holders": [OTHER], "value": 1}),
    ],
)
def test_verify_pending_attempt_and_rival_activation(index, change):
    rows = list(history())

    def verify():
        return sequence(rows, "a", None, "b", 4, 5, backup=True, blocked=False)

    assert verify()[0] == 4
    rows[index].update(change)
    with pytest.raises(RunError):
        verify()
