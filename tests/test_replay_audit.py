from collections import Counter

from takler_test_suite.replay.driver import operations
from takler_test_suite.replay.samples import load


def test_busy_plan_routes_every_operation_without_building_a_tree():
    plan = load()[2]["post-busy"]
    steps = operations(plan)
    assert Counter(o.kind for o in steps) == {
        "submit": 615,
        "init": 693,
        "done": 676,
        "event": 25,
        "alter_add_variable": 615,
    }
    assert len({o.id for o in steps}) == len(steps)
    assert [(o.offset, o.actor, o.kind) for o in steps] == [
        tuple(s) for s in plan["steps"]
    ]


def test_flash_peak_includes_all_201_due_children_even_when_unsent():
    from takler_test_suite.replay.audit import flash_peak
    from takler_test_suite.replay.ledger import Ledger

    steps = operations(load()[2]["post-flash"])
    assert Counter(o.kind for o in steps) == {
        "submit": 231,
        "init": 304,
        "done": 266,
        "event": 5,
        "alter_add_variable": 231,
    }
    peak = flash_peak(Ledger(steps, 100))
    assert peak["planned"] == 201 and peak["sent"] == 0
    assert peak["outcomes"] == {"unsent": 201}
