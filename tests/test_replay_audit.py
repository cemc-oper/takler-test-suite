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
