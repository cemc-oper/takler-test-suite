from copy import deepcopy

import pytest

from takler_test_suite.harness.forecast import REQUIREMENTS, check_graph, check_outcome


def observed(scenario="success"):
    failed = scenario == "right_exit_7"
    return dict(
        scenario=scenario,
        first={"right_held": "timeout", "right_exit_7": "failed"}.get(
            scenario, "success"
        ),
        final="failed" if failed else "success",
        starts=[("prepare", 0), ("right", 2), ("left", 3)]
        + ([] if failed else [("merge", 6)]),
        finishes={
            "prepare": 1,
            "left": 4,
            "right": 5,
            **({} if failed else {"merge": 7}),
        },
        right_exit=7 if failed else 0,
        sums={"left": b"10\n", "right": b"31\n"},
        result=None if failed else b"left=10\nright=31\ntotal=41\n",
    )


@pytest.mark.parametrize("scenario", ["success", "right_exit_7", "right_held"])
def test_forecast(scenario):
    check_outcome(**observed(scenario))
    assert [sum(REQUIREMENTS[name]) for name in ("left", "right")] == [10, 31]


def test_graph_rejects_bad_dependencies_and_missing_steps():
    steps = deepcopy(REQUIREMENTS["steps"])
    check_graph(steps)
    with pytest.raises(ValueError):
        check_graph(steps[:2] + steps[3:])
    steps[3]["requires"] = ["left"]
    with pytest.raises(ValueError):
        check_graph(steps)


@pytest.mark.parametrize(
    "mutation",
    [
        {"result": b"left=10\nright=31\ntotal=41"},
        {"sums": {}},
        {"first": "timeout"},
        {"starts": [("prepare", 0), ("left", 2), ("merge", 6)]},
        {"starts": [("prepare", 0), ("left", 2), ("right", 3), ("merge", 4)]},
        {"starts": [("prepare", 0), ("left", 2), ("right", 4), ("merge", 6)]},
        {"starts": observed()["starts"] + [("merge", 6)]},
    ],
)
def test_invalid_run(mutation):
    with pytest.raises(ValueError):
        check_outcome(**(observed() | mutation))


def test_failed_branch_prohibits_output():
    with pytest.raises(ValueError):
        check_outcome(**(observed("right_exit_7") | {"result": b""}))
