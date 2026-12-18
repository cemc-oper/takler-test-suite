"""Independent, read-only checks for the local forecast workflow."""

import tomllib

from ..paths import ASSETS

REQUIREMENTS = tomllib.loads((ASSETS / "forecast/requirements.toml").read_text())
STEPS = {step["path"].split("/")[-1]: step for step in REQUIREMENTS["steps"]}


def check_graph(steps):
    """Compare paths, predecessor order and token counts before starting jobs."""
    if list(steps) != REQUIREMENTS["steps"]:
        raise ValueError("Missing or unexpected step, dependency, order or token count")


def check_outcome(
    scenario, *, first, final, starts, finishes, right_exit, sums, result
):
    """Verify one start per required job, temporal order and exact artifacts.

    starts is a sequence of (step, start time) from the process journal.
    finishes contains the corresponding observed completion or failure times.
    """
    expected = REQUIREMENTS["scenarios"][scenario]
    if (first, final, right_exit) != (
        expected["first"],
        expected["final"],
        expected["right_exit"],
    ):
        raise ValueError("Observation or right exit differs")
    required = set(STEPS)
    if not expected["merge_runs"]:
        required.remove("merge")
    start = dict(starts)
    if len(start) != len(starts) or set(start) != required or set(finishes) != required:
        raise ValueError("Unexpected, missing or repeated job")
    for name in required:
        if start[name] >= finishes[name] or any(
            finishes[dep] > start[name] for dep in STEPS[name]["requires"]
        ):
            raise ValueError("Invalid interval or premature start")
    if max(start["left"], start["right"]) >= min(finishes["left"], finishes["right"]):
        raise ValueError("Branches did not overlap")
    if sums != {"left": b"10\n", "right": b"31\n"}:
        raise ValueError("Incorrect partial product")
    if result != (REQUIREMENTS["result"].encode() if "merge" in required else None):
        raise ValueError("Incorrect or unexpected merge product")
