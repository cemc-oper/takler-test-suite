import asyncio

from takler_test_suite.harness.runtime import Evidence
from takler_test_suite.harness.catalog import load_catalog
from takler_test_suite.paths import ROOT
from takler_test_suite.replay.eps import SMALL_EPS
from takler_test_suite.replay.samples import load
from takler_test_suite.replay.window import run_window


def smoke(tmp_path, name):
    evidence = Evidence(
        tmp_path, load_catalog(ROOT / "catalog.toml")["CAP-005"], "local"
    )
    result = asyncio.run(run_window(evidence, name, SMALL_EPS[name]))
    assert not result["differences"], result["differences"][:1]
    return result


def test_force_targets_are_distinct_and_do_not_use_child_event(tmp_path):
    plan = load()[2]["eps-force"]
    targets = [a for _, a, k in plan["steps"] if k == "force"]
    assert len(targets) == len(set(targets)) == 620
    result = smoke(tmp_path, "smoke-force")
    assert result["matched"] == {"force": 3, "alter_add_variable": 1}
    assert "child" not in result["summary"]["channels"]
