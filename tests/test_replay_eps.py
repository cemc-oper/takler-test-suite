import asyncio

from takler_test_suite.harness.catalog import load_catalog
from takler_test_suite.harness.runtime import Evidence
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
    assert result["force"] == dict(
        targets=3, states={"set": 3}, by_outcome={"ok": {"set": 3}}
    )


def test_force_timeout_is_neither_confirmation_nor_proof_of_no_effect():
    from takler_test_suite.replay.audit import force_effects
    from takler_test_suite.replay.driver import operations
    from takler_test_suite.replay.ledger import Ledger

    ledger = Ledger(operations(SMALL_EPS["smoke-force"]), 0)
    for row in ledger.rows.values():
        row["outcome"] = "timeout"
    ready = {"paths": ["/a", "/b", "/c", "/d"]}
    view = {
        "selected": {
            "/a": {"events": {"ready": True}},
            "/b": {"events": {"ready": False}},
        }
    }
    result = force_effects(ledger, ready, view)
    assert result["targets"] == 3
    assert result["by_outcome"] == {"timeout": {"set": 1, "clear": 1, "missing": 1}}


def test_meter_hot_path_and_public_end_values(tmp_path):
    from collections import Counter

    plan = load()[2]["eps-progress"]
    actors = Counter(a for _, a, k in plan["steps"] if k == "meter")
    assert (
        len(actors) == 30 and sum(actors.values()) == 315 and max(actors.values()) == 20
    )
    assert len(plan["steps"]) == 328
    result = smoke(tmp_path, "smoke-progress")
    assert result["matched"]["meter"] == 7
    assert result["balance"]["outgoing"] == 3


def test_point_queries_read_only_the_selected_meter(tmp_path):
    from collections import Counter

    plan = load()[2]["eps-reads"]
    assert len(plan["reads"]) == 2556 and len(plan["steps"]) == 287
    assert Counter(k for _, k in plan["reads"])["query"] == 2509
    result = smoke(tmp_path, "smoke-reads")
    assert result["reads"]["succeeded"] == 9
    assert result["reads"]["by_kind"]["query"] == 6
    reads = result["reads"]
    traffic = reads["traffic_by_kind"]
    assert traffic["query"]["succeeded"] == traffic["query"]["rpc_calls"] == 6
    assert traffic["query"]["reply_bytes"] > 0
    assert traffic["sync_full"]["rpc_calls"] > 1
    for field in ("succeeded", "rpc_calls", "reply_bytes", "resets"):
        assert reads[field] == sum(row[field] for row in traffic.values())
