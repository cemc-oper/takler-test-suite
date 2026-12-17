from collections import Counter

from takler_test_suite.schedule.plan import KINDS, fingerprint, graph, inputs


def test_chain_phase_counts_are_frozen():
    plan = inputs("chain")
    rows = plan["rows"]
    assert len(rows) == 480
    assert len({r[k] for r in rows for k in ("target", "source")}) == 960
    assert Counter(
        (r["offset_ns"] // 10**9, r["kind"], r["position"]) for r in rows
    ) == {
        (second, kind, side): 1
        for second in range(60)
        for kind in KINDS
        for side in ("front", "tail")
    }
    assert fingerprint(inputs("chain")) == fingerprint(plan)
    assert not inputs("idle")["rows"]


def test_smoke_uses_small_tree_and_distinct_targets():
    plan = inputs("smoke")
    bunch, sources, targets = graph(plan)
    assert len(bunch.flows) == 1 and plan["leaves"] == 12
    assert len(sources) == len(targets) == 4
    assert not any(task.try_no for task in sources + targets)
