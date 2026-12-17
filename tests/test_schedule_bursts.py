"""Small, independent checks for the optional Shell windows."""

import pytest
from takler.server.scheduler import Scheduler
from takler.tasks.shell import ShellScriptTask

from takler_test_suite.replay.samples import load
from takler_test_suite.schedule.audit import Difference, ranks
from takler_test_suite.schedule.burst_audit import capacity, check_barriers
from takler_test_suite.schedule.plan import BURSTS, graph, inputs


def test_bursts_have_two_gates_and_distinct_control_flows():
    paths = ranks(load()[1])
    assert len(BURSTS) == 10
    for window in (*BURSTS, "burst-14040-slow", "burst-16-overflow"):
        plan = inputs(window)
        rows = plan["rows"]
        size = int(window.split("-")[1])
        assert len(rows) == size + 4
        assert len({r["target"] for r in rows} | set(plan["gates"])) == size + 6
        assert [paths[r["target"]].split("/")[1] for r in rows] == (
            ["f001"] * size + ["f002"] * 3 + ["f003"]
        )
        assert [r["source"] for r in rows] == [50000] * size + [50001] * 3 + [50000]
        assert not rows[-1]["shell"] and all(r["shell"] for r in rows[:-1])
        spec = plan["burst"]
        if window in BURSTS:
            assert (spec["pending"], spec["running"], spec["cache"]) == (128, 16, 256)


def test_shell_keeps_the_original_rank_and_a_publishable_generation(
    tmp_path, monkeypatch
):
    monkeypatch.chdir(tmp_path)
    plan = inputs("smoke")
    plan.update(
        gates=[3, 4], rows=[dict(id=0, source=3, target=0, kind="event", shell=True)]
    )
    bunch, _, (target,) = graph(plan)
    scheduler = Scheduler(bunch)
    try:
        version = scheduler.version_store.pin()
        assert type(target) is ShellScriptTask
        assert target.definition_generation == target.get_flow().definition_generation
        assert version.public_node(target.node_path)["try_no"] == 0
        assert not target.job_path
    finally:
        scheduler.query_service.close()


def test_wait_is_only_the_intersection_with_saturation():
    trace = [
        (1, "reserved", 1),
        (2, "spawned", 1),
        (3, "reserved", 2),
        (6, "exited", 0),
        (7, "slot_free", 1),
        (8, "reserved", 2),
        (9, "slot_free", 1),
        (10, "slot_free", 0),
    ]
    trace = [(ns, kind, "", "", "", value) for ns, kind, value in trace]
    duration = capacity(trace, dict(pending=2, running=1))
    assert duration(10) - duration(1) == 5
    assert duration(9) - duration(5) == 3
    assert duration(8) - duration(7) == 0
    with pytest.raises(Difference, match="unreturned"):
        capacity(trace[:-1], dict(pending=2, running=1))
    with pytest.raises(Difference, match="capacity"):
        capacity(trace, dict(pending=1, running=1))


@pytest.mark.parametrize("change", ["listeners", "permits", "open_commands", "cached"])
def test_drained_requires_closed_commands_and_unsubscribed_queue(change):
    end = dict(
        pending=0,
        running=0,
        open_commands=0,
        queued=0,
        listeners=0,
        cached=0,
        flows=[],
        overflow=False,
        permits=16,
        ns=10,
        pending_limit=128,
        running_limit=16,
        cache_limit=256,
    )
    spec = inputs("burst-16-fast")["burst"]
    data = dict(barriers=dict(drained=end, open=3), service=dict(end=dict(ns=12)))
    check_barriers(data, spec)
    end[change] += 1
    with pytest.raises(Difference, match="leak"):
        check_barriers(data, spec)


def test_delay_requires_the_full_large_plateau_before_injecting_the_small_flow():
    spec = inputs("burst-129-slow")["burst"]
    end = dict(
        pending=0,
        running=0,
        open_commands=0,
        queued=0,
        listeners=0,
        cached=0,
        flows=[],
        overflow=False,
        permits=16,
        ns=30_000_000,
        pending_limit=128,
        running_limit=16,
        cache_limit=256,
    )
    large = dict(
        end,
        pending=128,
        running=16,
        permits=0,
        open_commands=16,
        queued=112,
        cached=1,
        listeners=1,
        untouched=list(range(128, 132)),
        ns=1,
    )
    joined = dict(large, cached=4, ns=4)
    data = dict(
        barriers=dict(large=large, joined=joined, drained=end, open=5),
        operations=[dict(id=1, sent=2, ack=3)],
        receipts=[
            dict(rendered=0, accepted=20_000_005, batch=1 + i // 16) for i in range(132)
        ],
        service=dict(end=dict(ns=31_000_000)),
    )
    check_barriers(data, spec)
    large["pending"] -= 1
    with pytest.raises(Difference, match="plateau"):
        check_barriers(data, spec)
    large["pending"] += 1
    joined["untouched"] = [129, 130, 131]
    with pytest.raises(Difference, match="pre-attempt"):
        check_barriers(data, spec)
    joined["untouched"] = large["untouched"]
    data["receipts"][0]["accepted"] -= 1
    with pytest.raises(Difference, match="early"):
        check_barriers(data, spec)
