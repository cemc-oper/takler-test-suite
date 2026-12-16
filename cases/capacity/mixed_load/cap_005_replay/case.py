"""CAP-005：合成高峰回放与跨窗核对。

校验合成输入，在独立本机服务上按绝对时刻回放，默认使用 12 叶小树。
逐项核对回执、公开末态和跨窗平衡，确认本轮服务和观察进程均已退出。
"""

import asyncio
import os

from takler_test_suite.harness.online import snapshot, write_definition
from takler_test_suite.harness.runtime import EnvironmentBlocked, require
from takler_test_suite.replay.environment import environment
from takler_test_suite.replay.eps import SMALL_EPS
from takler_test_suite.replay.faults import FAULTS
from takler_test_suite.replay.report import evaluate
from takler_test_suite.replay.samples import load
from takler_test_suite.replay.tree import MARKER, SMALL, SMOKE, build
from takler_test_suite.replay.window import interference, run_window


def prepare(evidence, service):
    manifest, _, plans = load()
    window = os.environ.get("SCENARIO_REPLAY_WINDOW", "smoke")
    plans.update(SMALL_EPS, smoke=SMOKE)
    if window not in plans:
        raise EnvironmentBlocked("Unsupported SCENARIO_REPLAY_WINDOW")
    if (service.client_kind, service.transport) != ("python", "grpc"):
        raise EnvironmentBlocked("CAP-005 requires Python and loopback gRPC")
    fault = os.environ.get("SCENARIO_REPLAY_FAULT")
    if fault is not None and (fault not in FAULTS or window != "smoke"):
        raise EnvironmentBlocked("Choose one supported smoke fault")
    service.variant = os.environ.get("SCENARIO_REPLAY_VARIANT", "base")
    try:
        interference(window, service.variant)
    except ValueError as error:
        raise EnvironmentBlocked(str(error)) from error
    service.replay_level = os.environ.get("SCENARIO_REPLAY_LEVEL", "INFO")
    if service.replay_level not in ("INFO", "WARNING"):
        raise EnvironmentBlocked("Unsupported SCENARIO_REPLAY_LEVEL")
    evidence.write_json(
        "environment.json",
        dict(
            environment=environment(),
            level=service.replay_level,
            window=window,
            variant=service.variant,
            source=plans[window]["start"],
            fault=fault,
            arrival="same_second",
            log="replay-server.log",
        ),
    )
    service.replay_fault = fault
    service.replay_window = window
    service.replay_plan = plans[window]
    evidence.write_json("inputs.json", manifest)
    evidence.record("verified", windows=list(plans))


def run(evidence, service):
    tree = build(SMALL, SMOKE, begin=False)
    flow = tree.bunch.flows["f000"]
    target = write_definition(evidence, flow)
    service.client("load", str(target))
    nodes = snapshot(evidence, service, "loaded", flow.node_path)
    expected = [flow]
    for node in expected:
        expected.extend(node.children)
    require(set(nodes) == {n.node_path for n in expected}, "Loaded paths differ")
    tasks = [n for n in nodes.values() if n["summary"]["node_kind"] == "task"]
    require(len(tasks) == SMALL["tasks"], "Wrong task count")
    for task in tasks:
        runtime = task["groups"]["runtime"]
        require(
            task["summary"]["status"] == "unknown"
            and runtime["attempt_id"] is None
            and runtime["try_no"] == 0,
            "Unexpected execution",
        )
    for actor in (2, 4):
        fields = nodes[tree.actors[actor].node_path]["groups"]["parameters"]["user"]
        require(
            any(p["name"] == MARKER and p["value"] == "unset" for p in fields),
            "Wrong marker",
        )
    events = nodes[tree.actors[0].node_path]["groups"]["definition"]["events"]
    require(
        events == [{"name": f"e{i}", "initial_value": False} for i in range(2)],
        "Wrong events",
    )
    service.stop()
    result = asyncio.run(
        run_window(
            evidence,
            service.replay_window,
            service.replay_plan,
            fault=service.replay_fault,
            variant=service.variant,
            level=service.replay_level,
        )
    )
    evidence.record_checks(
        window=service.replay_window,
        load_nodes=len(nodes),
        variant=service.variant,
        level=service.replay_level,
        performance=evaluate(service.replay_window, result),
        balance=result["balance"],
        reads=result["reads"],
        matched=result["matched"],
        differences=len(result["differences"]),
        uncovered=result["uncovered"],
    )
    require(not result["differences"], "Operation mismatch, see reconciliation.json")


if __name__ == "__main__":
    from takler_test_suite.harness.runner import main_case

    raise SystemExit(main_case(__file__))
