"""CAP-006：由真实服务循环判断前置条件，独立模拟执行器接受提交并回报。

默认仅使用 12 个叶任务。真实调度期间不给下游任务发送 Run。
"""

import asyncio
import os

from takler_test_suite.harness.runtime import EnvironmentBlocked, require
from takler_test_suite.schedule.provenance import environment
from takler_test_suite.schedule.plan import WINDOWS, inputs
from takler_test_suite.schedule.window import run as run_window


def prepare(evidence, service):
    window = os.environ.get("SCENARIO_SCHEDULE_WINDOW", "smoke")
    if window not in WINDOWS or (service.client_kind, service.transport) != (
        "python",
        "grpc",
    ):
        raise EnvironmentBlocked(
            "CAP-006 requires a known window, Python and loopback gRPC"
        )
    service.plan = inputs(window)
    service.measure = os.environ.get("SCENARIO_SCHEDULE_TIMING", "on") != "off"
    evidence.write_json("environment.json", environment())


def run(evidence, service):
    service.stop()
    checks = asyncio.run(run_window(evidence, service.plan, measure=service.measure))
    evidence.record_checks(**checks)
    require(not checks["dropped"], "Missing samples")
    if "faults" in checks:
        require(not checks["faults"]["unexpected"], "Unexpected fault outcome")
    expected = service.plan.get("fault", {})
    require(
        checks["received"] == expected.get("received", len(service.plan["rows"])),
        "Incomplete receipts",
    )
    if service.measure:
        require(
            checks["authorized"] == expected.get("authorized", checks["received"]),
            "Authorization mismatch",
        )


if __name__ == "__main__":
    from takler_test_suite.harness.runner import main_case

    raise SystemExit(main_case(__file__))
