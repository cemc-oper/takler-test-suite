"""CAP-008：检查点保存、监控与同轮请求配对。

在相同绝对投放时刻执行混合负载，区分窗口内保存与最终停机保存。
默认用小树验证真实异步入口，不启动十万叶试验。
"""

import asyncio
import os

from takler_test_suite.harness.runtime import EnvironmentBlocked


def prepare(evidence, service):
    from takler_test_suite.checkpoints.plan import cells

    name = os.environ.get("SCENARIO_CHECKPOINT", "small")
    if (service.client_kind, service.transport) != (
        "python",
        "grpc",
    ):
        raise EnvironmentBlocked("Use Python/gRPC for checkpoint scenarios")
    if name.startswith("period-"):
        from takler_test_suite.checkpoints import period

        period.prepare(evidence, service, name.removeprefix("period-"))
    elif name not in ("small", *cells()):
        raise EnvironmentBlocked("Unknown checkpoint configuration")
    service.cell = name


def run(evidence, service):
    from takler_test_suite.checkpoints.window import run, small

    if service.cell.startswith("period-"):
        from takler_test_suite.checkpoints import period

        period.run(evidence, service)
        return
    service.stop()
    check = small(evidence) if service.cell == "small" else run(evidence, service.cell)
    evidence.record_checks(**asyncio.run(check))


if __name__ == "__main__":
    from takler_test_suite.harness.runner import main_case

    raise SystemExit(main_case(__file__))
