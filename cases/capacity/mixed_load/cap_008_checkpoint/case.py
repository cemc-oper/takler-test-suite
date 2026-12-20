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
    if name not in ("small", *cells()) or (service.client_kind, service.transport) != (
        "python",
        "grpc",
    ):
        raise EnvironmentBlocked(
            "Use small or a registered P01-P10 cell over Python/gRPC"
        )
    service.cell = name


def run(evidence, service):
    from takler_test_suite.checkpoints.window import run, small

    service.stop()
    check = small(evidence) if service.cell == "small" else run(evidence, service.cell)
    evidence.record_checks(**asyncio.run(check))


if __name__ == "__main__":
    from takler_test_suite.harness.runner import main_case

    raise SystemExit(main_case(__file__))
