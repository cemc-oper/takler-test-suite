"""CAP-007：在独立进程内安装六组公开字段并与同一版本逐项核对。

默认小树只更新一次背景 Meter，确认连续增量和无变化响应。
"""

import asyncio
import os

from takler_test_suite.full_monitor.window import run as run_window
from takler_test_suite.harness.runtime import EnvironmentBlocked


def prepare(evidence, service):
    size = os.environ.get("SCENARIO_FULL_MONITOR", "small")
    if size not in ("small", "large", "burst", "held") or (
        service.client_kind,
        service.transport,
    ) != (
        "python",
        "grpc",
    ):
        raise EnvironmentBlocked(
            "CAP-007 requires small, large, burst or held, Python and loopback gRPC"
        )
    service.monitor_size = size


def run(evidence, service):
    service.stop()
    evidence.record_checks(**asyncio.run(run_window(evidence, service.monitor_size)))


if __name__ == "__main__":
    from takler_test_suite.harness.runner import main_case

    raise SystemExit(main_case(__file__))
