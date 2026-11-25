"""BAS-002：传输选择与连接失败。

使用所选 CLI 和传输检查服务可达性和连接失败的退出契约。
服务启动后须可查询运行状态；访问无人监听的端口或已停止的服务时，
客户端均须报告 ClientConnectionError 并以状态码 4 退出。
"""

import json
import socket

from takler_test_suite.harness.online import rejected
from takler_test_suite.harness.runtime import require


def run(evidence, service):
    response = service.client("server-status")
    status = json.loads(response.stdout)
    require(status["status"] == "running", "Expected reachable service")

    # Reserve an unused port without accepting connections.
    with socket.socket(socket.AF_INET6) as reserved:
        reserved.bind(("::", 0))
        wrong_port = reserved.getsockname()[1]
        wrong = service.client(
            "ping",
            address=("--host", "127.0.0.1", "--port", str(wrong_port)),
            allow_failure=True,
        )
        wrong_result = rejected(wrong, "ClientConnectionError", 4)

    service.stop()
    lost = service.client("ping", allow_failure=True)
    lost_result = rejected(lost, "ClientConnectionError", 4)

    evidence.record_checks(
        transport=service.transport,
        reachable=True,
        wrong_port=wrong_result,
        after_stop=lost_result,
        retry_window=0,
    )


if __name__ == "__main__":
    from takler_test_suite.harness.runner import main_case

    raise SystemExit(main_case(__file__))
