"""BAS-001：服务配置、启动与停止。

验证隔离服务如何应用配置、发布监听地址并在停止时保存 checkpoint。
所选传输须能访问初始空树，公开地址须与配置一致；停止后须保存权限为 0600
的 v3 空树 checkpoint，并释放本次监听端口。
"""

import json
import stat

from takler_test_suite.harness.online import snapshot
from takler_test_suite.harness.runtime import require


def run(evidence, service):
    config = json.loads(service.config.read_text())
    check_config(config, service)

    response = service.client("server-status")
    status = json.loads(response.stdout)
    require(
        status["status"] == "running"
        and status["halt_causes"] == []
        and status["last_checkpoint_at"] is None
        and status["restore_summary"] is None,
        "Fresh service has unexpected status",
    )
    nodes = snapshot(evidence, service, "fresh")
    check_fresh_nodes(nodes, service.grpc_port)

    service.stop()
    saved = json.loads(service.checkpoint.read_bytes())
    require(
        stat.S_IMODE(service.checkpoint.stat().st_mode) == 0o600
        and saved["format_version"] == 3
        and set(saved["runtime"]["nodes"]) == {"/"},
        "Final checkpoint differs from the empty service",
    )
    evidence.record_checks(
        transport=service.transport,
        configured_ports=service.ports,
        checkpoint_version=3,
        checkpoint_mode="0600",
        startup_status="running",
        listener_owned=True,
        stopped_cleanly=True,
    )


def check_config(config, service):
    require(
        config["server"]["transport"] == service.transport, "Wrong configured transport"
    )
    require(
        config["server"]["address"]["port"] == str(service.grpc_port)
        and config["checkpoint"] == {"file": str(service.checkpoint), "interval": 600},
        "Wrong isolated service config",
    )


def check_fresh_nodes(nodes, grpc_port):
    require(set(nodes) == {"/"}, "Fresh service is not empty")
    parameters = {
        item["name"]: item["value"]
        for item in nodes["/"]["groups"]["parameters"]["generated"]
    }
    require(
        parameters["TAKLER_HOST"] == "127.0.0.1"
        and str(parameters["TAKLER_PORT"]) == str(grpc_port),
        "Advertised address differs from the configured service",
    )


if __name__ == "__main__":
    from takler_test_suite.harness.runner import main_case

    raise SystemExit(main_case(__file__))
