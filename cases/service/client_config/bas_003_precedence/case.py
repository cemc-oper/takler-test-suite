"""BAS-003：客户端配置与环境隔离。

用两个独立服务区分地址来自 CLI、连接文件还是环境变量。
CLI 地址须覆盖连接文件，连接文件须覆盖环境中的地址和传输设置，
指定缺失的连接文件时须报错，后续默认调用仍须到达原服务。
"""

import json

from takler.core import Flow

from takler_test_suite.harness.online import rejected, write_definition
from takler_test_suite.harness.runtime import LocalService, require


def run(evidence, service):
    peer = LocalService(evidence, name="peer")
    try:
        peer.start()
        load_service_definitions(evidence, service, peer)
        original = service.env.copy()

        env_only = {
            **service.env,
            "TAKLER_HOST": "127.0.0.1",
            "TAKLER_PORT": str(peer.port),
        }
        env_only.pop("TAKLER_CONNECT_FILE")
        environment_target = read_target(service, env_only)
        require(environment_target == "B", "Address environment did not select B")

        config_over_env = {
            **env_only,
            "TAKLER_HOST": "not-a-real-host.invalid",
            "TAKLER_CONNECT_FILE": str(service.config),
            "TAKLER_TRANSPORT": "http" if service.transport == "grpc" else "grpc",
        }
        config_target = read_target(service, config_over_env)
        require(config_target == "A", "Connect file did not override environment")
        cli_target = read_target(service, config_over_env, peer.address)
        require(cli_target == "B", "CLI address did not override connect file")

        missing_path = evidence.directory / "absent.yaml"
        missing = {**service.env, "TAKLER_CONNECT_FILE": str(missing_path)}
        failure = service.client("ping", env=missing, address=(), allow_failure=True)
        missing_result = check_missing_config(
            failure, service.client_kind, missing_path
        )
        evidence.write_json(
            "missing-config.json",
            {**missing_result, "stdout": failure.stdout, "stderr": failure.stderr},
        )
        require(service.env == original, "Per-call settings leaked")
        default_target = read_target(service, service.env)
        require(default_target == "A", "Per-call settings leaked")
        evidence.record_checks(
            transport=service.transport,
            environment_target=environment_target,
            config_over_environment=config_target,
            cli_over_config=cli_target,
            config_transport_over_environment=True,
            missing_config=missing_result,
            subsequent_default_target=default_target,
        )
    finally:
        peer.stop()


def load_service_definitions(evidence, service, peer):
    for instance, name in ((service, "address_a"), (peer, "address_b")):
        definition = write_definition(evidence, Flow(name), f"{name}.json")
        instance.client("load", str(definition))


def read_target(service, env, address=()):
    response = service.client(
        "snapshot",
        "--scope",
        "/",
        "--fields",
        "summary",
        env=env,
        address=address,
    )
    paths = set(json.loads(response.stdout)["nodes_by_path"])
    if paths == {"/", "/address_a"}:
        return "A"
    if paths == {"/", "/address_b"}:
        return "B"
    require(False, "Client reached an unexpected tree")


def check_missing_config(response, client_kind, missing_path):
    if client_kind == "go":
        require(
            response.returncode == 1
            and not response.stdout
            and response.stderr.startswith("cannot load the connect config ")
            and str(missing_path) in response.stderr
            and "no such file or directory" in response.stderr,
            "Go did not reject the missing connect config before connecting",
        )
        return {"category": "missing_connect_config", "exit_code": 1}
    return rejected(response, "FileNotFoundError", 3)


if __name__ == "__main__":
    from takler_test_suite.harness.runner import main_case

    raise SystemExit(main_case(__file__))
