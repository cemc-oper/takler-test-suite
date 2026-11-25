"""SEC-002：TLS 与证书验证。

验证客户端对服务 TLS 信任链和证书名称的检查。
信任链和名称均正确时须能连接，不受信任的 CA、错误名称和明文连接均须失败。
失败探测不得泄露凭据，随后有效连接仍须可用。
"""

from takler_test_suite.harness.runtime import require
from takler_test_suite.harness.security import (
    assert_no_secrets,
    denied,
    secure,
    without_config,
)


def prepare(evidence, service):
    secure(evidence, service, tls=True)


def run(evidence, service):
    trusted = service.client("ping")
    require(trusted.returncode == 0, "Trusted TLS connection failed")
    service.client("server-status")
    name_from_url = service.client_kind == "python" and service.transport == "http"
    results = {}
    for name, env, address in tls_samples(service, name_from_url):
        result = service.client("ping", env=env, address=address, allow_failure=True)
        results[name] = denied(evidence, result, name, connection=True)
        assert_no_secrets(evidence, result.stdout, result.stderr)

    recovered = service.client("ping")
    require(recovered.returncode == 0, "Failed TLS probe broke the valid connection")
    evidence.record_checks(
        trusted_ca_and_name=True,
        failures=results,
        recovered_valid_connection=True,
        certificate_checks_enabled=True,
        name_check="URL host" if name_from_url else "explicit TLS server name",
    )


def tls_samples(service, name_from_url):
    wrong_ca = {
        **service.env,
        "TAKLER_TLS_CA_FILE": str(service.directory / "security/untrusted.crt"),
    }
    if name_from_url:
        wrong_name = service.env.copy()
        address = ("--host", "localhost", "--port", str(service.port))
    else:
        wrong_name = {**service.env, "TAKLER_TLS_SERVER_NAME": "not-localhost.invalid"}
        address = None
    return (
        ("wrong-ca", wrong_ca, None),
        ("wrong-name", wrong_name, address),
        ("plaintext", without_config(service), None),
    )


if __name__ == "__main__":
    from takler_test_suite.harness.runner import main_case

    raise SystemExit(main_case(__file__))
