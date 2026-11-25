"""SEC-001：操作凭据与授权。

检查开启授权后公开 ping 和受保护查询、控制命令的访问契约。
ping 须可匿名使用，有效 operator 凭据须能查询和暂停节点。
拒绝的请求不得改变流程树。
"""

from takler.core import Flow

from takler_test_suite.harness.online import snapshot, write_definition
from takler_test_suite.harness.runtime import require
from takler_test_suite.harness.security import (
    assert_no_secrets,
    denied,
    secure,
    without_config,
)


def prepare(evidence, service):
    secure(evidence, service)


def run(evidence, service):
    flow = Flow("authorized")
    flow.add_task("work")
    target = write_definition(evidence, flow)
    service.client("load", str(target))
    before = snapshot(evidence, service, "before")
    missing = without_config(service)
    wrong = {
        **service.env,
        "TAKLER_SECRET_FILE": str(service.directory / "security/wrong.secret"),
    }
    results = {}
    for name, env in (("missing", missing), ("wrong", wrong)):
        ping = service.client("ping", env=env)
        require(ping.returncode == 0, "Public ping required operator credentials")

        query = service.client(
            "snapshot", "--scope", "/authorized", env=env, allow_failure=True
        )
        results[f"{name}_query"] = denied(evidence, query, f"{name}-query")
        control = service.client(
            "suspend", "/authorized/work", env=env, allow_failure=True
        )
        results[f"{name}_control"] = denied(evidence, control, f"{name}-control")

    whitelist = service.directory / "security/whitelist"
    original = whitelist.read_text()
    try:
        whitelist.write_text("__scn07_unlisted_user__\n")
        control = service.client("suspend", "/authorized/work", allow_failure=True)
        results["unlisted_user"] = denied(evidence, control, "unlisted-user")
    finally:
        whitelist.write_text(original)
    after = snapshot(evidence, service, "after-denials")
    require(after == before, "Denied requests changed the tree")

    service.client("suspend", "/authorized/work")
    accepted = snapshot(evidence, service, "valid-control")
    require(
        accepted["/authorized/work"]["summary"]["suspended"],
        "Valid operator control failed",
    )
    audit = (service.directory / "audit.jsonl").read_text()
    assert_no_secrets(evidence, audit, (service.directory / "server.log").read_text())
    evidence.record_checks(
        public_ping=True,
        valid_operator_query=True,
        valid_operator_control=True,
        denials=results,
        denied_tree_unchanged=True,
    )


if __name__ == "__main__":
    from takler_test_suite.harness.runner import main_case

    raise SystemExit(main_case(__file__))
