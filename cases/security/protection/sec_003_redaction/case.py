"""SEC-003：敏感信息与非法访问。

验证公开查询的参数脱敏以及对越界范围、未知字段的拒绝。
敏感值须被遮蔽，普通值仍可读取，非法请求须被拒绝。
查询和拒绝操作不得改变应用状态。
"""

import json

from takler.core import Flow

from takler_test_suite.harness.online import snapshot, write_definition
from takler_test_suite.harness.probe import Probe
from takler_test_suite.harness.runtime import require
from takler_test_suite.harness.security import assert_no_secrets, private_secret, secure


def prepare(evidence, service):
    secure(evidence, service)
    service.security["query_redacted_parameters"] = ["API_KEY"]


def build_flows(api_key):
    flow = Flow("redacted")
    flow.add_parameter(
        {
            "API_KEY": api_key,
            "PUBLIC_VALUE": "visible-sample",
        }
    )
    flow.add_task("work")
    other = Flow("outside")
    other.add_task("work")
    return flow, other


def run(evidence, service):
    api_key = private_secret(evidence, "api_key")
    flow, other = build_flows(api_key)
    private_target = write_definition(evidence, flow, "private-definition.json")
    service.client("load", str(private_target))
    outside_target = write_definition(evidence, other, "outside.json")
    service.client("load", str(outside_target))

    before = snapshot(evidence, service, "before")
    public = service.client("show", "--scope", "/redacted", "--show-all")
    assert_no_secrets(evidence, public.stdout, public.stderr, json.dumps(before))
    check_public_parameters(before)

    with Probe(evidence, service) as probe:
        summary = probe.ok("summary", scope="/redacted")
        detail = probe.ok("detail", path="/redacted", groups=["parameters"])
        assert_no_secrets(evidence, json.dumps(detail))
        evidence.write_json("redacted-detail.json", detail)

        out_of_scope = probe.call("detail", path="/outside/work", groups=["runtime"])
        require(not out_of_scope["ok"], "Detail escaped its authorized query scope")
        invalid = probe.ok(
            "raw",
            document={
                "kind": "page_request",
                "schema_version": 1,
                "scope_path": "/redacted",
                "field_groups": ["summary"],
                "unexpected": "field",
            },
        )
        evidence.write_json("invalid-field.json", invalid)
        require(
            invalid["kind"] == "error" and invalid["code"] == "invalid_request",
            "Server accepted an unknown query field",
        )
        foreign = probe.ok(
            "raw",
            document={
                "kind": "detail_request",
                "schema_version": 1,
                "session_id": summary["session_id"],
                "query_id": summary["query_id"],
                "path": "/outside/work",
                "flow_generation": "foreign-test-generation",
                "attempt_id": None,
                "field_groups": ["runtime"],
            },
        )
        require(foreign["kind"] == "error", "Server allowed a scope escape")
        evidence.write_json(
            "query-denials.json",
            {
                "client_scope": out_of_scope,
                "unknown_field": invalid,
                "server_scope": foreign,
            },
        )
    after = snapshot(evidence, service, "after")
    require(before == after, "Invalid query changed application state")
    assert_no_secrets(
        evidence,
        (service.directory / "server.log").read_text(),
        (service.directory / "audit.jsonl").read_text(),
    )
    evidence.record_checks(
        parameter_redacted=True,
        public_parameter_visible=True,
        server_unknown_field_rejected=True,
        scope_escape_rejected=True,
        query_read_only=True,
    )


def check_public_parameters(nodes):
    items = {
        item["name"]: item
        for item in nodes["/redacted"]["groups"]["parameters"]["user"]
    }
    require(
        items["API_KEY"]["redacted"]
        and items["API_KEY"].get("value") is None
        and items["PUBLIC_VALUE"]["value"] == "visible-sample",
        "Public parameter redaction is incorrect",
    )


if __name__ == "__main__":
    from takler_test_suite.harness.runner import main_case

    raise SystemExit(main_case(__file__))
