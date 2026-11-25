"""DPL-002：非法与重复部署。

在已部署流程上尝试加载同名流程或非法定义。
每次加载须返回预期错误类别，原流程快照和定义代次须保持一致，
根树中不得出现部分加载的节点。
"""

import copy
import json

from takler.core import Flow

from takler_test_suite.harness.online import rejected, snapshot, write_definition
from takler_test_suite.harness.runtime import require


def build_flow():
    original = Flow("stable")
    original.add_parameter("MARKER", "original")
    original.add_task("keep")
    return original


def run(evidence, service):
    original = build_flow()
    path = write_definition(evidence, original)
    service.client("load", str(path))
    baseline = snapshot(evidence, service, "before-invalid", "/stable")
    document = json.loads(path.read_bytes())
    results = {}
    for label, data, category in invalid_samples(document):
        candidate = evidence.directory / f"{label}.json"
        candidate.write_bytes(
            data if isinstance(data, bytes) else json.dumps(data).encode()
        )
        response = service.client("load", str(candidate), allow_failure=True)
        results[label] = rejected(response, category)
        # Compare the whole tree, including its definition generation.
        unchanged = snapshot(evidence, service, f"after-{label}", "/stable")
        require(
            unchanged == baseline, f"{label}: failed load changed the original tree"
        )
    roots = snapshot(evidence, service, "final-root")
    require(
        set(roots) == {"/", "/stable", "/stable/keep"},
        "Failed load partially added nodes",
    )
    evidence.record_checks(
        transport=service.transport,
        rejected=results,
        original_tree_unchanged=True,
        definition_generation=baseline["/stable"]["summary"]["definition_generation"],
    )


def invalid_samples(document):
    duplicate = copy.deepcopy(document)
    duplicate["root"]["user_parameters"] = [{"name": "MARKER", "value": "replacement"}]
    duplicate["root"]["children"] = [{"name": "unexpected", "type_id": "takler.task"}]
    return (
        ("duplicate_flow", duplicate, "flow_state"),
        (
            "runtime_field",
            {
                **document,
                "root": {**document["root"], "task_id": "synthetic-invalid-field"},
            },
            "invalid_request",
        ),
        (
            "unknown_type",
            {
                **document,
                "root": {**document["root"], "type_id": "untrusted.flow"},
            },
            "invalid_request",
        ),
        ("unknown_version", {**document, "schema_version": 99}, "invalid_request"),
        ("broken_json", b'{"kind":', "invalid_request"),
    )


if __name__ == "__main__":
    from takler_test_suite.harness.runner import main_case

    raise SystemExit(main_case(__file__))
