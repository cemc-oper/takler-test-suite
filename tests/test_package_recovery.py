import json

import pytest

from takler_test_suite.harness.runtime import RunError
from takler_test_suite.recovery.package_review import (
    cancellation,
    compare,
    prior_client,
    services,
)


def trial(label):
    row = cancellation(
        dict(
            name="C01",
            branch="branch-" + label,
            attempt="attempt-" + label,
            operation="operation-" + label,
            outcome="pending",
            calls=1,
            child_reports=1,
            product=False,
            competitor_ns=None,
            transitions=[["active", "active"]],
        )
    )
    assert "attempt-" + label not in str(row)
    return dict(run=label, transport="grpc", client="python", **row)


def test_local_measurements_are_not_cross_run_ids():
    compare(
        [dict(trial("s5"), selected="one", polling_upper=2)],
        [dict(trial("s6"), selected="two", polling_upper=1)],
    )


@pytest.mark.parametrize(
    "field, value",
    [
        ("run", "s5"),
        ("calls", 2),
        ("transitions", []),
        ("competitor", True),
        ("outcome", "complete"),
        ("issues", ["missing_attempt"]),
        ("child_reports", 2),
        ("transport", "http"),
    ],
)
def test_changed_result_or_reused_evidence(field, value):
    with pytest.raises(RunError):
        compare([trial("s5")], [{**trial("s6"), field: value}])


@pytest.mark.parametrize("field", ["branch", "operation", "attempt"])
def test_identity_must_be_independent(field):
    a, b = trial("s5"), trial("s6")
    b["identity"][field] = a["identity"][field]
    with pytest.raises(RunError, match="identity"):
        compare([a], [b])


def test_reject_missing_and_extra_service_lifetimes(tmp_path):
    report = dict(
        case_id="RCV-003",
        cleanup_history=[{"returncode": -9}, {"returncode": 0}],
        run_id=tmp_path.name,
        profile="local",
        result="passed",
    )
    with pytest.raises(RunError, match="Incomplete"):
        services(tmp_path, report, {}, {})
    for index in range(3):
        (tmp_path / f"service-{index}-lifecycle.json").touch()
    with pytest.raises(RunError, match="Incomplete"):
        services(tmp_path, report, {}, {})


@pytest.mark.parametrize("command,flag", [("s5", 33), ("s4", 0)])
def test_bind_old_refusal_to_actual_client(tmp_path, command, flag):
    message = dict(kind="s4_resume", sha256=command, response=dict(flag=flag))
    (tmp_path / "events.jsonl").write_text(json.dumps(message))
    with pytest.raises(RunError, match="old-client refusal"):
        prior_client(tmp_path, dict(client="go", case_id="RCV-005"), {}, dict(go="s4"))


def test_scripted_reader_still_uses_the_selected_installation(tmp_path):
    build = {
        "native": "native-s6",
        "files": {
            "python": {"path": "/test/bin/python"},
            "takler-server": {"path": "/test/bin/takler-server"},
        },
    }
    report = dict(
        case_id="RCV-005",
        run_id=tmp_path.name,
        profile="local",
        result="passed",
        client="go",
        transport="http",
        server_history=[
            dict(checkpoint="R10/restore/state.check", pid=1, ports=[9001])
        ],
        cleanup_history=[
            dict(pid=1, returncode=0, cleanup_verified=True, forced=False)
        ],
    )
    event = dict(
        program="/test/bin/python",
        native_sha256="native-s6",
        passed=True,
        cleanup_verified=True,
        port_free=True,
        pid=1,
        ports=[9001],
        returncode=0,
        ready=True,
        process_gone=True,
        start={"boot_ns": 1},
        exit={"boot_ns": 2},
    )
    path = tmp_path / "service-1-lifecycle.json"
    path.write_text(json.dumps(event))
    (tmp_path / "events.jsonl").touch()
    assert services(tmp_path, report, build, {})["services"] == 1
    for changes in (
        dict(program="/test/bin/other"),
        dict(native_sha256="native-s5"),
        dict(process_gone=False),
    ):
        path.write_text(json.dumps({**event, **changes}))
        with pytest.raises(RunError):
            services(tmp_path, report, build, {})
