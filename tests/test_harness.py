import json
import os
import signal
import subprocess
import sys
from dataclasses import replace
from pathlib import Path
from unittest.mock import Mock

import pytest

from takler_test_suite.harness import runner
from takler_test_suite.harness.catalog import CatalogError, load_catalog
from takler_test_suite.harness.runtime import Evidence, LocalService, RunError, wait_for
from takler_test_suite.paths import ROOT


@pytest.mark.parametrize(
    ("script", "args", "expected"),
    [
        ("run.py", ["validate"], "Catalog valid:"),
        ("run.py", ["list"], "DEF-001"),
        ("run.py", ["describe", "DEF-001"], "流程尚未开始"),
        ("reproduce.py", ["--help"], "--workers"),
        ("assets/cleanup_service_helpers.py", ["--help"], "--check"),
    ],
)
def test_checkout_entry_without_installation(tmp_path, script, args, expected):
    result = subprocess.run(
        [sys.executable, "-I", "-S", "-B", str(ROOT / script), *args],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        timeout=5,
        check=True,
    )
    assert expected in result.stdout


@pytest.mark.parametrize(
    "case",
    [
        case
        for case in load_catalog(ROOT / "catalog.toml").values()
        if case.status == "executable"
    ],
    ids=lambda case: case.id,
)
def test_registered_case_supports_direct_help(tmp_path, case):
    runs = tmp_path / "runs"
    result = subprocess.run(
        [sys.executable, "-I", "-B", case.entry, "--runs-dir", runs, "--help"],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        timeout=10,
    )
    assert result.returncode == 0, result.stderr
    assert f"{case.id} {case.title}" in result.stdout
    assert not runs.exists()


def test_direct_offline_case_uses_catalog_profile_and_writes_report(tmp_path):
    case = load_catalog(ROOT / "catalog.toml")["DEF-001"]
    runs = tmp_path / "runs"
    result = subprocess.run(
        [sys.executable, "-I", "-B", case.entry, "--runs-dir", runs],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        timeout=10,
    )
    assert result.returncode == 0, result.stderr + result.stdout
    assert "RESULT=passed" in result.stdout
    report = read_report(runs)
    assert report["case_id"] == case.id and report["profile"] == "offline"
    assert report["result"] == "passed" and report["checks"]["root"] == "/"
    assert "server" not in report


@pytest.mark.parametrize(
    ("case_id", "expected"),
    [
        ("DEF-001", ["流程尚未开始", "uv run run.py run DEF-001 --profile offline"]),
        (
            "EXE-002",
            [
                "SCENARIO_ORVIX_BIN=/absolute/path/to/orvix "
                "uv run run.py run EXE-002 --profile local",
                "Case details: cases/execution/submission/exe_002_uncertain/README.md",
            ],
        ),
        (
            "EXE-003",
            [
                "SCENARIO_ORVIX_BIN=/absolute/path/to/orvix "
                "uv run --group workflow run.py run EXE-003 --profile local"
            ],
        ),
    ],
)
def test_describe_prints_case_and_run_command(
    tmp_path, monkeypatch, capsys, case_id, expected
):
    def unexpected_execution(*args):
        pytest.fail("describe tried to load or execute a case")

    monkeypatch.setattr(runner, "load_entry", unexpected_execution)
    monkeypatch.setattr(runner, "execute", unexpected_execution)
    runs_dir = tmp_path / "runs"
    monkeypatch.setattr(
        sys, "argv", ["run.py", "--runs-dir", str(runs_dir), "describe", case_id]
    )
    assert runner.main() == 0
    output = capsys.readouterr().out
    assert output.startswith(case_id)
    assert all(text in output for text in expected)
    assert not runs_dir.exists()


@pytest.mark.parametrize(
    ("source", "expected"),
    [
        (
            '"""Check task state."""\nraise AssertionError("case was imported")\n',
            "Check task state.",
        ),
        (
            'raise AssertionError("case was imported")\n',
            "No case description available.",
        ),
    ],
)
def test_describe_reads_source_without_importing_it(
    tmp_path, monkeypatch, capsys, source, expected
):
    case = load_catalog(ROOT / "catalog.toml")["DEF-001"]
    entry = tmp_path / "case.py"
    entry.write_text(source)
    case = replace(case, entry=entry)
    monkeypatch.setattr(runner, "load_catalog", lambda _: {case.id: case})
    monkeypatch.setattr(sys, "argv", ["run.py", "describe", case.id])
    assert runner.main() == 0
    assert expected in capsys.readouterr().out


def test_describe_planned_case_shows_status(monkeypatch, capsys):
    case = load_catalog(ROOT / "catalog.toml")["DEF-001"]
    planned = replace(case, status="planned", entry=None)
    monkeypatch.setattr(runner, "load_catalog", lambda _: {planned.id: planned})
    monkeypatch.setattr(sys, "argv", ["run.py", "describe", planned.id])
    assert runner.main() == 0
    output = capsys.readouterr().out
    assert planned.title in output
    assert "Status: planned" in output
    assert "uv run" not in output


def test_describe_unknown_case_is_a_usage_error(monkeypatch, capsys):
    monkeypatch.setattr(sys, "argv", ["run.py", "describe", "DEF-999"])
    with pytest.raises(SystemExit) as exc:
        runner.main()
    assert exc.value.code == 2
    assert "unknown case ID: DEF-999" in capsys.readouterr().err


@pytest.mark.parametrize(
    ("workspace", "state_home", "explicit"),
    [
        (False, None, False),
        (False, "", False),
        (False, "relative", False),
        (False, "absolute", False),
        (False, "absolute", True),
        (True, "absolute", False),
        (True, "absolute", True),
    ],
)
def test_inspect_uses_private_run_root(
    tmp_path, monkeypatch, capsys, workspace, state_home, explicit
):
    user_home = tmp_path / "user"
    state_dir = tmp_path / "custom-state"
    monkeypatch.setattr(Path, "home", lambda: user_home)
    monkeypatch.setattr(runner, "ROOT", tmp_path / "standalone")
    runs_dir = user_home / ".local/state/takler-test-suite/runs"
    if state_home == "absolute":
        monkeypatch.setenv("XDG_STATE_HOME", str(state_dir))
        runs_dir = state_dir / "takler-test-suite/runs"
    elif state_home is None:
        monkeypatch.delenv("XDG_STATE_HOME", raising=False)
    else:
        monkeypatch.setenv("XDG_STATE_HOME", state_home)
    if workspace:
        monkeypatch.setattr(
            runner, "ROOT", tmp_path / "takler-devel/repo/takler-test-suite"
        )
        runs_dir = tmp_path / "workspace/takler-test-suite/runs"
    options = []
    if explicit:
        runs_dir = tmp_path / "private-evidence"
        options = ["--runs-dir", str(runs_dir)]
    run_id = "cap-004-example"
    report = runs_dir / run_id / "report.json"
    report.parent.mkdir(parents=True)
    record = {"run_id": run_id, "result": "passed"}
    report.write_text(json.dumps(record))
    monkeypatch.setattr(sys, "argv", ["run.py", *options, "inspect", run_id])
    assert runner.main() == 0
    assert json.loads(capsys.readouterr().out) == record


@pytest.mark.parametrize(
    ("edit", "error"),
    [
        (
            lambda text: text + text[text.index("[[cases]]") :],
            "duplicate ID",
        ),
        (
            lambda text: text.replace(
                'category = "submission"', 'category = "restoring"'
            ),
            "invalid category",
        ),
        (
            lambda text: text.replace('profiles = ["local"]', 'profiles = ["offline"]'),
            "requires profile local",
        ),
        (lambda text: text.replace("case.py", "../case.py"), "invalid entry path"),
        (lambda text: text.split("\nentry =", 1)[0], "requires an entry"),
    ],
)
def test_catalog_rejects_bad_rows(tmp_path, edit, error):
    source = "\n[[cases]]\n".join(
        (ROOT / "catalog.toml").read_text().split("\n[[cases]]\n", 2)[:2]
    )
    entry = tmp_path / "cases/execution/submission/exe_001_local_shell/case.py"
    entry.parent.mkdir(parents=True)
    entry.touch()
    catalog = tmp_path / "catalog.toml"
    catalog.write_text(edit(source))
    with pytest.raises(CatalogError, match=error):
        load_catalog(catalog)


def test_unimplemented_case_is_rejected(tmp_path, monkeypatch, capsys):
    case = load_catalog(ROOT / "catalog.toml")["DEF-001"]
    planned = replace(case, status="planned", entry=None)
    monkeypatch.setattr(runner, "load_catalog", lambda _: {planned.id: planned})
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "run.py",
            "--runs-dir",
            str(tmp_path),
            "run",
            planned.id,
            "--profile",
            "offline",
        ],
    )
    with pytest.raises(SystemExit) as exc:
        runner.main()
    assert exc.value.code == 2
    assert "not an executable case" in capsys.readouterr().err
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("transport", ("grpc", "http"))
def test_offline_rejects_transport_selection(tmp_path, transport):
    result = subprocess.run(
        [
            sys.executable,
            "-B",
            ROOT / "run.py",
            "--runs-dir",
            tmp_path,
            "run",
            "DEF-001",
            "--profile",
            "offline",
            "--transport",
            transport,
        ],
        text=True,
        capture_output=True,
        timeout=5,
    )
    assert result.returncode == 2
    assert "offline cases do not accept client or transport" in result.stderr
    assert not list(tmp_path.iterdir())


def test_offline_dispatch_never_creates_service(tmp_path, monkeypatch):
    def unexpected_service(*args):
        pytest.fail("offline execution created a service")

    monkeypatch.setattr(runner, "LocalService", unexpected_service)
    sample = tmp_path / "offline.py"
    sample.write_text(
        "def run(evidence):\n"
        '    (evidence.directory / "offline.txt").write_text("offline only")\n'
    )
    case = replace(load_catalog(ROOT / "catalog.toml")["DEF-001"], entry=sample)
    assert runner.execute(case, "offline", tmp_path / "runs") == 0
    report = read_report(tmp_path / "runs")
    assert report["result"] == "passed"
    assert "server" not in report


@pytest.mark.parametrize(
    "case_id", ("DEF-001", "DEF-002", "DEF-003", "PAR-001", "PAR-002")
)
def test_offline_case(tmp_path, monkeypatch, case_id):
    pytest.importorskip("takler")

    def unexpected_service(*args):
        pytest.fail("offline execution created a service")

    monkeypatch.setattr(runner, "LocalService", unexpected_service)
    case = load_catalog(ROOT / "catalog.toml")[case_id]
    assert case.kind == "offline" and case.status == "executable"
    assert runner.execute(case, "offline", tmp_path) == 0
    report = read_report(tmp_path)
    assert report["result"] == "passed" and report["checks"]
    assert "server" not in report and "cleanup" not in report


def test_wait_timeout():
    with pytest.raises(RunError, match="Timed out waiting for missing condition"):
        wait_for("missing condition", lambda: False, timeout=0.02)


def test_helper_cleanup_refuses_a_live_service(tmp_path, monkeypatch):
    pytest.importorskip("takler")
    from takler_test_suite.harness.recovery import cleanup_service_helpers

    case = load_catalog(ROOT / "catalog.toml")["RCV-003"]
    evidence = Evidence(tmp_path, case, "local")
    send = Mock()
    monkeypatch.setattr(subprocess, "run", send)
    with pytest.raises(RunError, match="server is still alive"):
        cleanup_service_helpers(evidence, os.getpid(), evidence.directory)
    send.assert_not_called()


def test_workflow_missing_orvix_blocks_before_server_start(tmp_path, monkeypatch):
    pytest.importorskip("takler")
    monkeypatch.delenv("SCENARIO_ORVIX_BIN", raising=False)
    case = load_catalog(ROOT / "catalog.toml")["EXE-003"]
    assert runner.execute(case, "local", tmp_path) == 1
    report = json.loads(next(tmp_path.glob("*/report.json")).read_text())
    assert report["result"] == "environment_blocked"
    assert "SCENARIO_ORVIX_BIN" in report["reason"]
    assert "server_history" not in report
    assert not list(tmp_path.glob("*/server*.log"))


def test_security_prepare_failure_does_not_start_service(tmp_path, monkeypatch):
    entry = tmp_path / "prepare_failure.py"
    entry.write_text(
        "from takler_test_suite.harness.runtime import RunError\n"
        "def prepare(evidence, service):\n"
        "    (evidence.directory / 'owned-key').touch()\n"
        "    raise RunError('fixture preparation failed')\n"
        "def cleanup(evidence, service):\n"
        "    (evidence.directory / 'owned-key').unlink()\n"
        "    evidence.report['key_removed'] = True\n"
        "def run(evidence, service):\n"
        "    raise AssertionError('case must not run')\n"
    )
    start = Mock(side_effect=AssertionError("must not start"))
    monkeypatch.setattr(LocalService, "start", start)
    case = replace(load_catalog(ROOT / "catalog.toml")["SEC-001"], entry=entry)
    assert runner.execute(case, "local", tmp_path / "runs") == 1
    start.assert_not_called()
    report = read_report(tmp_path / "runs")
    assert report["reason"] == "fixture preparation failed"
    assert report["key_removed"]
    assert not list((tmp_path / "runs").glob("*/owned-key"))
    assert "server" not in report


def test_missing_go_client_blocks_before_startup(tmp_path, monkeypatch):
    monkeypatch.setenv("SCENARIO_GO_CLIENT", str(tmp_path / "absent"))
    case = load_catalog(ROOT / "catalog.toml")["QRY-001"]
    assert runner.execute(case, "local", tmp_path / "runs", client="go") == 1
    report = read_report(tmp_path / "runs")
    assert report["result"] == "environment_blocked"
    assert "SCENARIO_GO_CLIENT" in report["reason"]
    assert "server" not in report


def test_offline_rejects_go_client(tmp_path):
    result = subprocess.run(
        [
            sys.executable,
            ROOT / "run.py",
            "--runs-dir",
            tmp_path,
            "run",
            "DEF-001",
            "--profile",
            "offline",
            "--client",
            "go",
        ],
        text=True,
        capture_output=True,
        timeout=5,
    )
    assert result.returncode == 2
    assert "offline cases do not accept client or transport" in result.stderr
    assert not list(tmp_path.iterdir())


def read_report(runs):
    (path,) = runs.glob("*/report.json")
    return json.loads(path.read_text())


def test_failed_startup_is_recorded(tmp_path, monkeypatch):
    for name in ("takler-server", "takler-client-py"):
        path = tmp_path / name
        path.write_text("#!/bin/sh\nexit 17\n")
        path.chmod(0o700)

    def service(evidence):
        instance = LocalService(evidence)
        instance.bin = tmp_path
        return instance

    monkeypatch.setattr(runner, "LocalService", service)
    case = load_catalog(ROOT / "catalog.toml")["EXE-001"]
    runs = tmp_path / "runs"
    assert runner.execute(case, "local", runs) == 1
    report = read_report(runs)
    assert report["result"] == "failed"
    assert report["reason"] == "Service exited during startup (17)"
    (record,) = runs.glob("*/service-1-lifecycle.json")
    startup = json.loads(record.read_text())
    assert startup["exited_before_ready"] and not startup["passed"]
    assert startup["errors"][0]["stage"] == "before_ready"
    assert report["cleanup"]["returncode"] == 17
    assert report["cleanup"]["port_free"]
    print(f"Startup failure: {report['reason']}, cleanup={report['cleanup']}")


def test_stop_escalates_only_the_owned_process(tmp_path, monkeypatch):
    case = load_catalog(ROOT / "catalog.toml")["EXE-001"]
    evidence = Evidence(tmp_path, case, "local")
    service = LocalService(evidence)
    process = Mock(pid=123, returncode=-9)
    process.poll.return_value = None
    process.wait.side_effect = [subprocess.TimeoutExpired("takler-server", 15), -9]
    service.process = process
    monkeypatch.setattr(service, "_listeners", lambda: [])
    with pytest.raises(RunError, match="did not shut down cleanly"):
        service.stop()
    process.terminate.assert_called_once_with()
    process.kill.assert_called_once_with()
    assert evidence.report["cleanup"]["forced"]
    assert service.process is None


needs_takler = pytest.mark.skipif(
    not (Path(sys.executable).parent / "takler-server").is_file(),
    reason="requires the Takler Python environment",
)


@needs_takler
@pytest.mark.parametrize("transport", ("grpc", "http"))
def test_restart_keeps_addresses_and_recovers_halted(tmp_path, transport):
    case = load_catalog(ROOT / "catalog.toml")["RCV-001"]
    evidence = Evidence(tmp_path, case, "local")
    evidence.report.update(client="python", transport=transport)
    service = LocalService(evidence)
    try:
        service.start()
        first_ports = list(service.ports)
        first_pid = service.process.pid
        service.stop()
        service.start()
        assert service.ports == first_ports and service.process.pid != first_pid
        value = json.loads(service.client("server-status").stdout)
        assert value["status"] == "halted" and value["halt_causes"] == ["recovery"]
        assert value["restore_summary"]["source"] == "primary"
    finally:
        service.stop()
    assert len(evidence.report["server_history"]) == 2
    assert len(evidence.report["cleanup_history"]) == 2
    assert all(
        item["exit_expected"] and item["port_free"]
        for item in evidence.report["cleanup_history"]
    )


@needs_takler
def test_expected_checkpoint_refusal_is_not_a_ready_service(tmp_path):
    case = load_catalog(ROOT / "catalog.toml")["RCV-002"]
    evidence = Evidence(tmp_path, case, "local")
    service = LocalService(evidence)
    service.checkpoint.write_bytes(b"invalid checkpoint")
    try:
        service.start(expect_rejection=True)
        assert service.process.returncode == 1 and not service._listeners()
    finally:
        service.stop()
    events = [
        json.loads(line)
        for line in (evidence.directory / "events.jsonl").read_text().splitlines()
    ]
    assert not any(event["kind"] == "server_ready" for event in events)
    assert any(event["kind"] == "server_rejected" for event in events)
    assert evidence.report["cleanup"]["exit_expected"]
    assert evidence.report["cleanup"]["expected_returncode"] == 1


@needs_takler
def test_client_error_stops_real_server(tmp_path):
    entry = tmp_path / "client_error.py"
    entry.write_text(
        'def run(evidence, service):\n    service.client("load", "missing.json")\n'
    )
    case = replace(load_catalog(ROOT / "catalog.toml")["EXE-001"], entry=entry)
    runs = tmp_path / "runs"
    assert runner.execute(case, "local", runs) == 1
    report = read_report(runs)
    assert report["result"] == "failed"
    assert report["reason"].startswith("Client load exited")
    assert report["cleanup"]["returncode"] == 0 and report["cleanup"]["port_free"]
    print(f"Real client failure: {report['reason']}, cleanup={report['cleanup']}")


@needs_takler
@pytest.mark.parametrize("direct", (False, True), ids=("runner", "case-script"))
def test_ctrl_c_stops_real_server(tmp_path, direct):
    if direct:
        entry = load_catalog(ROOT / "catalog.toml")["EXE-001"].entry
        argv = [sys.executable, "-I", "-B", entry, "--runs-dir", tmp_path]
    else:
        argv = [
            sys.executable,
            "-B",
            ROOT / "run.py",
            "--runs-dir",
            tmp_path,
            "run",
            "EXE-001",
            "--profile",
            "local",
        ]
    with subprocess.Popen(
        argv, start_new_session=True, stdout=subprocess.PIPE, text=True
    ) as process:
        try:

            def begun():
                files = list(tmp_path.glob("*/events.jsonl"))
                return (
                    files
                    and '"command": "begin", "returncode": 0' in files[0].read_text()
                )

            wait_for("real begin response", begun, timeout=15)
            process.send_signal(signal.SIGINT)
            output, _ = process.communicate(timeout=22)
            assert process.returncode == 130, output
        finally:
            if process.poll() is None:
                process.send_signal(signal.SIGINT)
                try:
                    process.wait(timeout=22)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=5)
                    raise

    report = read_report(tmp_path)
    assert report["result"] == "interrupted"
    assert report["cleanup"]["returncode"] == 0 and report["cleanup"]["port_free"]
    with pytest.raises(ProcessLookupError):
        os.kill(report["server"]["pid"], 0)
    print(f"Real Ctrl-C: runner exit=130, cleanup={report['cleanup']}")
