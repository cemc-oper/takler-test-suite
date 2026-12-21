from contextlib import closing
from copy import deepcopy
import json
from types import SimpleNamespace

import pytest

from takler_test_suite.harness.handoff import boot
from takler_test_suite.harness.runtime import EnvironmentBlocked, RunError
from takler_test_suite.recovery import transfer as gate
from takler_test_suite.recovery.inputs import Source
from takler_test_suite.recovery.receipts import Journal
from takler_test_suite.recovery.review_handoff import (
    verify_gates,
    verify_window,
    verify_restore,
)


def test_bidirectional_rows_and_one_continuation():
    cases = gate.cases()
    assert len(cases) == 15
    assert [q.name for q in cases] == [f"H{i:02d}" for i in range(1, 17) if i != 14]
    assert [q.expected for q in cases] == (
        ["eligible"] * 3 + ["protected_only"] * 3 + ["eligible"] * 3 + ["blocked"] * 6
    )
    assert all((q.source, q.target) in ((9, 10), (10, 9)) for q in cases)
    assert [q.variant for q in cases[:12]] == [
        "primary",
        "only_backup",
        "bad_primary",
    ] * 4
    assert [q.name for q in cases if q.cancel] == ["H13"]
    assert [q.name for q in cases if q.failure] == ["H15", "H16"]


@pytest.fixture
def case(tmp_path, monkeypatch):
    name = "H01"
    root = tmp_path / name
    root.mkdir(mode=0o700)
    directory = root / "executor"
    directory.mkdir(mode=0o700)
    entries = []

    def mark(event, **fields):
        entries.append(dict(kind=event, boot_ns=boot(), **fields))

    release = {k: dict(api=api) for k, api in (("old", 9), ("new", 10))}
    service = SimpleNamespace(
        process=None, _listeners=lambda: [], generation=1, pair=release, installed={}
    )
    journal = Journal(
        root / "receipts", scope=tmp_path.name + "/" + name, submitter="local"
    )
    journal.snapshot(fenced=True)
    with closing(Source(root, 9111)) as seed:
        seed.save()
    monkeypatch.setattr(gate, "identify", lambda installed: release)
    return SimpleNamespace(
        root=root,
        settings=dict(
            scope=journal.scope,
            submitter=journal.submitter,
            receipt_file=str(journal.path),
        ),
        directory=directory,
        mark=mark,
        journal=journal,
        service=service,
        entries=entries,
    )


@pytest.mark.parametrize("variant", ["primary", "bad_primary", "only_backup"])
def test_check_is_read_only_and_binds_its_original_inputs(case, variant):
    path = gate.clone(case.root / "source.check", case.root / "proposal", variant)
    before = gate.sealed(path.parent)
    result = gate.prepare_pair(case, 9, path, "forward", "eligible")
    assert gate.sealed(path.parent) == before
    assert result.selected == ("primary" if variant == "primary" else "backup")
    assert not (path.parent / "state.check.ops").exists()
    assert len(verify_gates(case.root, case.entries, case.service.pair)) == 1
    for key in ("files", "receipts", "expected", "revision", "target", "time"):
        entries = deepcopy(case.entries)
        if key == "files":
            entries[1]["files"] = before
        elif key == "receipts":
            entries[2]["receipts"] = entries[0]["receipts"]
        elif key == "expected":
            entries[-2]["expected"] = entries[0]["expected"]
        elif key == "revision":
            entries[-1]["result"]["revision"] = "0" * 64
        elif key == "target":
            entries[-1]["result"]["target_api"] = 9
        else:
            entries[0]["boot_ns"] -= 301 * 10**9
        with pytest.raises(RunError):
            verify_gates(case.root, entries, case.service.pair)


def test_deny_a_live_writer_and_an_unverified_last_save(case):
    path = gate.clone(case.root / "source.check", case.root / "proposal")
    case.service.process = object()
    with pytest.raises(RunError, match="Submitter"):
        gate.prepare_pair(case, 9, path, "forward", "eligible")
    case.service.process = None
    result = gate.prepare_pair(case, 9, path, "forward", "blocked", final=False)
    assert result.blockers == ("final_save_unknown",)
    assert len(verify_gates(case.root, case.entries, case.service.pair)) == 1
    assert not (case.root / "target").exists()


@pytest.mark.parametrize(("client", "transport"), [("go", "grpc"), ("python", "http")])
def test_handoff_blocks_unpaired_clients(client, transport):
    with pytest.raises(EnvironmentBlocked, match="Python/gRPC"):
        gate.prepare(None, SimpleNamespace(client_kind=client, transport=transport))


def allow_host(monkeypatch):
    monkeypatch.setattr(gate.sys, "platform", "linux")
    monkeypatch.setattr(gate.os, "geteuid", lambda: 1000, raising=False)
    monkeypatch.setattr(
        gate, "pidfd_open", lambda pid: gate.os.open(gate.os.devnull, gate.os.O_RDONLY)
    )


@pytest.mark.parametrize("error", [OSError, AttributeError])
def test_handoff_requires_a_working_pidfd(monkeypatch, error):
    allow_host(monkeypatch)

    def denied(pid):
        assert pid == gate.os.getpid()
        raise error()

    monkeypatch.setattr(gate, "pidfd_open", denied)
    with pytest.raises(EnvironmentBlocked, match="pidfds"):
        gate.prepare(None, SimpleNamespace(client_kind="go", transport="http"))


@pytest.mark.parametrize("key", ["SCENARIO_RECOVERY", "SCENARIO_CANCEL"])
def test_handoff_does_not_accept_another_selection(monkeypatch, key):
    allow_host(monkeypatch)
    monkeypatch.setenv(key, "all")
    with pytest.raises(EnvironmentBlocked, match="Unset"):
        gate.prepare(None, SimpleNamespace(client_kind="python", transport="grpc"))


def test_handoff_has_no_implicit_old_installation(monkeypatch):
    allow_host(monkeypatch)
    for name in ("SCENARIO_RECOVERY", "SCENARIO_CANCEL", "SCENARIO_S4_DIR"):
        monkeypatch.delenv(name, raising=False)
    with pytest.raises(EnvironmentBlocked, match="SCENARIO_S4_DIR"):
        gate.prepare(None, SimpleNamespace(client_kind="python", transport="grpc"))


@pytest.mark.parametrize(
    ("stopped", "launched"), [(10, 14), (11, 17), (12, 17), (10, 13)]
)
def test_review_requires_each_check_and_verdict_to_precede_the_next_start(
    stopped, launched
):
    records = [
        dict(kind="inspection", boot_ns=11),
        dict(kind="inspection", boot_ns=12),
        dict(kind="gate", boot_ns=14, generation=2),
    ]
    verify_window(records, 2, dict(boot_ns=10), 15)
    with pytest.raises(RunError, match="stopped interval"):
        verify_window(records, 2, dict(boot_ns=stopped), launched)


@pytest.mark.parametrize("selected", ["primary", "backup"])
def test_review_pins_target_status_to_the_checked_generation(case, selected):
    name = "state.check" if selected == "primary" else "state.check.b"
    folder = case.root / "proposal"
    folder.mkdir()
    data = dict(
        format_version=3,
        saved_at="2026-12-20T00:00:00Z",
        source_address=dict(host="127.0.0.1", port="9111"),
    )
    (folder / name).write_text(json.dumps(data))
    item = dict(
        slot=folder.name, result=dict(status="eligible", selected=selected, in_flight=1)
    )
    status = dict(
        restore_summary=dict(
            source=selected, saved_at=data["saved_at"], in_flight_count=1
        )
    )
    verify_restore(case.root, item, status, 9111)
    for field, bad in dict(source="other", saved_at="older", in_flight_count=2).items():
        corrupt = deepcopy(status)
        corrupt["restore_summary"][field] = bad
        with pytest.raises(RunError, match="checkpoint"):
            verify_restore(case.root, item, corrupt, 9111)
    with pytest.raises(RunError, match="checkpoint"):
        verify_restore(case.root, item, status, 9112)
