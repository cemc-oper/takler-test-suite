from pathlib import Path
from types import SimpleNamespace

import pytest

from takler_test_suite.harness.runtime import RunError

from takler_test_suite.recovery import compatibility as pair
from takler_test_suite.recovery.review_versions import EXPECTED


def test_s4_and_s5_matrix_retains_their_own_clients(monkeypatch, tmp_path):
    installed = tmp_path / "current"
    frozen = tmp_path / "archive"
    for key in ("CLIENT", "PROBE", "MONITOR"):
        monkeypatch.setenv("SCENARIO_GO_" + key, str(installed / key))
    tools = pair.versions(frozen, installed / "bin/python")
    assert len(pair.CELLS) == 16
    assert set(EXPECTED.values()) == {"unsupported", "legacy", "approved", "blocked"}
    for cell in pair.CELLS.values():
        assert (cell.server, cell.client) in EXPECTED
        assert tools["old"]["python"] == frozen / "env/bin/python"
        assert tools["new"]["python"] == installed / "bin/python"
        for name, path in tools[cell.client].items():
            assert name in {"python", "cli", "probe", "monitor"}
            assert Path(path).is_relative_to(
                frozen if cell.client == "old" else installed
            )


@pytest.mark.parametrize("damage", ["command", "status", "code"])
def test_unsupported_never_allows_a_workaround(monkeypatch, damage):
    result = []
    calls = []
    srv = SimpleNamespace(evidence=None)
    task = SimpleNamespace(generation="one", attempt="two")
    monkeypatch.setattr(pair, "audit", lambda _: result)
    monkeypatch.setattr(
        pair, "status", lambda *args: bool(calls) if damage == "status" else "held"
    )

    def request(s, name, *, expected, **payload):
        assert s is srv and expected == 13
        calls.append(name)
        if damage == "command":
            result.append({"command": "requeue"})
        return {"code": "not_recovering" if damage == "code" else "unsupported"}

    monkeypatch.setattr(pair, "call", request)

    with pytest.raises(RunError):
        pair.unsupported(srv, task)


def test_installation_pairs_match_their_monitor_and_recovery_support():
    s4 = dict(monitor=True, api=9, distribution="0.1.4")
    s5 = dict(monitor=True, api=10, distribution="0.1.5", recovery=True)
    assert pair.monitor_pair(s4) and pair.monitor_pair(s5)
    for bad in [
        dict(s4, recovery=True),
        dict(s5, recovery=False),
        dict(s5, distribution="0.1.4"),
        dict(s5, monitor=False),
        dict(s5, api=11),
    ]:
        assert not pair.monitor_pair(bad)


@pytest.mark.parametrize("key", ["monitor", "probe", "cli"])
def test_reused_or_replaced_binary_is_not_an_old_control(key):
    ref = pair.REFERENCE["sha256"]
    builds = {
        "old": dict(
            monitor=True,
            recovery=False,
            api=9,
            distribution="0.1.4",
            service=ref["service"],
            native=ref["native"],
            client=ref["client"],
            binaries={
                k: {"sha256": ref[v]}
                for k, v in dict(cli="go", monitor="monitor", probe="query").items()
            },
        ),
        "new": dict(
            monitor=True,
            recovery=True,
            api=10,
            distribution="0.1.5",
            binaries={k: {"sha256": "f" * 64} for k in ("cli", "probe", "monitor")},
        ),
    }
    pair.verify_builds(builds)
    old = builds["old"]["binaries"][key]
    builds["new"]["binaries"][key] = old
    with pytest.raises(RunError, match="control binary"):
        pair.verify_builds(builds)
    old["sha256"] = "e" * 64
    with pytest.raises(RunError, match="control binary"):
        pair.verify_builds(builds)


@pytest.mark.parametrize("damage", ["inverted", "unverified", "forced", "port"])
def test_handoffs_need_ordered_and_verified_process_exit(damage):
    from takler_test_suite.recovery.review_versions import closed

    events = [
        dict(kind="server_start", pid=11),
        dict(
            kind="server_stop",
            pid=11,
            returncode=0,
            port_free=True,
            cleanup_verified=True,
            forced=False,
        ),
        dict(kind="server_start", pid=12),
        dict(
            kind="server_stop",
            pid=12,
            returncode=0,
            port_free=True,
            cleanup_verified=True,
            forced=False,
        ),
    ]
    closed(events, 2)
    if damage == "inverted":
        events[1], events[2] = events[2], events[1]
    else:
        events[1].update(
            {
                "unverified": {"cleanup_verified": False},
                "forced": {"forced": True},
                "port": {"port_free": False},
            }[damage]
        )
    with pytest.raises(ValueError, match="cleanup"):
        closed(events, 2)


def test_combined_receiver_pair_requires_both_api_numbers():
    from takler_test_suite.harness.pairing import paired_runtime

    info = dict(
        monitor=True, recovery=True, distribution="0.1.6", api=10, summary_api=1
    )
    assert pair.monitor_pair(info)
    assert paired_runtime(10, "0.1.6", 1)
    assert not paired_runtime(10, "0.1.6")
    for change in (
        dict(distribution="0.1.5"),
        dict(distribution="0.1.7"),
        dict(api=10.0),
        dict(recovery=1),
        dict(summary_api=True),
        dict(summary_api=2),
        dict(summary_api=None),
    ):
        assert not pair.monitor_pair(info | change)


def test_incomplete_combined_receiver_is_not_an_installed_release(monkeypatch):
    from takler_test_suite.harness import pairing
    import takler_core_native as native

    assert pairing.installed_release() == pairing.RELEASES["0.1.6"]
    monkeypatch.setattr(native.summary, "Kernel", None)
    with pytest.raises(ValueError, match="Missing summary"):
        pairing.installed_release()
