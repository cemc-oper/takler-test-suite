from hashlib import sha256
import json
from zipfile import ZipFile

import pytest

from takler_test_suite.harness.capacity_release import CapacityRelease
from takler_test_suite.harness.installed_windows import operation_ledger, result
from takler_test_suite.replay.driver import Operation
from takler_test_suite.replay.ledger import Ledger


def dump(path, data):
    path.write_text(json.dumps(data))
    return sha256(path.read_bytes()).hexdigest()


def bundle(path):
    def package(name, filename, value):
        wheel = path / (name + ".whl")
        with ZipFile(wheel, "w") as out:
            out.writestr(f"{name}/{filename}", value)
        return dict(wheel=wheel.name, sha256=sha256(wheel.read_bytes()).hexdigest())

    return dict(
        format=2,
        commit="a" * 40,
        target=dict(python="3.14"),
        packages=dict(
            takler=dict(**package("takler", "__init__.py", b"main"), version="build"),
            takler_core_native=dict(
                **package("takler_core_native", "takler_core_native.test.so", b"code"),
                version="0.1.6",
                service_api=10,
                summary_api=1,
                library="lib/takler_core_native/takler_core_native.test.so",
                library_sha256=sha256(b"code").hexdigest(),
            ),
        ),
    )


@pytest.fixture
def release(tmp_path):
    path = tmp_path / "manifest.json"
    return CapacityRelease.load(path, dump(path, bundle(tmp_path)), "b" * 40, "c" * 64)


@pytest.mark.parametrize(
    "problem", ["checksum", "missing", "content", "library", "api", "version"]
)
def test_wrong_release_fails_even_before_reading_runs(tmp_path, problem):
    pin = tmp_path / "manifest.json"
    data = bundle(tmp_path)
    core = data["packages"]["takler_core_native"]
    if problem == "missing":
        del data["packages"]["takler"]
    elif problem == "content":
        (tmp_path / "takler.whl").write_bytes(b"other")
    elif problem == "library":
        core["library_sha256"] = "0" * 64
    elif problem == "api":
        core["summary_api"] = True
    elif problem == "version":
        core["version"] = "0.1.5"
    digest = dump(pin, data)
    with pytest.raises(ValueError):
        CapacityRelease.load(
            pin, "0" * 64 if problem == "checksum" else digest, "a" * 40, "b" * 64
        )


def test_environment_is_bound_to_both_independent_inputs(release):
    env = dict(
        suite=dict(commit=release.suite, dirty=False),
        lock_sha256=release.lock,
        clock="CLOCK_MONOTONIC_RAW",
        python="3.14.3",
        takler=dict(
            commit=release.service, dirty=False, manifest_sha256=release.manifest
        ),
        native_sha256=release.binary,
        service_api=10,
        takler_sha256=release.source,
        versions={"takler": "build", "takler-core-native": "0.1.6"},
    )
    release.check(env)
    for key in ("native_sha256", "takler_sha256", "clock", "lock_sha256"):
        with pytest.raises(ValueError):
            release.check(dict(env, **{key: "other"}))
    for key in ("takler", "suite"):
        with pytest.raises(ValueError):
            release.check(dict(env, **{key: dict(env[key], dirty=True)}))


@pytest.mark.parametrize(
    "change",
    [
        dict(native_sha256="other"),
        dict(ready=None, exited_before_ready=True),
        dict(returncode=-11, signal=11),
        dict(signal=11),
        dict(forced=True),
        dict(libraries=["/wrong/takler_core_native.test.so"]),
        dict(ready=dict(boot_ns=4)),
        dict(cleanup_verified=False),
        dict(program="other"),
    ],
)
def test_actual_peer_takes_precedence_over_a_pass_flag(tmp_path, release, change):
    dump(
        tmp_path / "report.json",
        dict(run_id=tmp_path.name, server=dict(pid=1), cleanup=dict(pid=1)),
    )
    dump(tmp_path / "replay-cleanup.json", dict(pid=2))
    event = dict(
        ticks=10,
        start=dict(boot_ns=1),
        ready=dict(boot_ns=2),
        exit=dict(boot_ns=3),
        exited_before_ready=False,
        expected_refusal=False,
        passed=True,
        errors=[],
        native_sha256=release.binary,
        libraries=["/env/" + release.library],
        returncode=0,
        expected=0,
        signal=None,
        forced=False,
        process_gone=True,
        port_free=True,
        cleanup_verified=True,
        executable="/python",
    )
    dump(
        tmp_path / "service-1-lifecycle.json",
        dict(event, role="server", pid=1, program="/env/bin/takler-server"),
    )
    peer = dict(event, role="replay", pid=2, program="takler_test_suite.schedule.peer")
    path = tmp_path / "replay-lifecycle.json"
    dump(path, peer)
    seen = set()
    assert release.processes(tmp_path, "schedule.peer", seen) == 2
    with pytest.raises(ValueError):
        release.processes(tmp_path, "schedule.peer", seen)
    dump(path, dict(peer, **change))
    with pytest.raises(ValueError):
        release.processes(tmp_path, "schedule.peer", set())


def test_counters_keep_unsuccessful_trials_and_warmups_separate():
    rows = [
        dict(run=str(i), round=i, warmup=i == 0, passed=i != 2, received=10 + i)
        for i in range(4)
    ]
    stats = result(rows, 1, 3, ("received",))
    assert stats["totals"] == dict(
        warmup=dict(trials=1, passed=1, received=10),
        formal=dict(trials=3, passed=2, received=36),
    )
    for bad in (
        rows[1:],
        rows[1:] + [rows[1]],
        [dict(rows[0], warmup=False), *rows[1:]],
    ):
        with pytest.raises(ValueError):
            result(bad, 1, 3, ("received",))


def test_changed_replay_row_cannot_borrow_another_channel_or_latency():
    steps = [Operation("command", 1, None, "ping")]
    ledger = Ledger(steps, 0)
    ledger.rows["command"].update(
        sent=1, finished=2, receipt=dict(flag=0), outcome="ok"
    )
    raw = ledger.export()
    assert operation_ledger(raw, steps).summary() == raw["summary"]
    for change in (
        dict(channel="child"),
        dict(finished=3),
        dict(outcome="timeout"),
        dict(receipt=dict(flag=1)),
    ):
        with pytest.raises(ValueError):
            operation_ledger(
                dict(raw, operations=[dict(raw["operations"][0], **change)]), steps
            )
