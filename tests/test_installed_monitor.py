import json
from pathlib import Path

import pytest

from takler_test_suite.harness import installed_monitor as audit
from takler_test_suite.harness import installed_readers as observer
from takler_test_suite.schedule.plan import fingerprint


def dump(file, value):
    file.write_text(json.dumps(value))


MACHINE = dict(
    executable="/usr/bin/python3.14",
    native_path="/env/lib/python3.14/site-packages/takler_core_native/core.so",
    go_monitor=dict(path="/go/probe"),
)
CLIENT = dict(
    folder="01-r0-M02",
    role="python",
    pid=20,
    ticks=500,
    ns=6,
    exe=MACHINE["executable"],
    argv0="/env/bin/python",
    libraries=[],
)
PROCESS = dict(pid=20, launch=5, close=dict(ns=7))


@pytest.mark.parametrize(
    "change",
    [
        dict(role="go"),
        dict(pid=21),
        dict(ticks=501),
        dict(ns=8),
        dict(argv0="/other/bin/python"),
        dict(exe="/other/python"),
        dict(libraries=["/tmp/takler_summary_kernel.so"]),
    ],
)
def test_separate_client_observation_has_to_match_driver_and_host(change):
    def check(data, seen):
        audit.bind_client(data, PROCESS, "python-1", MACHINE, {(20, 500)}, seen)

    seen = set()
    check(CLIENT, seen)
    with pytest.raises(ValueError):
        check(CLIENT, seen)
    with pytest.raises(ValueError):
        check(dict(CLIENT, **change), set())


@pytest.mark.parametrize("role", ["go", "tui"])
def test_armed_go_must_have_executed_the_binary_and_tui_uses_the_pane_pid(role):
    data = dict(CLIENT, role=role)
    if role == "go":
        with pytest.raises(ValueError):
            audit.bind_client(data, PROCESS, "go-1", MACHINE, {(20, 500)}, set())
        data.update(argv0="/go/probe", exe="/go/probe")
    audit.bind_client(
        data, dict(PROCESS, launcher=11), role + "-1", MACHINE, {(20, 500)}, set()
    )


def test_sampling_does_not_duplicate_a_client_or_reuse_a_partial_record(
    tmp_path, monkeypatch
):
    path = tmp_path / "resources.jsonl"
    output = tmp_path / "observed.jsonl"
    proc = dict(pid=20, start_ticks=500)
    go = Path("/go/probe")

    def observe(p, binary):
        assert p == proc and binary == go
        return {k: v for k, v in CLIENT.items() if k != "folder"}

    monkeypatch.setattr(observer, "observe", observe)
    seen = set()
    with output.open("x") as stream:
        path.write_text('{"process')
        observer.record(path, go, seen, stream)
        dump(path, dict(processes=[proc]))
        observer.record(path, go, seen, stream)
        observer.record(path, go, seen, stream)
    result = audit.clients(output)
    assert result == {(tmp_path.name, 20): dict(CLIENT, folder=tmp_path.name)}
    output.write_text(output.read_text() * 2)
    with pytest.raises(ValueError):
        audit.clients(output)


def test_repeat_cannot_replace_main_or_change_candidate():
    env = dict(MACHINE, suite_sha256="a")
    spec = dict(scope="formal", repeat=None)
    ref = dict(plans={"8": fingerprint(spec)}, candidate=env)
    main = dict(spec=spec, environment=env, origin=None)
    child = dict(
        spec=dict(scope="repeat", repeat=[3, "P04"]),
        environment=env,
        origin=fingerprint(main),
    )
    audit.check_matrix(main, ref, True, None)
    audit.check_matrix(child, ref, True, main)
    with pytest.raises(ValueError):
        audit.check_matrix(child, ref, True, None)
    for bad in [dict(origin="wrong"), dict(environment=dict(env, suite_sha256="new"))]:
        with pytest.raises(ValueError):
            audit.check_matrix(dict(child, **bad), ref, True, main)


def test_repeat_eligibility_uses_only_formal_pressure_in_the_half_open_interval():
    def row(key, number, cause, start=0, end=1):
        mark = dict(start_ms=start, end_ms=end, flags=[cause])
        return dict(
            item=dict(id=key, round=number, warmup=not number),
            result=dict(activity=dict(marked=[mark])),
        )

    rows = [
        row("P04", 0, "cpu"),
        row("P10", 1, "wall"),
        row("P03", 2, "memory", end=0),
        row("P05", 2, "gap", 60000, 60001),
        row("P01", 3, "cpu", -2, 1),
        row("P04", 3, "io"),
        row("P10", 3, "gap", 59999, 60001),
    ]
    assert audit.blocks(rows) == {(3, "P04"), (3, "P08")}


@pytest.mark.parametrize(
    "problem",
    [
        "lost",
        "unknown",
        "backup",
        "swapped",
        "resumed",
        "validation",
        "reuse",
        "override",
    ],
)
def test_checkpoint_origins_validation_and_recovery_are_separate(tmp_path, problem):
    events = []
    files = {}
    for i, key in enumerate(("backup", "primary"), 1):
        events.append(
            dict(
                sequence=i,
                stage="validated",
                validation="python",
                validated_rows=112643,
                reused_rows=0,
            )
        )
        dump(
            tmp_path / f"readback-{key}.json",
            dict(
                sequence=i,
                held=True,
                source=key,
                nodes=112643,
                start=1,
                restored=2,
                loaded=3,
                end=4,
            ),
        )
        missed = int(key == "backup")
        files[key] = dict(
            confirmed=2352,
            covered=2352 - missed,
            uncovered=missed,
            missing=[1] * missed,
            unknown_replies=0,
            unknown_coverage=0,
            unsent=0,
            rejected=0,
        )
    event_file = tmp_path / "checkpoint.json"
    dump(event_file, dict(trace=dict(events=events)))
    stats = dict(readback=dict(primary={}, backup={}), coverage=dict(files=files))
    assert audit.default_writes(tmp_path, dict(offset=1), stats) == dict(
        primary=1,
        backup=1,
        primary_covered=2352,
        backup_covered=2351,
        backup_uncovered=1,
    )
    if problem == "lost":
        files["primary"].update(covered=2351, uncovered=1, missing=[1])
    elif problem == "unknown":
        files["backup"]["unknown_coverage"] = 1
    elif problem == "backup":
        del stats["readback"]["backup"]
    elif problem in ("swapped", "resumed"):
        path = tmp_path / "readback-backup.json"
        value = json.loads(path.read_bytes())
        value.update(
            dict(source="primary") if problem == "swapped" else dict(held=False)
        )
        dump(path, value)
    elif problem == "override":
        dump(tmp_path / "validation.json", {"policy": "python"})
    elif problem == "validation":
        events[0]["validation"] = "reuse"
    else:
        events[1]["reused_rows"] = 1
    dump(event_file, dict(trace=dict(events=events)))
    with pytest.raises(ValueError):
        audit.default_writes(tmp_path, dict(offset=1), stats)


@pytest.mark.parametrize("failed", ["pid", "command", "exited", None])
def test_reader_sampler_checks_exec_and_epoch_without_collecting_secrets(
    tmp_path, monkeypatch, failed
):
    base = tmp_path / "35"
    base.mkdir()
    binary = tmp_path / "python"
    binary.touch()
    (base / "exe").symlink_to(binary)
    kind = b"start_go" if failed == "command" else b"python_probe"
    args = [
        bytes(binary),
        b"-B",
        b"-m",
        b"takler_test_suite.full_monitor." + kind,
        b"--directory",
        b"private-name",
    ]
    (base / "cmdline").write_bytes(b"\0".join(args) + b"\0")
    (base / "maps").write_text(
        "ignored /lib/a.so\nmapped /env/takler_core_native.abi.so\n"
    )
    epoch = iter([1 if failed == "pid" else 40, None if failed == "exited" else 40])
    monkeypatch.setattr(
        observer, "Path", lambda name: tmp_path if name == "/proc" else Path(name)
    )
    monkeypatch.setattr(observer, "process_identity", lambda pid: next(epoch))
    item = observer.observe(dict(pid=35, start_ticks=40), tmp_path / "go")
    if failed:
        assert item is None
    else:
        assert item["role"] == "python"
        assert item["libraries"] == ["/env/takler_core_native.abi.so"]
        assert "private-name" not in json.dumps(item)


def test_bad_pre_run_snapshot_fails_without_opening_any_batch(tmp_path):
    ref = tmp_path / "ref.json"
    dump(ref, {"candidate": MACHINE})
    with pytest.raises(ValueError, match="reference digest"):
        audit.load_reference(ref, "0" * 64, tmp_path / "nonexistent.json")
