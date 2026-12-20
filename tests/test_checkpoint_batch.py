"""CAP-008 guard tests use an isolated sleeper instead of a service workload."""

import json

import pytest

from takler_test_suite.checkpoints import batch, safety, timings
from takler_test_suite.full_monitor import guard
from takler_test_suite.harness.handoff import process_identity
from takler_test_suite.recovery.controls import RULES


def sample(ns=10):
    return dict(
        ns=ns,
        available=RULES["min_available_bytes"],
        free=RULES["min_disk_free_bytes"],
        swap_growth=RULES["max_swap_growth_bytes"],
        rss=RULES["max_rss_bytes"],
        processes=[
            dict(
                pid=1,
                start_ticks=2,
                rss_bytes=1,
                peak=RULES["max_reader_rss_bytes"],
                reader=True,
            )
        ],
    )


@pytest.mark.parametrize(
    "reason", ["available", "free", "swap_growth", "rss", "reader", "gap", "clock"]
)
def test_budgets_are_inclusive_and_sampling_gaps_are_incomplete(reason):
    check = safety.Safety()
    check.check(sample())
    after = sample(10 + RULES["max_sample_gap_seconds"] * 10**9)
    if reason == "gap":
        after["ns"] += 1
    elif reason == "clock":
        after["ns"] = 10
    elif reason == "reader":
        after["processes"][0]["peak"] += 1
    else:
        after[reason] += -1 if reason in ("available", "free") else 1
    with pytest.raises(ValueError):
        check.check(after)


@pytest.mark.parametrize("problem", ["gap", "reader", "rss"])
def test_guard_stops_only_the_owned_trial_and_keeps_failure(
    tmp_path, monkeypatch, problem
):
    program = tmp_path / "app"
    program.mkdir()
    (program / "run.py").write_text("import time\ntime.sleep(30)\n")
    monkeypatch.setattr(guard, "ROOT", program)
    monkeypatch.setitem(guard.LIMITS, "sample_seconds", 0.03)
    root = tmp_path / "trial"
    watcher = safety.Safety()

    def inject(row):
        if row["index"] > 0:
            if problem == "gap":
                row["ns"] += 4_000_000_000
            elif problem == "reader":
                row["processes"][0].update(
                    reader=True, peak=RULES["max_reader_rss_bytes"] + 1
                )
            else:
                row["rss"] = RULES["max_rss_bytes"] + 1
        watcher.check(row)

    with (tmp_path / "console").open("w") as output, pytest.raises(ValueError):
        guard.launch(
            root,
            {},
            case="CAP-008",
            timeout=6,
            observe=inject,
            cleanup_seconds=3,
            output=output,
        )
    assert watcher.cleanup() == 1
    first, bad, failure = map(
        json.loads, (root / "resources.jsonl").read_text().splitlines()
    )
    assert bad["index"] == 1 and failure["stopped"] == "ValueError"
    assert failure["reason"] in (
        "RSS ceiling",
        "reader memory ceiling",
        "resource sampling gap",
    )
    proc = first["processes"][0]
    assert process_identity(proc["pid"]) != proc["start_ticks"]
    assert not (root / "resources-end.json").exists()


def test_sampling_receipts_require_each_participant_and_release():
    row = sample()
    end = dict(end=dict(ns=11), cleared=1)
    readers = dict(processes={"python-1": dict(pid=1)})
    assert safety.verify([row], readers, end)["processes"] == 1
    with pytest.raises(ValueError):
        safety.verify([row], readers, dict(end, cleared=0))
    with pytest.raises(ValueError):
        safety.verify([row], dict(processes={}), end)
    with pytest.raises(ValueError):
        safety.verify([row], readers, dict(end, end=dict(ns=10 + 4 * 10**9)))


def test_frozen_limits_and_individual_calibration_are_disjoint():
    pilot = batch.schedule(calibrate="P08")
    assert pilot["scope"] == "calibration" and len(pilot["trials"]) == 1
    assert pilot["trials"][0]["warmup"]
    batch.validate(pilot, [], partial=True)
    with pytest.raises(ValueError):
        batch.validate(pilot, [])
    with pytest.raises(ValueError):
        batch.schedule([2, "P08"], "P08")
    spec = batch.schedule()
    assert spec["budget"]["max_sample_gap_seconds"] == 3 and len(spec["trials"]) == 40
    spec["budget"]["max_sample_gap_seconds"] = 4
    with pytest.raises(ValueError):
        batch.validate(spec, [], partial=True)


def test_interprocess_timing_uses_wall_only_and_omits_private_fields():
    p = dict(
        stage="request",
        pid=3,
        tid=4,
        raw_ns=500,
        process_cpu_ns=0,
        thread_cpu_ns=0,
        input_blocks=1,
        output_blocks=0,
        path="not public",
    )
    q = dict(p, stage="pack", tid=5, raw_ns=600, thread_cpu_ns=120, process_cpu_ns=200)
    r = dict(q, stage="unpack", pid=4, raw_ns=1000, process_cpu_ns=10)
    points = list(timings.cuts([p, q, r], ["request", "pack", "unpack"]))
    assert "not public" not in json.dumps(points)
    assert points[1]["thread_cpu_ms"] is None and points[1]["process_cpu_ms"] == 0.0002
    assert (
        points[2]["worker"]
        and points[2]["process_cpu_ms"] is None
        and points[2]["wall_ms"] == 0.0004
    )
    with pytest.raises(ValueError):
        list(timings.cuts([p, dict(q, stage="secret")], ["request", "pack"]))


def test_changed_candidate_stops_before_the_next_trial(tmp_path, monkeypatch):
    spec = batch.schedule(calibrate="P08")
    item = spec["trials"][0]
    manifest = dict(spec=spec, environment={"source": "frozen"}, memory={})
    results = iter([manifest["environment"], {"source": "changed"}])
    monkeypatch.setattr(batch, "candidate", lambda _: next(results))

    def launch(directory, env, **kwargs):
        assert env == {"SCENARIO_CHECKPOINT": "P08"}
        assert kwargs["timeout"] == spec["budget"]["trial_seconds"]
        assert kwargs["cleanup_seconds"] == spec["budget"]["cleanup_seconds"]
        directory.mkdir()
        return 0

    monkeypatch.setattr(batch.guard, "launch", launch)
    with pytest.raises(ValueError, match="changed candidate"):
        batch.launch(tmp_path, item, manifest)
    assert batch.read(tmp_path, "stopped")["item"] == item
    assert batch.read(batch.group(tmp_path, item), "exit")["code"] == 0
    with pytest.raises(ValueError, match="interrupted batch"):
        batch.execute(tmp_path, resume=True)


def test_resume_requires_an_unmodified_contiguous_prefix(tmp_path, monkeypatch):
    spec = batch.schedule()
    item = spec["trials"][0]
    env = dict(source="frozen")
    batch.persist(
        tmp_path / "batch.json", dict(spec=spec, environment=env, origin=None)
    )
    row = dict(
        item=item,
        run="cap-008-abcdefgh",
        environment=batch.fingerprint(env),
        begin=10,
        end=15,
    )
    d = batch.group(tmp_path, item)
    d.mkdir()
    batch.persist(d / "verdict.json", row)
    batch.persist(tmp_path / "summary.json", [row])
    monkeypatch.setattr(batch, "assess", lambda *args: (row, None))
    _, rows, _ = batch.replay(tmp_path, resume=True)
    assert rows == [row]
    stray = batch.group(tmp_path, spec["trials"][2])
    stray.mkdir()
    with pytest.raises(ValueError, match="inconsistent directories"):
        batch.replay(tmp_path, resume=True)
    stray.rmdir()
    row["end"] += 1
    with pytest.raises(ValueError, match="changed verdict"):
        batch.replay(tmp_path, resume=True)


def test_repeated_and_full_trials_cannot_be_substituted_for_each_other():
    repeat = batch.schedule([3, "P10"])
    assert len(repeat["trials"]) == 6
    batch.validate(repeat, [], partial=True)
    repeat["trials"] = batch.schedule()["trials"]
    with pytest.raises(ValueError, match="changed workload"):
        batch.validate(repeat, [], partial=True)
