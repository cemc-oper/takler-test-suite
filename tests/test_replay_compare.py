import csv
from io import StringIO

import pytest

from takler_test_suite.replay import compare


def save(path, rows):
    with path.open("w", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=rows[0].keys())
        writer.writeheader()
        writer.writerows(rows)


def exports(root, slow=False, modify=None):
    root.mkdir()
    trials = []
    latency = []
    for window, variant, names in (
        ("post-flash", "base", ["child", "ping"]),
        ("post-flash", "requeue", ["child", "ping", "requeue"]),
        ("eps-force", "base", ["force"]),
    ):
        for i in range(4):
            data = dict(
                run=f"cap-005-{root.name}_{len(trials)}",
                backend="StdlibBackend",
                level="INFO",
                window=window,
                variant=variant,
                round=i,
                warmup=i == 0,
            )
            delayed = slow and variant == "requeue"
            failed = slow and window == "eps-force"
            trial = dict.fromkeys(compare.TRIAL_METRICS, "")
            trial.update(
                **data,
                result="failed" if failed else "passed",
                performance="unverified" if failed else "missed" if delayed else "met",
                timeout_set=1 if failed else 0,
                drain_s=0.1 if slow else 0.3,
            )
            trials.append(trial)
            for name in ["local_write", *names]:
                sample = dict.fromkeys(compare.CHANNEL_METRICS, "")
                sample.update(dict.fromkeys(compare.OUTCOMES, 0))
                lost = int(failed and name == "force")
                sample.update(
                    **data,
                    channel=name,
                    planned=2,
                    sent=2,
                    ok=2 - lost,
                    timeout=lost,
                    total_ms_n=2,
                    total_ms_p50=10,
                    total_ms_p95=500.001 if delayed and name == "child" else 500,
                    total_ms_p99=1000,
                    total_ms_max=1100,
                )
                latency.append(sample)
    if modify:
        modify(trials, latency)
    save(root / "trials.csv", trials)
    save(root / "latency.csv", latency[::-1])
    return str(root)


def test_measured_deltas_use_matching_rounds_and_keep_failed_outcomes(tmp_path, capsys):
    args = [exports(tmp_path / "first", slow=True), exports(tmp_path / "second")]
    compare.main(["--table", "trials", *args])
    trials = list(csv.DictReader(StringIO(capsys.readouterr().out)))
    assert len(trials) == 9 and {t["round"] for t in trials} == {"1", "2", "3"}
    assert trials[-1]["before_run"] == "cap-005-first_11"
    assert trials[-1]["after_run"] == "cap-005-second_11"
    assert trials[-1]["delta_timeout_set"] == "-1"
    assert trials[-1]["delta_drain_s"] == "0.2"
    assert trials[-1]["delta_requeue_duration_ms"] == ""

    compare.main(["--table", "latency", *args])
    rows = list(csv.DictReader(StringIO(capsys.readouterr().out)))
    assert len(rows) == 27
    for r in rows:
        if r["channel"] == "force":
            assert r["before_target"] == r["after_target"] == "no_goal"
            assert r["delta_ok"] == "1" and r["delta_timeout"] == "-1"
        if r["window"] == "eps-force" and r["channel"] == "local_write":
            assert r["before_target"] == "unverified" and r["after_target"] == "met"
        if r["variant"] == "requeue" and r["channel"] == "child":
            assert r["before_target"] == "missed" and r["after_target"] == "met"
            assert r["delta_total_ms_p95"] == "-0.001"


def test_interference_pairs_include_only_shared_channels(tmp_path, capsys):
    compare.main(["--table", "pairs", exports(tmp_path / "test", slow=True)])
    pairs = list(csv.DictReader(StringIO(capsys.readouterr().out)))
    assert len(pairs) == 9
    assert {p["channel"] for p in pairs} == {"child", "local_write", "ping"}
    assert all(
        p["before_performance"] == "met" and p["after_performance"] == "missed"
        for p in pairs
    )
    assert all(
        p["delta_total_ms_p95"] == "0.001" for p in pairs if p["channel"] == "child"
    )


@pytest.mark.parametrize(
    "modify",
    [
        lambda trials, samples: trials.pop(),
        lambda trials, samples: trials.append(trials[0]),
        lambda trials, samples: samples.append(samples[1]),
        lambda trials, samples: samples.pop(),
        lambda trials, samples: samples[1].update(run=trials[-1]["run"]),
        lambda trials, samples: trials[-1].update(warmup=True),
        lambda trials, samples: trials[-1].update(result="=private()"),
        lambda trials, samples: trials[-1].update(performance="missed"),
        lambda trials, samples: samples[-1].update(sent=0),
        lambda trials, samples: samples[-1].update(total_ms_p99="NaN"),
        lambda trials, samples: samples[-1].update(total_ms_p50=700),
        lambda trials, samples: samples[-1].update(
            planned=3, sent=3, ok=3, total_ms_n=3
        ),
        lambda trials, samples: [
            r.update(backend="LoguruBackend") for r in trials + samples
        ],
        lambda trials, samples: samples.append(dict(samples[-1], channel="unexpected")),
    ],
)
def test_refuse_incomparable_or_invalid_exports_before_writing(
    tmp_path, capsys, modify
):
    with pytest.raises(SystemExit) as exc:
        compare.main(
            [
                "--table",
                "latency",
                exports(tmp_path / "a"),
                exports(tmp_path / "b", modify=modify),
            ]
        )
    assert exc.value.code == 2
    assert not capsys.readouterr().out


def test_save_overlap_populations_may_change_between_versions(tmp_path, capsys):
    def with_save(count):
        def add_save(trials, samples):
            for row in trials + samples:
                if row["variant"] == "requeue":
                    row.update(window="post-busy", variant="checkpoint")
                    if row.get("channel") == "requeue":
                        row["channel"] = "checkpoint"
            for row in samples.copy():
                if row["variant"] == "checkpoint" and row["channel"] == "child":
                    samples.append(
                        dict(
                            row,
                            channel="save_overlap",
                            planned=count,
                            sent=count,
                            ok=count,
                            total_ms_n=count,
                        )
                    )

        return add_save

    compare.main(
        [
            "--table",
            "latency",
            exports(tmp_path / "old", modify=with_save(254)),
            exports(tmp_path / "new", modify=with_save(279)),
        ]
    )
    rows = list(csv.DictReader(StringIO(capsys.readouterr().out)))
    changes = [r["delta_planned"] for r in rows if r["channel"] == "save_overlap"]
    assert changes == ["25"] * 3


def test_unsent_requests_keep_empty_latency(tmp_path, capsys):
    def unsent(trials, samples):
        trials[-1].update(result="failed", performance="unverified")
        samples[-1].update(
            sent=0,
            ok=0,
            unsent=2,
            total_ms_n=0,
            total_ms_p50="",
            total_ms_p95="",
            total_ms_p99="",
            total_ms_max="",
        )

    compare.main(
        [
            "--table",
            "latency",
            exports(tmp_path / "old", modify=unsent),
            exports(tmp_path / "new"),
        ]
    )
    rows = list(csv.DictReader(StringIO(capsys.readouterr().out)))
    dropped = [r for r in rows if r["before_unsent"] == "2"]
    assert len(dropped) == 1
    assert dropped[0]["delta_unsent"] == "-2"
    assert dropped[0]["delta_total_ms_p99"] == ""
