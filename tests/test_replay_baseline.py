import json
from collections import Counter

import pytest

from takler_test_suite.replay import baseline


def test_baseline_default_is_plan_only(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(
        baseline, "run_trial", lambda *args: pytest.fail("unexpected large trial")
    )
    root = tmp_path / "new"
    assert baseline.main(["--runs-dir", str(root)]) == 0
    assert not root.exists()
    plan = json.loads(capsys.readouterr().out)
    assert len(plan) == 28 and sum(t["warmup"] for t in plan) == 7
    for i in range(4):
        assert [(t["window"], t["variant"]) for t in plan if t["round"] == i] == list(
            baseline.CONFIGURATIONS
        )


def test_s2_subset_keeps_all_pairs_and_repetitions():
    plan = baseline.trials("WARNING", "post-flash")
    assert [t["variant"] for t in plan] == ["base", "requeue"] * 4
    assert all(t["level"] == "WARNING" for t in plan)
    assert Counter(t["variant"] for t in plan if not t["warmup"]) == {
        "base": 3,
        "requeue": 3,
    }


def test_baseline_refuses_existing_destination(tmp_path):
    with pytest.raises(SystemExit):
        baseline.main(["--execute", "--runs-dir", str(tmp_path)])
    assert not list(tmp_path.iterdir())


def test_source_fingerprint_changes_when_code_changes(tmp_path):
    from takler_test_suite.replay.environment import source_digest

    module = tmp_path / "module.py"
    module.write_text("a=1")
    first = source_digest(tmp_path)
    module.write_text("a=2")
    assert first != source_digest(tmp_path)


def test_serial_summary_uses_only_finished_measurements(tmp_path, monkeypatch):
    machine = {"versions": {"takler": "test"}}
    inputs = baseline.load()[0]
    monkeypatch.setattr(baseline, "environment", lambda: machine)
    monkeypatch.setattr(baseline.os, "umask", lambda mask: None)

    def fake_trial(root, item):
        run = root / ("cap-005-" + root.name[:2])
        run.mkdir(parents=True)
        for name, value in {
            "environment": dict(environment=machine, **item),
            "inputs": inputs,
            "report": dict(
                case_id="CAP-005",
                run_id=run.name,
                result="passed",
                cleanup=dict(port_free=True, exit_expected=True),
            ),
            "ping-cleanup": dict(returncode=0),
            "replay-cleanup": dict(port_free=True, fixture_closed=True, returncode=0),
            "reconciliation": dict(
                observation="complete", differences=[], summary={"channels": {}}
            ),
        }.items():
            (run / f"{name}.json").write_text(json.dumps(value))
        return 0

    monkeypatch.setattr(baseline, "run_trial", fake_trial)
    root = tmp_path / "mock"
    assert (
        baseline.main(["--execute", "--runs-dir", str(root), "--window", "post-flash"])
        == 1
    )
    data = json.loads((root / "summary.json").read_bytes())
    assert data["complete"] and data["planned"] == 8 and len(data["pairs"]) == 3
    assert data["trials"][0]["performance"]["status"] == "unverified"
    assert "SCENARIO_REPLAY_VARIANT=requeue" in data["trials"][1]["command"]


def test_control_regression_previews_all_four_batches_in_reference_order(
    tmp_path, monkeypatch, capsys
):
    """Keep the reference schedule independent of the implementation's constants."""
    monkeypatch.setattr(
        baseline, "run_trial", lambda *args: pytest.fail("unexpected large trial")
    )
    reference = [
        ("post-busy", "base"),
        ("post-busy", "checkpoint"),
        ("post-flash", "base"),
        ("post-flash", "requeue"),
        ("eps-force", "base"),
        ("eps-progress", "base"),
        ("eps-reads", "base"),
    ]
    previews = []
    for backend in ("stdlib", "loguru"):
        for level in ("INFO", "WARNING"):
            root = tmp_path / f"{backend}-{level}"
            options = ["--level", level, "--runs-dir", str(root)]
            expected = reference
            if backend == "loguru":
                options.extend(["--window", "eps-force"])
                expected = [("eps-force", "base")]
            assert baseline.main(options) == 0
            assert not root.exists()
            plan = json.loads(capsys.readouterr().out)
            assert plan == [
                dict(level=level, window=name, variant=variant, round=i, warmup=i == 0)
                for i in range(4)
                for name, variant in expected
            ]
            previews.extend(plan)
    assert Counter(t["warmup"] for t in previews) == {True: 16, False: 48}
