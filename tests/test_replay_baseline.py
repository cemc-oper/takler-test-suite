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
