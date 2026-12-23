import json
from pathlib import Path

import pytest

from takler_test_suite.harness.runtime import RunError
from takler_test_suite.recovery import delivery as check


@pytest.fixture
def timeline(tmp_path):
    rows = {}
    (tmp_path / "data").mkdir()
    for i, role in enumerate(check.SERIAL["TIM-001"]):
        key = role + "." + str(i)
        script = role + ".job" + str(i)
        (tmp_path / script).touch()
        (tmp_path / "data" / (key + ".pid")).write_text(str(i + 1))
        ns = 100 + i * 20
        rows[key] = dict(
            pid=i + 1,
            start_ticks=ns // 20,
            script=script,
            identity_verified=True,
            start_floor_ns=ns,
            first_seen_ns=ns + 5,
            last_alive_ns=ns + 14,
            exit_upper_ns=ns + 22,
            pidfd_exit=dict(boot_ns=ns + 18),
            bound_start_ns=ns,
            bound_exit_ns=ns + 18,
        )
    return dict(
        intervals=rows,
        observer_error=None,
        clock_changes=["utc_step"],
        clocks=[
            dict(boot_ns=70, monotonic_ns=69, utc_ns=100, uncertainty_ns=2),
            dict(boot_ns=180, monotonic_ns=179, utc_ns=20_000_200, uncertainty_ns=2),
        ],
        clock="CLOCK_BOOTTIME",
        ticks_per_second=50_000_000,
        peaks=dict(observed=1, legacy_upper=2, kernel_upper=1, capacity=1),
    )


def test_polling_failure_is_not_erased_by_a_confirmed_exit(tmp_path, timeline):
    result, (pair,) = check.intervals(tmp_path, "TIM-001", timeline, 2, 1)
    assert result["old_peak_pass"] is False and result["kernel_upper"] == 1
    assert pair["polling_gap_ns"] == -2 and pair["kernel_gap_ns"] == 2
    assert result["utc_timing"] == "inconclusive"
    first = next(iter(timeline["intervals"].values()))
    first["exit_upper_ns"] = 120
    timeline["peaks"]["legacy_upper"] = 1
    result, (pair,) = check.intervals(tmp_path, "TIM-001", timeline, 2, 1)
    assert result["old_peak_pass"] is True
    assert pair["polling_gap_ns"] == 0 and pair["kernel_gap_ns"] == 2


@pytest.mark.parametrize(
    "problem",
    [
        "peak",
        "script",
        "identity",
        "uncertain",
        "lost",
        "pid",
        "clock",
        "ticks",
        "flags",
        "unwitnessed",
        "forged_exit",
    ],
)
def test_delivery_refuses_damaged_handoffs(tmp_path, timeline, problem):
    first, second = timeline["intervals"].values()
    if problem == "peak":
        timeline["peaks"]["legacy_upper"] = 1
    elif problem == "script":
        first["script"] = second["script"]
    elif problem == "identity":
        first["identity_verified"] = False
    elif problem == "uncertain":
        first["pidfd_exit"]["boot_ns"] = first["bound_exit_ns"] = 121
    elif problem == "lost":
        first.pop("pidfd_exit")
    elif problem == "pid":
        first["pid"] = 7
    elif problem == "ticks":
        first["start_ticks"] += 1
    elif problem == "flags":
        timeline["clock_changes"] = []
    elif problem == "unwitnessed":
        second["bound_start_ns"] += 1
    elif problem == "forged_exit":
        first["bound_exit_ns"] -= 1
    else:
        first["bound_start_ns"] = first["first_seen_ns"] + 1
    with pytest.raises(RunError):
        check.intervals(tmp_path, "TIM-001", timeline, 2, 1)


def test_affected_cases_keep_both_client_directions(tmp_path):
    import tomllib

    p = Path(check.ROOT) / "selections" / (check.PRECHECK + ".toml")
    choices = tomllib.loads(p.read_text())["groups"]
    a, b = choices
    assert (a["client"], a["transport"]) == ("python", "grpc")
    assert (b["client"], b["transport"]) == ("go", "http")
    assert set(a["cases"]) == {"TIM-001", "TIM-002", "RCV-004", "DEP-001", "EXE-003"}
    assert set(b["cases"]) == {"DEP-001", "EXE-003"}
    (tmp_path / "selection.json").write_text(json.dumps(dict(groups=choices)))
    with pytest.raises(RunError):
        check.selection(tmp_path, check.PRECHECK)


def test_frozen_release_protects_the_original_and_fails_closed(monkeypatch, tmp_path):
    import sys

    release = tmp_path / "release.json"
    base = dict(python="/test/bin/python", sources={"suite": "original"})
    monkeypatch.setattr(check, "candidate", lambda: base)
    monkeypatch.setattr(sys, "argv", ["delivery", "freeze", str(release)])
    assert check.main() == 0
    with pytest.raises(FileExistsError):
        check.main()
    assert json.loads(release.read_text()) == base
    monkeypatch.setattr(
        check, "candidate", lambda: {**base, "sources": {"suite": "changed"}}
    )
    monkeypatch.setattr(
        sys,
        "argv",
        ["delivery", "review", "a", "b", str(release), str(tmp_path / "export")],
    )
    with pytest.raises(RunError, match="Changed release"):
        check.main()
    assert not (tmp_path / "export").exists()


def make_precheck(tmp_path):
    import tomllib

    spec = tomllib.loads(
        (check.ROOT / "selections" / (check.PRECHECK + ".toml")).read_text()
    )
    (tmp_path / "selection.json").write_text(json.dumps(spec))
    plan = []
    rows = []
    for group in spec["groups"]:
        name = group["name"]
        root = tmp_path / name
        root.mkdir()
        for case in group["cases"]:
            original = dict(
                group=name,
                case_id=case,
                client=group["client"],
                transport=group["transport"],
                profile=group["profile"],
            )
            plan.append(original)
            run = case.lower() + "-a"
            (root / run).mkdir()
            args = [
                "python",
                "-B",
                str(check.ROOT / "run.py"),
                "--runs-dir",
                str(root),
                "run",
                case,
                "--profile",
                "local",
                "--client",
                group["client"],
                "--transport",
                group["transport"],
            ]
            rows.append(
                dict(original, run_id=run, argv=args, exit_code=0, result="passed")
            )
    (tmp_path / "plan.json").write_text(json.dumps(plan))
    summary = dict(
        selection=spec["name"],
        expected_runs=7,
        passed_runs=7,
        results=rows,
        result="passed",
    )
    filename = tmp_path / "summary.json"
    filename.write_text(json.dumps(summary))
    assert len(check.selection(tmp_path, check.PRECHECK)) == 7
    return summary


def test_archived_selection_keeps_the_original_commands(tmp_path):
    active = tmp_path / "active" / "pre"
    active.mkdir(parents=True)
    summary = make_precheck(active)
    archived = tmp_path / "archive" / "pre"
    archived.parent.mkdir()
    active.rename(archived)
    parent = active.parent
    parent.rmdir()
    restored = check.selection(archived, check.PRECHECK, original_parent=parent)
    assert len(restored) == 7 and all(p.is_relative_to(archived) for p, _ in restored)
    for wrong in (None, Path("active"), parent / "..", parent / "other"):
        with pytest.raises(RunError):
            check.selection(archived, check.PRECHECK, original_parent=wrong)
    last = summary["results"][-1]
    last["argv"][4] = str(parent / "another" / last["group"])
    (archived / "summary.json").write_text(json.dumps(summary))
    with pytest.raises(RunError, match="Wrong run directory"):
        check.selection(archived, check.PRECHECK, original_parent=parent)


@pytest.mark.parametrize("problem", ["duplicate", "changed", "moved", "extra", "truth"])
def test_review_does_not_mix_rows_or_reinterpret_the_plan(tmp_path, problem):
    summary = make_precheck(tmp_path)
    rows = summary["results"]
    filename = tmp_path / "summary.json"
    if problem == "duplicate":
        rows[0] = rows[1]
    elif problem == "changed":
        rows[0]["argv"][-1] = "http"
    elif problem == "moved":
        rows[-1]["run_id"] = "../other"
    elif problem == "extra":
        (tmp_path / rows[-1]["group"] / "unselected").mkdir()
    else:
        rows[-1].update(result="failed", exit_code=1)
    filename.write_text(json.dumps(summary))
    with pytest.raises(RunError):
        check.selection(tmp_path, check.PRECHECK)
