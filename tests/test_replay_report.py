import json

from takler_test_suite.replay.report import compare, evaluate, resource_summary, summary


def test_resource_clock_changes_do_not_retime_operations(tmp_path):
    assert resource_summary(tmp_path) == {"samples": 0}
    path = tmp_path / "replay-resources.jsonl"
    rows = [
        dict(at=10, utc=1000, raw=5, processes=[{"rss_bytes": 50}]),
        dict(at=11, utc=1001, raw=6, processes=[{"rss_bytes": 40}, {"rss_bytes": 15}]),
        dict(at=13, utc=999, raw=7.9, processes=[{"rss_bytes": 30}]),
    ]
    path.write_text("".join(json.dumps(row) + "\n" for row in rows))
    assert resource_summary(tmp_path) == dict(
        samples=3,
        span_s=3,
        max_gap_s=2,
        peak_rss_bytes=55,
        clock_delta_ms={"utc": -4000, "raw": -100},
    )
    for row in rows:
        row["adjusted"] = row.pop("raw")
    path.write_text("".join(json.dumps(row) + "\n" for row in rows))
    assert resource_summary(tmp_path)["clock_delta_ms"]["adjusted"] == -100
    for row in rows:
        del row["utc"], row["adjusted"]
    path.write_text("".join(json.dumps(row) + "\n" for row in rows))
    assert resource_summary(tmp_path)["clock_delta_ms"] == {}


def sample(p95=50, p99=80):
    return dict(
        planned=100, outcomes={"ok": 100}, total_ms=dict(n=100, p95=p95, p99=p99)
    )


def test_slow_success_is_not_a_performance_pass():
    results = dict(
        observation="complete",
        differences=[],
        summary=dict(channels={"child": sample(501, 1010), "local_write": sample()}),
    )
    assert evaluate("smoke", results)["status"] == "small_tree"
    verdict = evaluate("post-busy", results)
    assert verdict["status"] == "missed" and len(verdict["exceeded"]) == 2
    results["summary"]["channels"]["child"] = sample(500, 1000)
    assert evaluate("post-busy", results)["status"] == "met"
    assert evaluate("post-flash", results)["status"] == "unverified"
    results["ping"] = sample()
    results["differences"] = [{"id": "step-1"}]
    assert evaluate("post-flash", results)["status"] == "unverified"


def test_compare_excludes_warmup_and_matches_by_round():
    rows = []
    for i in range(4):
        for variant in ("base", "checkpoint"):
            row = dict(
                warmup=i == 0,
                round=i,
                window="post-busy",
                level="INFO",
                variant=variant,
                run=f"{variant}-{i}",
                performance={"status": "met"},
            )
            if variant == "checkpoint":
                row["checkpoint"] = {"groups": {"overlap": {"sent": 1}}}
            rows.append(row)
    report = compare(rows)
    assert report["observed_checkpoint_windows"] == 3
    assert [(p["base_run"], p["control_run"]) for p in report["pairs"]] == [
        (f"base-{i}", f"checkpoint-{i}") for i in range(1, 4)
    ]
    rows[-1]["performance"]["status"] = "unverified"
    assert compare(rows)["observed_checkpoint_windows"] == 2


def test_summary_omits_private_details_and_flags_missing_cleanup(tmp_path):
    for name, value in {
        "report": dict(case_id="CAP-005", run_id="cap-005-unit", result="passed"),
        "environment": dict(
            window="smoke", environment=dict(background="private note")
        ),
        "reconciliation": dict(
            differences=[
                dict(id="step-3", path="private path", attempt="private identity")
            ]
        ),
    }.items():
        (tmp_path / f"{name}.json").write_text(json.dumps(value))
    row = summary(tmp_path)
    assert "private" not in json.dumps(row)
    assert row["difference_ids"] == ["step-3"]
    assert row["performance"]["status"] == "unverified"


def test_repeat_command_selects_the_observed_logging_backend(tmp_path):
    (tmp_path / "report.json").write_text(
        json.dumps(dict(case_id="CAP-005", run_id="cap-005-test", result="failed"))
    )
    for name, version in [("StdlibBackend", None), ("LoguruBackend", "0.7.3")]:
        backend = dict(name=name, loguru=version)
        (tmp_path / "environment.json").write_text(
            json.dumps(
                dict(window="eps-force", environment=dict(logging_backend=backend))
            )
        )
        row = summary(tmp_path)
        assert row["versions"]["logging_backend"] == backend
        assert ("--group replay-log" in row["command"]) == bool(version)
