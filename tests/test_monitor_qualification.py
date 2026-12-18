from collections import Counter
import shutil

import pytest

from takler_test_suite.harness.monitoring.qualification import (
    CONFIG,
    DIRECTORY,
    monitoring,
    workflows,
)


def test_frozen_matrix():
    rows = monitoring()
    assert [
        r["id"] for r in rows if sum(r[k] for k in ("python", "go", "tui")) == 4
    ] == ["M18", "M22"]
    assert sum(row["warmups"] + row["trials"] for row in rows) == 96
    assert sum(row["trials"] for row in rows) == 72
    assert CONFIG["trial_order"] == [0, 1, 2, 3]
    assert CONFIG["resources"]["max_rss_bytes"] == 8 << 30
    assert CONFIG["seconds"]["rpc_p99"] == 1
    assert CONFIG["seconds"]["authorization_p95"] == 1
    cases = workflows()
    assert Counter(r["first_result"] for r in cases) == dict(
        success=4, failed=4, timeout=4
    )
    assert Counter(r["final_result"] for r in cases) == dict(success=8, failed=4)


@pytest.mark.parametrize(
    "read,name",
    [(monitoring, "monitor-matrix.csv"), (workflows, "workflow-matrix.csv")],
)
def test_no_missing_or_renamed_window(read, name, tmp_path):
    path = tmp_path / name
    shutil.copyfile(DIRECTORY / name, path)
    assert read(tmp_path)
    path.write_text(path.read_text().splitlines(keepends=True)[0])
    with pytest.raises(ValueError, match="changed matrix"):
        read(tmp_path)


def test_report_validates_clock_rpcs_and_cleanup(tmp_path):
    import json
    from takler_test_suite.harness.monitoring.legacy_report import row

    clock = CONFIG["clock"]
    data = dict(
        method="summary",
        count=16,
        version=1,
        groups=["summary"],
        environment={"native_sha256": CONFIG["baseline"]["native"]},
        start=dict(ns=0, clock=clock),
        end=dict(ns=100, clock=clock),
        open=20,
        first_page=30,
        installed=46,
        finished=50,
        selected=["a", "b", "c", "d"],
        cleanup=dict(port_free=True, fixture_closed=True, forced=False, returncode=0),
        requests={"ReadPage": 1, "ReadDetail": 1},
        bytes=100,
        resets=0,
        rpc_ns=12,
        reader_peak=300,
        server_peak=400,
    )
    (tmp_path / "resources.jsonl").write_text(
        json.dumps(dict(ns=10, clock=clock, processes=[], rss=600))
    )
    (tmp_path / "rpc.json").write_text(json.dumps([dict(reply_bytes=50)] * 2))
    path = tmp_path / "observation.json"
    path.write_text(json.dumps(data))
    assert row(tmp_path, 1, "summary", 16)["read_ms"] == 30 / 1e6
    for bad in (
        {"end": dict(ns=100, clock="UTC")},
        {"bytes": 90},
        {"cleanup": data["cleanup"] | {"forced": True}},
        {"installed": 51},
        {"resets": 1},
    ):
        path.write_text(json.dumps(data | bad))
        with pytest.raises(ValueError):
            row(tmp_path, 1, "summary", 16)
