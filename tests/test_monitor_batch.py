"""Use deterministic trial records to check the full matrix without launching traffic."""

from copy import deepcopy
import csv
import json

import pytest

from takler_test_suite.full_monitor import batch
from takler_test_suite.harness.monitoring import matrix_activity as activity
from takler_test_suite.harness.monitoring import matrix_export as public
from takler_test_suite.harness.monitoring.matrix_views import layout
from takler_test_suite.harness.monitoring.matrix_plan import configuration, validate


def trial(cell, item):
    readers = {}
    for kind in ("python", "go", "tui"):
        for i in range(cell[kind]):
            cancelled = cell["id"] == "M22" and i == 1
            readers[f"{kind}-{i + 1}"] = dict(
                cancelled=cancelled, first_ms=None if cancelled else 2000
            )
    stats = dict(
        **{k: cell[k] for k in ("id", "start", "workload", "reference", "transport")},
        plan=item["plan"],
        host=dict(indexed=True),
        behavior="passed",
        performance="passed",
        readers=readers,
        service=dict(peak_rss=300 + item["index"]),
        verified=sum(not r["cancelled"] for r in readers.values()) * len(layout(cell)),
        traffic=dict(channels=dict(query=dict(late={}, rpc={}, p95=item["index"]))),
    )
    if cell["workload"] == "faults":
        stats["recovery"] = dict(readers=readers)
    return dict(
        item=deepcopy(item),
        run=f"cap-007-{item['index']:08d}",
        start=dict(ns=item["index"] * 2, utc="2026-12-18T01:00:00+00:00"),
        end=dict(ns=item["index"] * 2 + 1, utc="2026-12-18T01:00:01+00:00"),
        code=0,
        evidence="complete",
        behavior="passed",
        performance="passed",
        cleanup=True,
        result=stats,
    )


def example(repeat=None):
    spec = configuration(repeat)
    env = dict(
        suite=dict(commit="f" * 40),
        takler=dict(commit="a" * 40),
        go_monitor=dict(commit="b" * 40, sha256="9" * 64, go="go1.27.4"),
        versions={"takler-core-native": "0.1.4"},
        service_api=9,
        python="3.14.3",
        affinity=[1],
        memory_bytes=24 << 30,
        tick_hz=100,
    )
    for name in ("source", "takler", "schedule", "replay", "lock", "native"):
        env[name + "_sha256"] = "5" * 64
    cells = {q["id"]: q for q in spec["cells"]}
    return dict(spec=spec, environment=env), [
        trial(cells[item["id"]], item) for item in spec["trials"]
    ]


def test_preview_never_runs_or_creates_a_directory(tmp_path, monkeypatch, capsys):
    def unexpected(*args):
        pytest.fail("preview attempted to execute")

    monkeypatch.setattr(batch, "machine", unexpected)
    root = tmp_path / "missing"
    assert batch.main(["--runs-dir", str(root)]) == 0
    assert not root.exists()
    spec = json.loads(capsys.readouterr().out)
    assert len(spec["trials"]) == 96
    assert [(r["id"], r["round"]) for r in spec["trials"]] == [
        (f"M{i:02}", n) for n in range(4) for i in range(1, 25)
    ]
    assert sum(r["warmup"] for r in spec["trials"]) == 24
    assert spec["trials"][45]["references"] == ["M18"]
    with pytest.raises(SystemExit):
        batch.main(["--resume"])


def test_paired_repeat_is_not_a_substitute_for_primary_run():
    manifest, rows = example(44)
    assert [r["item"]["id"] for r in rows] == ["M03", "M17", "M21"]
    assert all(r["item"]["round"] == 1 for r in rows)
    assert validate(manifest["spec"], rows)
    with pytest.raises(ValueError, match="missing"):
        validate(configuration(), rows)
    with pytest.raises(ValueError):
        configuration(-1)


@pytest.mark.parametrize(
    "kind",
    [
        "missing",
        "mismatch",
        "warmup",
        "input",
        "plan",
        "sampling",
        "duplicate",
        "reader",
        "cell",
        "verification",
        "extra",
    ],
)
def test_incomplete_or_substituted_trial(kind):
    manifest, rows = example()
    spec = manifest["spec"]
    item = rows[41]
    if kind == "missing":
        rows.pop()
    elif kind == "mismatch":
        item["item"]["references"] = ["M04"]
    elif kind == "warmup":
        rows[41] = deepcopy(rows[17])
    elif kind == "input":
        item["result"]["plan"] = "b" * 64
    elif kind == "plan":
        spec["trials"][41]["plan"] = "b" * 64
    elif kind == "sampling":
        item["result"]["host"]["indexed"] = False
    elif kind == "duplicate":
        item["run"] = rows[17]["run"]
    elif kind == "reader":
        item["result"]["readers"].pop("python-1")
    elif kind == "cell":
        item["result"]["transport"] = "http"
    elif kind == "verification":
        item["result"]["verified"] -= 1
    else:
        rows.append(deepcopy(item))
    with pytest.raises(ValueError):
        validate(spec, rows)


def test_whitelisted_export_and_pair_differences(tmp_path):
    manifest, rows = example()
    secret = "operator-secret"
    manifest["environment"]["native_path"] = "/home/" + secret
    rows[1]["result"]["traffic"]["credential"] = secret
    rows[1]["result"]["readers"]["python-1"]["session_id"] = secret
    rows[1]["result"]["diagnostic"] = secret
    directory = tmp_path / "public"
    public.export(manifest, rows, directory)
    assert all(secret not in f.read_text() for f in directory.iterdir())
    with (directory / "windows.csv").open() as stream:
        windows = list(csv.DictReader(stream))
    assert len(windows) == 96
    assert sum(q["warmup"] == "False" for q in windows) == 72
    with (directory / "pairs.csv").open() as stream:
        pairs = list(csv.DictReader(stream))
    assert len(pairs) == 80
    assert {
        (p["reference"], p["monitor_peak_rss_delta"])
        for p in pairs
        if p["id"] == "M21" and p["round"] == "1"
    } == {("M17", "4"), ("M03", "18")}
    assert json.loads((directory / "build.json").read_bytes())["trials"] == 72
    with pytest.raises(ValueError, match="overwrite"):
        public.export(manifest, rows, directory)


@pytest.mark.parametrize("key", ["number", "label", "group", "version", "nonfinite"])
def test_reject_unsafe_public_data_before_creating_output(tmp_path, key):
    manifest, rows = example(44)
    bad = "=private()"
    stats = rows[1]["result"]
    if key == "number":
        stats["traffic"]["cpu_s"] = bad
    elif key == "label":
        stats["traffic"]["channels"][bad] = {}
    elif key == "group":
        stats["traffic"]["groups"] = [dict(group=bad)]
    elif key == "nonfinite":
        stats["traffic"]["seconds"] = float("nan")
    else:
        manifest["environment"]["go_monitor"]["sha256"] = bad
    with pytest.raises(ValueError):
        public.export(manifest, rows, tmp_path / "new")
    assert not (tmp_path / "new").exists()


def test_unverified_trial_and_performance_failure_remain_visible():
    manifest, rows = example(44)
    rows[-1]["performance"] = rows[-1]["result"]["performance"] = "missed"
    assert batch.verdict(rows) == 1
    failed = rows[0]
    failed.pop("result")
    failed.update(
        code=1,
        behavior="failed",
        evidence="incomplete",
        performance="unverified",
        problem="case",
    )
    assert batch.verdict(rows) == 2
    out = public.project(manifest["spec"], rows)
    assert out["windows"][0]["problem"] == "case"
    assert not out["pairs"][0]["complete"]
    assert out["pairs"][0]["monitor_peak_rss_delta"] is None


def test_clock_step_marks_related_requests_without_modifying_the_ledger(tmp_path):
    (tmp_path / "monitor-driver.json").write_text(json.dumps(dict(zero=0)))
    (tmp_path / "monitor-service.json").write_text(json.dumps(dict(requests=[])))
    (tmp_path / "operations.json").write_text(
        json.dumps([dict(sent=2, ack=9), dict(sent=1_500_000_000, ack=1_600_000_000)])
    )
    host = [
        dict(
            ns=n * 10**9,
            utc=f"2026-12-18T01:00:0{k}+00:00",
            load=[0],
            activity=dict(
                cpu_ticks=[n * 10, 0, 0, n * 90, 0, 0, 0, 0],
                pswpout=0,
                pgpgin=0,
                pgpgout=n,
            ),
        )
        for n, k in enumerate([1, 2, 1])
    ]
    guests = activity.summarize(host, tmp_path, "mixed")
    assert guests["by_cause"] == {"wall": 1}
    assert guests["max_abs_utc_skew_ms"] == 2000
    lane = guests["lanes"]["operations"]
    assert lane["total"] == 2 and lane["affected"] == 1 and lane["unmarked"]["n"] == 1


def test_batch_run_preserves_order_and_offline_rejects_relabeling(
    tmp_path, monkeypatch
):
    manifest, rows = example(22)
    # A no-reader reference and the corresponding fault cell.
    assert len(rows) == 2
    manifest.update(parent="a" * 64, memory={})
    root = tmp_path / "run"
    observed = []

    def start(folder, item, unused):
        observed.append(item["index"])
        batch.group(folder, item).mkdir(mode=0o700)

    def inspect(folder, item, env):
        row = next(x for x in rows if x["item"] == item)
        assert folder == batch.group(root, item)
        return deepcopy(row), None

    monkeypatch.setattr(batch, "manifest_for", lambda *args: manifest)
    monkeypatch.setattr(batch, "start_trial", start)
    monkeypatch.setattr(batch, "assess", inspect)
    assert batch.run(root) == 0
    assert observed == [22, 23] and batch.replay(root) == (manifest, rows)
    assert batch.run(root, resume=True) == 0 and observed == [22, 23]
    with pytest.raises(ValueError):
        batch.run(root)
    batch.persist(root / "summary.json", list(reversed(rows)))
    with pytest.raises(ValueError, match="summary"):
        batch.replay(root, resume=True)
    with pytest.raises(ValueError, match="summary"):
        batch.replay(root)
    (root / "stopped.json").write_text("{}")
    with pytest.raises(ValueError, match="interrupted"):
        batch.run(root, resume=True)


def test_changed_environment_prevents_launch(tmp_path, monkeypatch):
    manifest, rows = example(20)
    monkeypatch.setattr(batch, "machine", lambda _: {"changed": True})
    with pytest.raises(ValueError, match="environment"):
        batch.start_trial(tmp_path, rows[0]["item"], manifest)
    assert not list(tmp_path.iterdir())


def test_guard_abort_retains_record_and_rejects_reuse(tmp_path, monkeypatch):
    manifest, rows = example(20)
    manifest["memory"] = {}

    def protected(*args, **kwargs):
        raise ValueError("private-diagnostic")

    monkeypatch.setattr(batch, "machine", lambda _: manifest["environment"])
    monkeypatch.setattr(batch, "launch", protected)
    with pytest.raises(ValueError):
        batch.start_trial(tmp_path, rows[0]["item"], manifest)
    stopped = batch.read(tmp_path, "stopped")
    assert stopped["reason"] == "ValueError" and stopped["item"] == rows[0]["item"]
    assert "private-diagnostic" not in json.dumps(stopped)


def test_refuse_nonprivate_runs_dir(tmp_path):
    shared = tmp_path / "shared"
    shared.mkdir()
    shared.chmod(0o750)
    with pytest.raises(ValueError, match="private"):
        batch.private(shared)
    with pytest.raises(ValueError, match="outside"):
        batch.private(batch.ROOT / "runs")


def test_staged_matrix_rechecks_and_exports_the_recorded_tree(tmp_path, monkeypatch):
    tree = "b" * 40
    manifest, rows = example(20)
    env = manifest["environment"]
    env["suite_tree"] = tree
    calls = []

    def inspect(root, *, suite_tree):
        calls.append(suite_tree)
        return env if len(calls) == 1 else {"changed": True}

    def launch(directory, *args, **kwargs):
        directory.mkdir()
        return 0

    monkeypatch.setattr(batch, "machine", inspect)
    monkeypatch.setattr(batch, "launch", launch)
    manifest["memory"] = {}
    with pytest.raises(ValueError, match="environment"):
        batch.start_trial(tmp_path, rows[0]["item"], manifest)
    assert calls == [tree, tree]
    assert public.metadata(manifest, rows)["suite_tree"] == tree
    env["suite_tree"] = "wrong"
    with pytest.raises(ValueError, match="version digest"):
        public.metadata(manifest, rows)
