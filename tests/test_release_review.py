"""The release review must distinguish failed comparisons from invalid evidence."""

from copy import deepcopy
from hashlib import sha256
import json
from pathlib import Path
import subprocess
import sys

import pytest

import review_release as review
from takler_test_suite.harness.runtime import RunError


def write(root, name, data):
    path = root / name
    path.parent.mkdir(exist_ok=True, parents=True)
    raw = json.dumps(data).encode()
    path.write_bytes(raw)
    return dict(file=name, sha256=sha256(raw).hexdigest())


@pytest.fixture
def stored(tmp_path):
    root = tmp_path / "runs" / "batch"
    root.mkdir(parents=True)
    (root / "original").write_text("kept")
    (root / "child").symlink_to("/unused/original/client")
    item = write(tmp_path, "archive.json", {"batch": review.inventory(root)})
    return tmp_path, root, dict(inventories=[item])


def test_read_inventory_without_following_recorded_links(stored):
    parent, directory, index = stored
    data = review.Archive(parent, index)
    assert data.batch("batch") == directory
    assert data.count == 2
    for key in ("", "other", "batch/../another", str(directory), "batch/child"):
        with pytest.raises((RunError, OSError)):
            data.batch(key)
    data.claim(["original", "another"], 2)
    for ids in (["original", "third"], ["third", "third"], ["third"]):
        with pytest.raises(RunError, match="reused"):
            data.claim(ids, 2)


@pytest.mark.parametrize(
    "issue", ["changed", "missing", "extra", "link", "hash", "repeat"]
)
def test_reject_changed_archive(stored, issue):
    parent, directory, index = stored
    if issue == "changed":
        (directory / "original").write_text("changed")
    elif issue == "missing":
        (directory / "original").unlink()
    elif issue == "link":
        (directory / "child").unlink()
        (directory / "child").symlink_to("/another/client")
    elif issue == "extra":
        (directory / "other").touch()
    elif issue == "hash":
        index["inventories"][0]["sha256"] = "0" * 64
    else:
        index["inventories"] *= 2
    with pytest.raises(RunError):
        review.Archive(parent, index)


@pytest.fixture
def plan():
    pins = dict(
        commit="released",
        measured="tested",
        rollback="previous",
        suite_base="base",
        go="cli",
        takflow="loader",
    )
    old = dict(revisions={"takler": "previous", "takler-client": "cli"})
    index = dict(
        format=1,
        versions=pins.copy(),
        handoffs=["go", "python"],
        inventories=["runs"],
        monitoring=dict.fromkeys(review.package_report.CASES),
        recovery={"a": {}, "b": {}},
        wsl={"a": {}, "b": {}},
    )
    review.check_plan(index, pins, old)
    return index, pins, old


@pytest.mark.parametrize(
    "key",
    [
        "commit",
        "measured",
        "go",
        "rollback",
        "suite_base",
        "takflow",
        "monitoring",
        "handoffs",
        "recovery",
        "wsl",
        "inventories",
    ],
)
def test_require_the_pinned_plan_and_both_independent_rounds(plan, key):
    index, pins, old = plan
    if key in index["versions"]:
        index["versions"][key] = "another"
    elif isinstance(index[key], list):
        index[key].pop()
    else:
        index[key].popitem()
    with pytest.raises(RunError):
        review.check_plan(index, pins, old)


def target(root, name, *, old=False):
    item = dict(wheel="core.whl", sha256=name, origin="lib/core.so", version=name)
    if not old:
        item["library_sha256"] = "same-library"
    target = dict(python="3.14", abi="cpu")
    manifest = dict(
        python="3.14.3",
        target=target,
        packages=dict(takler_core_native=item),
        locks={"uv.lock": "python", "native/Cargo.lock": "rust"},
    )
    if not old:
        manifest["commit"] = name
    loaded = dict(
        version=name,
        origin="/installed/lib/core.so",
        files=2,
        library_sha256="prior-library" if old else "same-library",
    )
    report = dict(
        python="3.14.3",
        files=12,
        index="root",
        commit="release",
        installed=dict(takler_core_native=loaded),
    )
    return manifest, write(root, name + ".json", report)


@pytest.mark.parametrize(
    "issue",
    ["ABI", "commit", "lock", "old_binary", "new_binary", "old_load", "missing"],
)
def test_require_matching_builds_locks_and_loaded_libraries(tmp_path, issue):
    archive = review.Archive(tmp_path, dict(inventories=[]))
    prior, a = target(tmp_path, "previous", old=True)
    final, b = target(tmp_path, "release")
    candidate = deepcopy(final)
    candidate["commit"] = "measured"
    old = dict(
        locks=dict(service_lock="python", native_lock="rust"),
        targets={
            "3.14": {
                "packages": dict(
                    takler_core_native=dict(
                        wheel="core.whl",
                        sha256="previous",
                        library_sha256="prior-library",
                    )
                )
            }
        },
    )
    labels = dict(
        S5=write(tmp_path, "rollback/s5/wheels/3.14/manifest.json", prior)["sha256"],
        S6=write(tmp_path, "linux-x86_64/3.14/manifest.json", final)["sha256"],
    )
    pins = dict(
        commit="release",
        measured="measured",
        files=12,
        index_sha256="root",
        locks=final["locks"],
        targets={"3.14": labels},
    )
    group = dict(measured=write(tmp_path, "candidate.json", candidate), S5=a, S6=b)
    rows = {"3.14": group}
    args = archive, rows, tmp_path, pins, old
    assert review.check_targets(*args) == {"3.14": "same-library"}
    if issue == "ABI":
        candidate["target"]["abi"] = "another"
    elif issue == "commit":
        candidate["commit"] = pins["commit"]
    elif issue == "lock":
        candidate["locks"]["uv.lock"] = "new"
    elif issue == "old_binary":
        old["targets"]["3.14"]["packages"]["takler_core_native"]["library_sha256"] = (
            "other"
        )
    elif issue == "new_binary":
        candidate["packages"]["takler_core_native"]["library_sha256"] = "changed"
    elif issue == "old_load":
        group["S6"] = a
    else:
        del rows["3.14"]
    group["measured"] = write(tmp_path, "candidate.json", candidate)
    with pytest.raises(RunError):
        review.check_targets(*args)


def test_do_not_replace_a_failed_recovery_round(monkeypatch, stored):
    parent, _, index = stored
    archive = review.Archive(parent, index)
    sides = dict.fromkeys(("old", "new"), dict(guard="batch"))
    ids = iter(range(4))

    def examine(folders, build, previous):
        group = next(ids)
        return [
            dict(run=f"{group}-{n}", issues=["busy"] if group == 1 and n == 0 else [])
            for n in range(16)
        ]

    monkeypatch.setattr(review.package_review, "review", examine)
    results = review.recovery(archive, {"a": sides, "b": sides}, {}, sides)
    assert not results["a"]["passed"] and results["b"]["passed"]


def test_joint_review_keeps_legacy_failure_and_rejects_reuse(monkeypatch, tmp_path):
    data = review.Archive(tmp_path, dict(inventories=[]))
    monkeypatch.setattr(data, "batch", Path)
    monkeypatch.setattr(data, "record", lambda entry: entry)
    rows = [
        dict(
            run=str(i),
            batch=review.delivery.PRECHECK if i < 7 else review.delivery.DELIVERY,
            verdict="passed",
            legacy="failed" if i == 9 else "passed",
        )
        for i in range(53)
    ]
    monkeypatch.setattr(review.delivery, "audit", lambda *a, **kw: (rows, []))
    group = dict(
        inputs="release", pre="pre", formal="full", original_parent="/active", exit=1
    )
    verdict = review.wsl(data, {"a": group}, "release")["a"]
    assert not verdict["passed"]
    assert verdict["selections"][review.delivery.DELIVERY]["polling"] == 45
    with pytest.raises(RunError, match="reused"):
        review.wsl(data, {"b": group}, "release")
    data.ids.clear()
    with pytest.raises(RunError, match="joint"):
        review.wsl(data, {"a": dict(group, exit=0)}, "release")
    with pytest.raises(RunError, match="inputs"):
        review.wsl(data, {"a": group}, "different")


@pytest.mark.parametrize(
    "outcome,code", [(True, 0), (False, 1), (None, 2), ("wrong", 2)]
)
def test_review_exit_and_output(tmp_path, monkeypatch, capsys, outcome, code):
    receipt = write(tmp_path, "test", {})

    def audit(root, index):
        if outcome is None:
            raise subprocess.CalledProcessError(1, "check_offline_release")
        assert outcome != "wrong"
        return dict(comparisons_passed=outcome)

    monkeypatch.setattr(review, "review", audit)
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "review",
            str(tmp_path),
            str(tmp_path / "test"),
            "--sha256",
            "0" * 64 if outcome == "wrong" else receipt["sha256"],
        ],
    )
    assert review.main() == code
    streams = capsys.readouterr()
    if code == 2:
        assert not streams.out and "Invalid release evidence" in streams.err
    else:
        assert json.loads(streams.out)["comparisons_passed"] is outcome


@pytest.mark.parametrize(
    "key",
    [
        "native_sha256",
        "native_api",
        "summary_api",
        "takler",
        "takler-core-native",
        "takflow",
    ],
)
def test_require_workflow_versions_and_both_native_interfaces(key):
    expected = {
        "takler": "release",
        "takler-core-native": "unified",
        "takflow": "pinned",
    }
    build = dict(native="library", api=10, summary_api=1)
    data = dict(
        packages=expected.copy(),
        native_sha256="library",
        native_api=10,
        summary_api=1,
    )
    review.check_components(data, build, expected)
    target = data if key in data else data["packages"]
    target[key] = "other"
    with pytest.raises(RunError, match="workflow packages"):
        review.check_components(data, build, expected)


def test_wrong_inventory_shape_is_invalid_evidence(stored, monkeypatch, capsys):
    root, _, _ = stored
    index = write(root, "index.json", dict(inventories=[write(root, "files.json", [])]))
    monkeypatch.setattr(review, "review", review.Archive)
    monkeypatch.setattr(
        sys,
        "argv",
        ["review", str(root), str(root / index["file"]), "--sha256", index["sha256"]],
    )
    assert review.main() == 2
    streams = capsys.readouterr()
    assert not streams.out and "Invalid release evidence" in streams.err
