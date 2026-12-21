import json
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from takler_test_suite.harness.runtime import RunError
from takler_test_suite.recovery import capacity as cap


def receipts():
    paths = [f"/test/job{i}" for i in range(46)]
    ready = dict(paths=paths, generations=["gen"] * len(paths))
    items = [
        dict(
            id=i,
            attempt="unique-" + str(i),
            generation="gen",
            tries=1,
            path=paths[i + 5],
        )
        for i in cap.POSITIONS
    ]
    return dict(
        ready=ready,
        receipts=items,
        commands=[
            dict(item, outcome="lost" if item["id"] == 1 else "ok") for item in items
        ],
    )


@pytest.mark.parametrize(
    "key",
    [
        "attempt",
        "path",
        "tries",
        "generation",
        "outcome",
        "duplicate",
        "collision",
        "missing",
    ],
)
def test_in_flight_set_is_taken_from_the_external_receipts(key):
    data = receipts()
    result = cap.identities(data)
    assert [r["id"] for r in result.values()] == [1, *range(21, 37)]
    if key == "duplicate":
        data["receipts"].append(data["receipts"][0].copy())
    elif key == "collision":
        data["receipts"][3]["attempt"] = data["commands"][3]["attempt"] = data[
            "receipts"
        ][0]["attempt"]
    elif key == "missing":
        data["receipts"].pop()
    else:
        data["commands"][0][key] = "different"
    with pytest.raises(RunError):
        cap.identities(data)


def test_refuse_open_or_linked_checkpoint(tmp_path):
    file = tmp_path / "test.check"
    file.write_bytes(b"test")
    file.chmod(0o600)
    assert len(cap.checksum(file)) == 64
    link = tmp_path / "test.check.b"
    link.symlink_to(file)
    with pytest.raises(RunError):
        cap.checksum(link)
    file.chmod(0o644)
    with pytest.raises(RunError):
        cap.checksum(file)


def test_callback_rejection_must_be_an_attempt_mismatch():
    target = SimpleNamespace(run_command_complete=Mock())
    with pytest.raises(ValueError, match="stale"):
        cap.reject(target, "/a", "bad")
    target.run_command_complete.side_effect = RuntimeError("wrong error")
    with pytest.raises(RuntimeError, match="wrong error"):
        cap.reject(target, "/a", "bad")
    target.run_command_complete.side_effect = cap.AttemptMismatchError("stale")
    cap.reject(target, "/a", "bad")


def write(path, data):
    path.write_text(json.dumps(data))


@pytest.fixture
def batch(tmp_path, monkeypatch):
    monkeypatch.setattr(cap, "read", lambda folder: receipts())
    root = tmp_path / "batch"
    pairs = tmp_path / "pairs"
    trials = [None] * 64
    for i in range(4):
        k = i * 16 + 15
        run = "cap-006-" + str(i).zfill(8)
        trials[k] = dict(run=run, round=i, warmup=i == 0, window="faults")
        folder = root / f"{k:02d}-faults" / run
        folder.mkdir(parents=True)
        file = folder / "fault.check"
        p = pairs / str(i)
        p.mkdir(parents=True)
        for f, value in (
            (file, str(i)),
            (p / "state.check.b", str(i)),
            (p / "state.check", "new" + str(i)),
        ):
            f.write_text(value)
            f.chmod(0o600)
        for j, mode in enumerate(cap.MODES):
            report = dict(
                pid=42 + j,
                run=run,
                source=mode,
                original=cap.checksum(file),
                primary=cap.checksum(p / "state.check"),
                unknown=1,
                flight=16,
                stale=2,
                wrong=17,
                initialized=17,
                completed=17,
                duplicate=17,
                released=1,
                outcomes=[
                    dict(
                        position=r["id"],
                        attempt=r["attempt"],
                        generation="gen",
                        path=r["path"],
                        status="complete",
                        occupied=int(r["id"] != 1),
                    )
                    for r in reversed(receipts()["receipts"])
                ],
            )
            write(p / (mode + ".json"), report)
    root.chmod(0o700)
    pairs.chmod(0o700)
    for p in pairs.iterdir():
        p.chmod(0o700)
    write(root / "summary.json", dict(trials=trials))
    return root, pairs


@pytest.mark.parametrize(
    "damage", ["release", "stale", "generation", "pid", "source", "main", "run"]
)
def test_private_recount_requires_all_rounds_and_sources(batch, damage):
    root, pairs = batch
    rows = list(cap.review(root, pairs))
    assert len(rows) == 4 * 3 * 17 and sum(r["role"] == "unknown" for r in rows) == 12
    assert all(
        "attempt" not in r and "generation" not in r and "path" not in r for r in rows
    )
    folder = pairs / "2"
    record = folder / "corrupt.json"
    q = json.loads(record.read_bytes())
    if damage == "release":
        q["outcomes"][0]["occupied"] = 0
    elif damage == "generation":
        q["outcomes"][-1]["generation"] = "changed"
    elif damage == "pid":
        q["pid"] = 42
    elif damage == "main":
        (folder / "state.check").write_text("changed")
    elif damage == "source":
        q["source"] = "primary"
    else:
        q[damage] = 0
    write(record, q)
    with pytest.raises(RunError):
        list(cap.review(root, pairs))
