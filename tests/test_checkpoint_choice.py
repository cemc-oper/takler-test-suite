from collections import Counter
import json

import pytest

from takler_test_suite.checkpoints import batch, choice, compare, plan


@pytest.fixture(scope="module")
def spec():
    return batch.schedule()


def pairs(spec):
    for trial in spec["trials"]:
        key, n = trial["id"], trial["round"]
        if not n:
            continue
        row = dict(cell=key, round=n)
        for side, ms in (("python", 1000), ("reuse", 900)):
            data = dict(
                run=f"{key}-{n}-{side}",
                passed=True,
                gates=dict(rss_bytes=1000, lock=1.0, reader=100.0),
            )
            if trial["offset"] is not None:
                data["publish_ms"] = ms
            row[side] = data
        yield row


def test_balanced_schedule_and_complete_denominator(spec):
    events = list(choice.order(spec))
    assert len(events) == 80 and len(set((a, b["index"]) for a, b in events)) == 80
    first = Counter((b["id"], a) for a, b in events[::2])
    assert len(first) == 20 and set(first.values()) == {2}
    assert all(events[k][1] == events[k + 1][1] for k in range(0, 80, 2))
    assert [t for s, t in events if s == "python"] == spec["trials"]
    score, rows = choice.decide(list(pairs(spec)), spec["eligibility"])
    assert score["median_improvement"] == 0.1 and score["performance_eligible"]
    assert score["not_slower"] == {key: 3 for key in spec["eligibility"]["save_groups"]}
    assert len(rows) == 3 * len(plan.IDS)


@pytest.mark.parametrize(
    "key,boundary", [("lock", 6), ("reader", 110), ("rss_bytes", 1100)]
)
def test_medians_and_maxima_are_distinct(spec, key, boundary):
    data = list(pairs(spec))
    group = [d for d in data if d["cell"] == "P02"]
    group[0]["reuse"]["gates"][key] = boundary + 1
    group[1]["reuse"]["gates"][key] = boundary
    score, rows = choice.decide(data, spec["eligibility"])
    (metric,) = [r for r in rows if r["cell"] == "P02" and r["metric"] == key]
    assert metric["reuse_max"] == boundary + 1 and score["performance_eligible"]
    group[1]["reuse"]["gates"][key] = boundary + 1
    score, _ = choice.decide(data, spec["eligibility"])
    assert not score["performance_eligible"]
    assert score["regressions"] == [dict(cell="P02", metric=key)]


@pytest.mark.parametrize("cause", ["single_gate", "local_loss", "overall_loss"])
def test_ineligibility_does_not_depend_on_other_fast_trials(spec, cause):
    data = list(pairs(spec))
    if cause == "single_gate":
        data[0]["python"]["passed"] = False
    elif cause == "local_loss":
        for d in data:
            if d["cell"] == "P08" and d["round"] != 1:
                d["reuse"]["publish_ms"] = 1001
    else:
        for d in data:
            if "publish_ms" in d["reuse"]:
                d["reuse"]["publish_ms"] = 901
    score, _ = choice.decide(data, spec["eligibility"])
    assert not score["performance_eligible"]


@pytest.mark.parametrize(
    "damage", ["omit", "reuse", "shift", "no_save", "missing_metric", "nan"]
)
def test_inconsistent_saved_pair_is_an_error(spec, damage):
    data = list(pairs(spec))
    row = next(d for d in data if d["cell"] == "P02")
    if damage == "omit":
        data.pop()
    elif damage == "reuse":
        row["reuse"]["run"] = row["python"]["run"]
    elif damage == "shift":
        row["round"] = 0
    elif damage == "no_save":
        row["reuse"].pop("publish_ms")
    elif damage == "missing_metric":
        row["reuse"]["gates"].pop("reader")
    else:
        row["reuse"]["publish_ms"] = float("nan")
    with pytest.raises(ValueError):
        choice.decide(data, spec["eligibility"])


def test_received_path_is_checked_for_both_saves(tmp_path):
    def write(name, data):
        (tmp_path / (name + ".json")).write_text(json.dumps(data))

    write("validation", dict(policy="reuse"))
    events = [
        dict(
            stage="validated",
            sequence=i,
            validation="reuse",
            validated_rows=1243,
            reused_rows=111400,
        )
        for i in (1, 2)
    ]
    for source in ("primary", "backup"):
        write("readback-" + source, dict(held=True, restored=1, loaded=2, end=3))
    write("checkpoint", dict(trace=dict(events=events)))
    assert (
        compare.proof(tmp_path, "reuse", dict(offset=1))["stop_reused_rows"] == 111400
    )
    events[0]["reused_rows"] = 0
    events[0]["validated_rows"] = 112643
    write("checkpoint", dict(trace=dict(events=events)))
    with pytest.raises(ValueError):
        compare.proof(tmp_path, "reuse", dict(offset=1))


def test_pilot_retains_its_original_index_and_verifies_actual_order(monkeypatch):
    spec = batch.schedule(calibrate="P08")
    (item,) = spec["trials"]
    assert item["index"] > 0
    header = dict(spec=spec, environment={}, started={"ns": 1})
    runs = {}
    for i, (policy, _) in enumerate(choice.order(spec)):
        point = dict(
            item=item,
            run=policy,
            begin=2 + i * 2,
            end=3 + i * 2,
            environment=compare.fingerprint({}),
        )
        runs[policy] = (dict(**header, policy=policy), [point], {policy: policy})
    monkeypatch.setattr(compare, "proof", lambda *args: {})
    proof = compare.receipts(header, runs)
    assert len(proof) == 2 and len({q["first"] for q in proof.values()}) == 1
    for _, (manifest, records, paths) in runs.items():
        records[0]["begin"] = 1
    with pytest.raises(ValueError):
        compare.receipts(header, runs)


def test_recheck_public_pairing_can_detect_changed_decision(
    monkeypatch, tmp_path, spec
):
    evidence = {}
    data = {"python": {}, "reuse": {}}
    previous = None
    for i, (side, item) in enumerate(choice.order(spec)):
        k, n = item["id"], item["round"]
        run = f"{k}-{n}-{side}"
        row = dict(run=run, passed=True, gates={"lock_ms": 1.0, "rss_bytes": 100})
        point = dict(first=side if not i % 2 else previous, run=run)
        previous = side
        for op in ("stop", "window"):
            if op == "window":
                if item["offset"] is None:
                    continue
                row["publish_ms"] = 100 if side == "python" else 50
            reused = 100 if side == "reuse" else 0
            point[op + "_validated_rows"] = 112643 - reused
            point[op + "_reused_rows"] = reused
        data[side][k, n] = row
        evidence[side, k, n] = point
    for policy in data:
        folder = tmp_path / policy
        folder.mkdir()
        (folder / "build.json").write_text('{"repeat":null}')
    monkeypatch.setattr(choice, "measurements", lambda p: data[p.name])
    original = choice.summarize(tmp_path, spec, evidence)
    assert original == choice.review_public(tmp_path)
    path = tmp_path / "decision.json"
    path.write_text("{}")
    with pytest.raises(ValueError, match="decision.json"):
        choice.review_public(tmp_path)
    path = tmp_path / "pairs.csv"
    path.write_text(path.read_text().replace("112543", "112542", 1))
    with pytest.raises(ValueError, match="counts"):
        choice.review_public(tmp_path)
