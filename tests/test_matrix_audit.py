"""Negative controls for offline CAP-007 evidence. No service is started here."""

from copy import deepcopy
from hashlib import sha256
import json

import pytest

from takler_test_suite.harness.monitoring import matrix_audit as audit
from takler_test_suite.harness.monitoring import matrix_proof as proof
from takler_test_suite.harness.monitoring import matrix_readers as readers
from takler_test_suite.harness.monitoring import matrix_traffic as traffic
from takler_test_suite.harness.monitoring import matrix_views as views
from takler_test_suite.replay.driver import operations
from takler_test_suite.replay.ledger import Ledger
from takler_test_suite.replay.samples import WRITE


def test_late_input_stays_in_denominator_even_if_the_summary_is_recalculated():
    plan = dict(steps=[[n, n, WRITE] for n in range(3)], reads=[])
    ledger = Ledger(operations(plan), 0)
    for i, row in enumerate(ledger.rows.values()):
        sent = row["due"] + (2 if i == 2 else 0.001)
        row.update(
            sent=sent,
            finished=sent + 0.002,
            outcome="ok",
            receipt=dict(flag=0, service_started=sent, service_finished=sent + 0.001),
        )
    assert (
        traffic.plan_eps(plan, ledger.export()).summary()["channels"]["local_write"][
            "over_one_second"
        ]
        == 1
    )
    ledger.rows.pop("step-2")
    with pytest.raises(ValueError, match="missing scheduled"):
        traffic.plan_eps(plan, ledger.export())


def test_identical_version_but_changed_field_rejected_without_value(tmp_path):
    reference = tmp_path / "reference"
    installed = tmp_path / "actual"
    item = [
        "put",
        [
            "/task",
            "/",
            [],
            ["task", "task", "example", "queued", False, "g", None],
            [[], [], [], []],
        ],
        None,
        None,
    ]
    data = json.dumps(item).encode() + b"\n"
    reference.write_bytes(data)
    installed.write_bytes(data)
    expected = sha256(data).hexdigest()
    views.same_bytes(reference, installed, expected)
    item[1][3][4] = 0
    installed.write_text(json.dumps(item) + "\n")
    with pytest.raises(ValueError, match="/task/summary/4: different type"):
        views.same_bytes(reference, installed, expected)
    item[1][3][4] = "private-value"
    installed.write_text(json.dumps(item) + "\n")
    with pytest.raises(ValueError) as err:
        views.same_bytes(reference, installed, expected)
    assert "private-value" not in str(err.value)


def test_one_reader_missing_a_required_end_pin(tmp_path):
    (tmp_path / "reference.json").write_text("[{}]")
    sample = [
        dict(monitor_id=reader, label=tag, ref=0)
        for reader in ("a", "b", "c", "d")
        for tag in ("V", "t20", "t40", "end", "next")
        if (reader, tag) != ("b", "end")
    ]
    with pytest.raises(ValueError, match="missing reference"):
        views.samples(
            tmp_path,
            dict(workload="mixed"),
            dict(nodes=3),
            dict(samples=sample),
            {},
            dict.fromkeys("abcd"),
        )


def test_backlog_is_split_at_actual_first_install_and_keeps_newer_changes():
    def update(tree, sequence, ns):
        return dict(position=dict(tree=tree, observation=sequence), ns=ns)

    batches = [dict(target=[4, 1], ns=2, session_id="s", selection_hash="h")]
    history = [
        dict(target=[4, 2], ns=5),
        dict(target=[5, 2], ns=6),
        dict(target=[5, 3], ns=11),
    ]
    installed = [update(4, 1, 8), update(5, 3, 17)]
    result = proof.progress("test", batches, installed, history, None)
    assert (
        result["backlog"] == 2
        and result["changes"] == 3
        and result["tree_changes"] == 1
    )
    assert result["catch_up_ms"] == 9e-6 and result["oldest_ms"] == 3e-6
    assert result["steady"]["actual"] == 1 and result["steady"]["p100"] == 6e-6
    with pytest.raises(ValueError, match="stopped early"):
        proof.progress("test", batches, installed[:1], history, None)
    empty = proof.progress(
        "test", batches, installed, history[:-1] + [dict(target=[5, 3], ns=7)], None
    )
    assert empty["steady"] is None


def transaction():
    digest = dict(count=2, size=100, sha256="0" * 64)
    head = dict(
        batch_id="b",
        source=None,
        target=[1, 0],
        ns=2,
        first_ready=8,
        last_ready=8,
        pages=1,
        page_rows=[[0, 2, True]],
        proof=digest,
        reserved=65536,
        build_start=5,
        build_end=6,
        worker_cpu=1,
    )
    calls = [
        dict(op="open", result="batch", begin=1, end=3, batch_id="b"),
        dict(op="page", begin=4, end=9, reply=120, batch_id="b"),
        dict(
            op="ack",
            result="acked",
            begin=12,
            end=14,
            position=[1, 0],
            proof=deepcopy(digest),
            batch_id="b",
        ),
        dict(op="close", result="closed", begin=15, end=18),
    ]
    return head, calls


def test_corrupted_batch_or_ack():
    head, calls = transaction()
    assert len(proof.transactions([head], calls, False)["b"]) == 3
    calls[2]["proof"]["count"] = 1
    with pytest.raises(ValueError, match="acknowledgement"):
        proof.transactions([head], calls, False)
    head, calls = transaction()
    head["page_rows"][0][0] = 1
    with pytest.raises(ValueError, match="page order"):
        proof.transactions([head], calls, False)
    head, calls = transaction()
    with pytest.raises(ValueError):
        proof.transactions([head], calls[:-2] + calls[-1:], False)


def test_single_bad_reader_and_no_synthetic_zero():
    normal = dict(
        release_ms=20,
        peak_bytes=100,
        cancelled=False,
        first_ms=31000,
        catch_up_ms=1,
        steady=None,
    )
    assert not readers.performance(normal, 1)
    assert readers.performance(normal, 4)
    normal["steady"] = dict(p95=900, p99=2001, p100=2100)
    assert not readers.performance(normal, 4)
    assert not readers.performance(dict(normal, cancelled=True, release_ms=5001), 4)


def test_reject_nonfinite_or_missing_measurement():
    for series in ([], [1], [-1, 100], [float("nan"), 3], [1, float("inf")]):
        with pytest.raises(ValueError):
            traffic.series(series, planned=2)
    assert traffic.series([1, 2, 2, 0])["worst"] == 1


def test_resource_sampling_has_its_own_receipt(tmp_path):
    def write(indices):
        values = [
            dict(
                index=i,
                available=2**36,
                free=2**40,
                rss=0,
                processes=[],
                ns=(i + 1) * 10**9,
                swap_growth=0,
                clock=audit.CONFIG["clock"],
            )
            for i in indices
        ]
        data = "".join(json.dumps(row) + "\n" for row in values).encode()
        (tmp_path / "resources.jsonl").write_bytes(data)
        (tmp_path / "resources-end.json").write_text(
            json.dumps(
                dict(
                    ns=10**10,
                    clock=audit.CONFIG["clock"],
                    samples=len(values),
                    returncode=0,
                    sha256=sha256(data).hexdigest(),
                )
            )
        )

    write([0, 1, 2])
    assert audit.resource_samples(tmp_path)[1]["indexed"]
    with (tmp_path / "resources.jsonl").open("a") as stream:
        stream.write("\n")
    with pytest.raises(ValueError):
        audit.resource_samples(tmp_path)
    write([0, 2])
    with pytest.raises(ValueError, match="missing host sample"):
        audit.resource_samples(tmp_path)
    (tmp_path / "resources-end.json").unlink()
    with pytest.raises(FileNotFoundError):
        audit.resource_samples(tmp_path)


def test_reuse_requires_same_identity_and_same_full_projection():
    base = dict(
        batch_id="a",
        monitor_id=1,
        shared_pin=False,
        target=[2, 3],
        selection_hash="group",
        proof=dict(count=1),
        source=None,
        owner=42,
        build_start=2,
        build_end=4,
    )
    reused = dict(
        batch_id="b",
        monitor_id=2,
        shared_pin=True,
        target=[2, 3],
        selection_hash="group",
        proof=dict(count=1),
        source=None,
        owner=42,
        reused_from="a",
        first_ready=6,
    )

    def check(**changes):
        return audit.service(
            dict(
                controls={
                    "monitor-begin": dict(ns=1, cpu_ns=0),
                    "monitor-close": dict(rss_kib=1),
                },
                resources=[[2, 0, 2, [1, 2]], [8, 0, 0, []]],
                published=[dict(ns=1, start=1, pending=0, largest=0)],
                batches=[dict(reused, **changes), base],
                requests=[],
            ),
            {1: [dict(start_ticks=1, rss_bytes=1, fds=5, threads=2)]},
            dict(pid=1),
            dict(ns=9, cpu_ns=2),
            {"one": dict(release_ms=1), "two": dict(release_ms=1)},
        )

    assert check()["builders"] == 1
    for key, value in dict(
        owner=1,
        target=[2, 4],
        proof=dict(count=0),
        shared_pin=False,
        selection_hash="other",
        first_ready=3,
        source=[1, 2],
        monitor_id=1,
    ).items():
        with pytest.raises(ValueError, match="different baseline"):
            check(**{key: value})


def test_only_safe_error_on_missing_trial(tmp_path, capsys):
    secret = "local-secret-unknown"
    assert audit.main(["M04", "--runs-dir", str(tmp_path / secret)]) == 2
    captured = capsys.readouterr()
    assert secret not in captured.out and not captured.err
    assert json.loads(captured.out)["evidence"] == "incomplete"
