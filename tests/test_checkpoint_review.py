"""Public aggregates can be verified without access to any child credentials."""

import pytest

from takler_test_suite.checkpoints import review


def dist(n, prefix="", p95=100, p99=120):
    values = dict(
        n=n,
        planned=n,
        actual=n,
        succeeded=n,
        failed=0,
        missing=0,
        p50=10,
        p95=p95,
        p99=p99,
        p100=max(300, p99),
    )
    return {prefix + k: str(v) for k, v in values.items()}


def test_reader_misses_are_reported_and_cannot_pass_as_a_group():
    reader = dict(
        phase="live",
        cancelled="False",
        first_ms="30000",
        catch_up_ms="5000",
        release_ms="5000",
        peak_bytes="1000",
        save_during="1",
        performance="True",
        **dist(10, "steady_"),
    )
    assert not review.readers("P04", {"python-1": reader})
    with pytest.raises(ValueError, match="steady installation"):
        review.readers("P04", {"python-1": dict(reader, save_during="0")})
    with pytest.raises(ValueError, match="reader verdict"):
        review.readers("P04", {"python-1": dict(reader, first_ms="30001")})
    reader.update(first_ms="30001", performance="False")
    assert review.readers("P04", {"python-1": reader}) == ["python-1"]
    with pytest.raises(ValueError, match="missing reader"):
        review.readers("P08", {"python-1": reader})


def test_same_round_recalculation_preserves_empty_fields_and_signs():
    left = dict(run="first", auth="1.2", reader="")
    right = dict(run="second", auth="1.8", reader="450")
    row = dict(reference_run="second", auth_delta="-0.6", reader_delta="")
    review.paired(left, right, row)
    for field, bad in [
        ("reference_run", "other"),
        ("auth_delta", "0.6"),
        ("reader_delta", "0"),
        ("auth_delta", "nan"),
    ]:
        with pytest.raises(ValueError):
            review.paired(left, right, dict(row, **{field: bad}))


def test_primary_and_backup_need_distinct_proofs_of_recoverability():
    w = dict(save_sequence="1", stop_sequence="2")
    main = dict(
        sequence="2",
        nodes="112643",
        confirmed="2352",
        covered="2352",
        uncovered="0",
        age_ms="40",
        exposure_ms="0",
        unknown_replies="0",
        unknown_coverage="0",
        unsent="0",
        reply_after_cut="0",
        rejected="0",
    )
    backup = dict(
        main, sequence="1", covered="2350", uncovered="2", age_ms="50", exposure_ms="39"
    )
    files = dict(primary=main, backup=backup)
    oldest = dict(operation="a/1", age_ms="39")
    newer = dict(operation="s/1", age_ms="21")
    review.files(w, files, dict(backup=[newer, oldest]))
    for missing in ([], [oldest], [oldest, oldest], [newer, dict(oldest, age_ms="38")]):
        with pytest.raises(ValueError):
            review.files(w, files, dict(backup=missing))


def test_service_gates_cannot_average_over_a_missed_channel():
    window = dict(
        traffic_ok="True",
        traffic_within_second="456",
        traffic_receipts="480",
        traffic_reports="960",
        **dist(480, "auth_"),
    )
    lanes = {
        k: dict(
            **dist(n),
            **dist(n, "late_"),
            **dist(n, "rpc_"),
            in_peak=str(n),
            drain_ms="30000",
        )
        for k, n in review.CALLS.items()
    }
    assert review.traffic(window, lanes)
    lanes["meter"].update(p95="501", p99="550", p100="560")
    with pytest.raises(ValueError, match="different traffic verdict"):
        review.traffic(window, lanes)
    window["traffic_ok"] = "False"
    assert not review.traffic(window, lanes)
    lanes["ping"]["late_missing"] = "1"
    with pytest.raises(ValueError, match="population"):
        review.traffic(window, lanes)


def test_stages_follow_the_real_preceding_boundary():
    row = dict(
        stop_sequence="1",
        stop_size="12",
        stop_stage_request="0.5",
        stop_stage_published="2.5",
        save_sequence="",
    )
    stages = []
    for i, name in enumerate(("request", "flush", "published", "outcome", "returned")):
        stages.append(
            dict(
                operation="stop",
                sequence="1",
                stage=name,
                elapsed_ms=str(i),
                wall_ms="1",
                from_stage=stages[-1]["stage"] if stages else "",
            )
        )
    stages[1]["output_bytes"] = "12"
    stages[3].update(success="True", published="True")
    review.check_stages(row, {}, stages)
    for field, bad in [("from_stage", "request"), ("wall_ms", "2"), ("sequence", "2")]:
        altered = stages.copy()
        altered[2] = dict(stages[2], **{field: bad})
        with pytest.raises(ValueError):
            review.check_stages(row, {}, altered)


def test_interaction_is_the_difference_between_two_observed_pairs(tmp_path):
    values = {
        ("2", "P04", "P03", "all"): dict(p99_delta="-4", unused_delta=""),
        ("2", "P02", "P01", "all"): dict(p99_delta="3", unused_delta=""),
    }
    keys = "round,id,metric,contrast,p99_delta,unused_delta\n"
    row = "2,P04,all,(P04-P03)-(P02-P01),-7,\n"
    tables = {"windows": values, "channels": values}
    for name in tables:
        (tmp_path / (name + "_interaction.csv")).write_text(keys + row)
    review.interactions(tmp_path, tables)
    for bad in ("", row + row, row.replace("-7", "7"), row.replace("-7,", "-7,0")):
        (tmp_path / "windows_interaction.csv").write_text(keys + bad)
        with pytest.raises(ValueError):
            review.interactions(tmp_path, tables)


def test_concurrent_cpu_uses_whole_service_interval_and_cold_worker_lifetime():
    from takler_test_suite.checkpoints.timings import costs

    first = dict(
        stage="request",
        raw_ns=100,
        pid=1,
        sequence=1,
        process_cpu_ns=500,
        input_blocks=10,
        output_blocks=11,
    )
    pin = dict(first, stage="pinned", raw_ns=125)
    start = dict(first, stage="process_pool", cold=True, raw_ns=150)
    worker = dict(
        first, stage="prepared", raw_ns=200, process_cpu_ns=40, pid=2, output_blocks=5
    )
    end = dict(
        first, stage="published", raw_ns=250, process_cpu_ns=590, output_blocks=14
    )
    values = costs([first, pin, start, worker, end])
    assert values["combined_cpu_ms"] == pytest.approx(130 / 1e6)
    assert values["combined_output_blocks"] == 8
    assert values["fixed_to_publish_ms"] == 125 / 1e6
    with pytest.raises(ValueError, match="cold"):
        costs([first, pin, dict(start, cold=False), worker, end])


def test_public_costs_do_not_confuse_pin_with_request_start():
    w = dict(
        save_sequence="1",
        save_stage_published="8",
        save_stage_pinned="3",
        save_stage_request="1",
    )
    row = dict(request_to_publish_ms="7", fixed_to_publish_ms="5")
    for unit in ("cpu_ms", "input_blocks", "output_blocks"):
        row.update(
            {"service_" + unit: "1", "worker_" + unit: "4", "combined_" + unit: "5"}
        )
    review.check_costs(w, [row])
    with pytest.raises(ValueError, match="publication duration"):
        review.check_costs(w, [dict(row, fixed_to_publish_ms="7")])
    with pytest.raises(ValueError, match="process counters"):
        review.check_costs(w, [dict(row, combined_cpu_ms="4")])


@pytest.mark.parametrize("repeat", [None, [0, "P04"], [3, "P10"]])
def test_original_and_supplementary_counts_are_not_interchangeable(repeat):
    spec = review.specification(repeat=repeat)
    warmups = sum(t["warmup"] for t in spec["trials"])
    header = dict(
        repeat=repeat,
        scope="repeat" if repeat else "formal",
        warmups=warmups,
        trials=len(spec["trials"]) - warmups,
        inputs=spec["trials"][0]["plan"],
        matrix=spec["matrix"],
        operator=spec["monitor_identity"],
        configuration="CAP-008",
        **{k: spec[k] for k in ("clock", "logging", "tls")},
    )
    assert review.check_build(header) == spec
    for key, bad in (
        ("warmups", warmups + 1),
        ("trials", 0 if header["trials"] else 1),
        ("scope", "pilot"),
        ("clock", "UTC"),
    ):
        with pytest.raises(ValueError, match="wrong batch"):
            review.check_build(dict(header, **{key: bad}))
