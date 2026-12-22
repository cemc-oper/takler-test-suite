from hashlib import sha256
import json

import pytest

from takler_test_suite.harness.benchmark_evidence import check_csv, installation, pinned
from takler_test_suite.harness.benchmark_pages import (
    CORE,
    IDENTITY,
    costs,
    page,
    publication,
)
from takler_test_suite.harness.benchmark_review import (
    bound_key,
    bucket,
    decisions,
    index,
    match,
    repeat_order,
)


def series():
    for trial in range(5):
        for role in ("s6-python", "s6-combined"):
            time = 100 if role == "s6-python" else 80
            yield dict(
                phase="measure",
                trial=trial,
                warmup=trial == 0,
                role=role,
                side="",
                operation="show",
                group="summary",
                transport="grpc",
                extra=0,
                cache="reuse",
                sample=f"{role}-{trial}",
                valid=True,
                wall_ns=time,
                cpu_ns=30,
                rss_kib=200,
                first_ns=10,
                service_ns=20,
            )


@pytest.mark.parametrize(
    "change",
    [
        "missing",
        "warmup",
        "phase",
        "role",
        "invalid",
        "reuse",
        "shape",
        "bool",
        "duplicate",
    ],
)
def test_do_not_borrow_observations(change):
    rows = list(series())
    if change == "missing":
        rows.pop()
    elif change == "duplicate":
        rows.append(rows[0])
    else:
        rows[0].update(
            dict(
                warmup=dict(warmup=False),
                phase=dict(phase="control"),
                role=dict(role="s5-go"),
                invalid=dict(valid=False),
                reuse=dict(sample=rows[-1]["sample"]),
                shape=dict(extra=80),
                bool=dict(trial=False),
            )[change]
        )
    with pytest.raises(ValueError):
        index(rows, "measure")


def test_same_server_pair_and_bounds():
    pairs = list(match(index(list(series()), "measure"), "measure"))
    assert len(pairs) == 20 and all(r["trial"] for r in pairs)
    wall = [r for r in pairs if r["metric"] == "wall_ns"]
    assert all(r["case"] == "P01" and r["saving"] == 20 for r in wall)
    key = bound_key(wall[0])
    assert json.loads(key) == [
        "s5-python",
        "wall_ns",
        0,
        "grpc",
        "reuse",
        "show",
        "summary",
    ]

    def decision(bound):
        (result,) = decisions(wall, {key: bound})
        return result["decision"]

    assert decision(20) == "unconfirmed"
    assert decision(19) == "lower"
    wall[0]["saving"] = wall[2]["saving"] = -1
    assert decision(1) == "unconfirmed"
    wall[3]["saving"] = -10
    assert decision(0) == "higher"
    wall[2]["trial"] = 0
    with pytest.raises(ValueError, match="formal"):
        decision(0)


def test_repeat_order_and_selection():
    row = next(iter(series()))
    pairs = list(match(index(list(series()), "measure"), "measure"))
    targets = {bucket(pairs[0])}
    main = [dict(row, sample=f"q00{i}-0", cache="fresh") for i in range(2)]
    rows = [dict(sample=f"r00{i}-{step}") for i in (1, 0) for step in (0, 1)]
    repeat_order(main, rows, targets)
    with pytest.raises(ValueError):
        repeat_order(main, rows[::-1], targets)


@pytest.mark.parametrize(
    "change", ["cursor", "id", "index", "bytes", "complete", "scope", "size", "elapsed"]
)
def test_wrong_wire_page(change):
    identity = ["s", "q", "snap", 4, "now", "then", ""]
    wire = dict(
        zip(IDENTITY, identity, strict=True),
        kind="page",
        schema_version=1,
        page_index=2,
        next_cursor=None,
        complete=True,
        nodes=[{}],
        total_nodes=100101,
    )
    raw = json.dumps(wire).encode()
    info = dict(
        request=dict(
            kind="page_request",
            schema_version=1,
            scope_path="/",
            flow_name=None,
            depth=None,
            field_groups=["summary"],
            cursor="prev",
        ),
        elapsed_ns=1234,
        size=len(raw),
        sha256=sha256(raw).hexdigest(),
    )
    assert page(info, raw, 2, "prev", identity, True) == wire
    if change == "bytes":
        raw = raw.replace(b"snap", b"snip")
    elif change == "id":
        identity[2] = "foreign"
    elif change == "scope":
        info["request"]["scope_path"] = "/x"
    elif change == "size":
        info["size"] += 1
    elif change == "elapsed":
        info["elapsed_ns"] = 0
    with pytest.raises(ValueError):
        page(
            info,
            raw,
            1 if change == "index" else 2,
            None if change == "cursor" else "prev",
            identity,
            change != "complete",
        )


@pytest.mark.parametrize(
    "change",
    [
        "wrong_lib",
        "legacy",
        "fallback",
        "count",
        "program",
        "python",
        "diagnostic",
        "missing",
    ],
)
def test_actual_receiver_not_only_installed_packages(change):
    cell = dict(client="combined", phase="measure")
    modules = {
        "takler._native.query": "binding",
        "takler.client.query_client": "reader",
    }
    env = dict(
        cli=dict(path="cli"),
        probe=dict(
            program=dict(path="new"),
            origins=modules,
            packages={
                "takler": dict(entry=dict(path="main")),
                CORE: dict(library=dict(path="lib")),
            },
        ),
    )
    identity = ["s", "q", "snap", 4, "now", "then", ""]
    tally = dict(source="combined", python_pages=0, native_pages=49, fallback_pages=0)
    result = dict(
        zip(IDENTITY, identity, strict=True), nodes=100101, scope="/", usage=tally
    )
    pub = dict(
        executable="new",
        command="cli",
        modules={**modules, "takler": "main", CORE + "." + CORE: "lib"},
        results=[result],
        timings=[],
    )
    data = dict(
        client="combined",
        identity=identity,
        receipt=pub,
        command=[
            "new",
            "-IB",
            "summary_command.py",
            "receipt",
            "measure",
            "show",
            "--host",
            "127.0.0.1",
            "--port",
            "1",
        ],
    )

    def check():
        return publication(cell, data, {"s6-combined": env}, {}, 49)

    assert check() == tally
    if change == "wrong_lib":
        pub["modules"][CORE + "." + CORE] = "old"
    elif change == "legacy":
        pub["modules"]["takler_summary_kernel"] = "legacy"
    elif change == "fallback":
        tally["fallback_pages"] = 1
    elif change == "count":
        tally["native_pages"] = 48
    elif change == "program":
        pub["executable"] = "other"
    elif change == "python":
        tally["source"] = "python"
    elif change == "diagnostic":
        pub["timings"].append(["node", 1])
    else:
        pub["results"] = []
    with pytest.raises(ValueError):
        check()


def test_require_pinned_installation_and_tables(tmp_path):
    src = tmp_path / "reference"
    src.write_bytes(b"{}")
    with pytest.raises(ValueError, match="Changed"):
        pinned(src, "0" * 64)
    with pytest.raises(ValueError, match="installation"):
        installation(
            {"inputs": {"s6-server": "other"}},
            {"installed": sha256(b"{}").hexdigest()},
            True,
        )
    src.write_text("trial,metric\n1,4\n2,5\n")
    rows = [dict(trial=1, metric=4), dict(trial=2, metric=5)]
    check_csv(src, rows)
    for bad in (rows[:1], rows + rows, rows[::-1] + rows[:1], [rows[0]] * 2):
        with pytest.raises(ValueError):
            check_csv(src, bad)


def test_count_only_expected_failures():
    sample = dict(begin=1, end=3, wall_ns=2, cpu_s=0.15, rss_kib=100, exit=1)
    assert costs(sample, 1)["cpu_ns"] == 150000000
    with pytest.raises(ValueError):
        costs(sample)
    with pytest.raises(ValueError):
        costs(dict(sample, exit=0, wall_ns=3))
