"""Export aggregate metrics and same-round differences from verified trials."""

from collections import defaultdict
import csv
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import re
from ..harness.monitoring import matrix_tables as tables
from ..harness.monitoring.evidence import require
from ..harness.monitoring.matrix_traffic import read
from ..harness.monitoring.matrix_export import (
    delta,
    WINDOW_DELTA,
    READER_DELTA,
    hex_value,
    metadata,
)
from .audit import compare_requests, requests
from . import timings
from .plan import validate, workload, PAIRS
from .readback import STAGES as READ_STAGES

STAGES = timings.STAGES
CHANNEL_DELTA = "p50 p95 p99 p100 late_p99 rpc_p99 drain_ms"


def window(row, cell):
    result = row["result"]
    save = result["save"]
    record = tables.window(dict(row, end=row["finish"]), cell)
    record.update(
        tables.numbers(
            row.get("watchdog", {}), "processes max_process reader_processes", "guard_"
        )
    )
    record.update(
        tables.numbers(result["commands"], "pending running cached", "command_")
    )
    record.update(
        tables.numbers(
            save.get("intersections", {}),
            "during outside unsent unfinished",
            "requests_",
        )
    )
    for kind, entry in (
        ("stop_", save["stop"]),
        ("save_", save if cell["offset"] is not None else {}),
    ):
        record.update(
            tables.numbers(
                entry, "sequence version serial size ms late_ms gap_ms", kind
            )
        )
        record.update(
            tables.numbers(entry.get("stages_ms", {}), STAGES, kind + "stage_")
        )
    return record


def split(left, right, sample, control):
    save = left["result"]["save"]
    rows = compare_requests(sample, control, save, save["intersections"])
    for bucket, channels in rows.items():
        for name, values in channels.items():
            require(name in tables.CHANNELS | {"all"}, "wrong channel")
            data = dict(
                **tables.header(left),
                reference=right["item"]["id"],
                reference_run=right["run"],
                group=bucket,
                channel=name,
                ids_sha256=values["ids_sha256"],
            )
            for key in ("saved", "control"):
                q = values[key]
                data.update(tables.distribution(q, key + "_"))
                data.update(tables.distribution(q["late"], key + "_late_"))
                data.update(tables.distribution(q["rpc"], key + "_rpc_"))
            yield data


def recoveries(row):
    result = row["result"]
    for mode, q in result.get("readback", {}).items():
        tables.allowed(mode, {"primary", "backup"})
        horizon = result["coverage"]
        group = horizon["files"][mode]
        tag = dict(**tables.header(row), source=mode)
        yield (
            "readbacks",
            dict(
                **tag,
                **tables.numbers(
                    q, "sequence nodes in_flight limits tokens tracked rss ms total_ms"
                ),
                **tables.numbers(q["stages_ms"], READ_STAGES, "stage_"),
                **tables.numbers(
                    group,
                    "confirmed covered superseded uncovered unknown_replies unknown_coverage rejected unsent reply_after_cut exposure_ms lower_ms age_ms",
                ),
                gap_ms=tables.scalar(horizon["gap_ms"]),
            ),
        )
        for op in group["missing"]:
            require(
                re.fullmatch(
                    r"(?:s|a)/[0-9]+|e/[0-9]+/(?:init|done)|t/(?:meter|alter_add_variable)/[0-9]+",
                    op["id"],
                ),
                "unregistered operation",
            )
            yield (
                "uncovered",
                dict(
                    **tag,
                    operation=op["id"],
                    category=tables.allowed(
                        op["category"], tables.CHANNELS | {"submission"}
                    ),
                    revision=tables.scalar(op["revision"]),
                    age_ms=tables.scalar((horizon["fault"] - op["ack"]) / 1e6),
                ),
            )


def project(spec, rows, roots):
    """Call after independent replay. Never trust previously exported deltas."""
    index = validate(spec, rows)
    plan = workload()
    result = defaultdict(list)
    metrics = {}
    for pair, row in index.items():
        cell = spec["cells"][pair[1]]
        current = metrics[pair] = defaultdict(dict)
        main = window(row, cell)
        result["windows"].append(main)
        current["windows"]["all"] = main
        for record in tables.readers(row):
            name = record["reader"]
            overlap = row["result"]["save"].get("readers", {}).get(name, {})
            record.update(
                tables.numbers(
                    overlap, "first_pages catch_up_pages middle during", "save_"
                )
            )
            result["readers"].append(record)
            current["readers"][name] = record
        for fn in (tables.traffic, tables.interference, recoveries):
            for table, record in fn(row):
                result[table].append(record)
                if table == "channels":
                    current[table][record["channel"]] = record
        if ref := cell["without_save"]:
            control = index[pair[0], ref]
            result["intersection"].extend(
                split(
                    row,
                    control,
                    requests(roots[row["run"]], plan),
                    requests(roots[control["run"]], plan),
                )
            )
    for number in sorted({i for i, _ in index}):
        for a, b in PAIRS:
            if (number, a) not in index:
                continue
            left, right = index[number, a], index[number, b]
            tag = dict(**tables.header(left), reference=b, reference_run=right["run"])
            for table, fields in (
                ("windows", WINDOW_DELTA + " stop_ms save_ms save_gap_ms"),
                ("channels", CHANNEL_DELTA),
                ("readers", READER_DELTA),
            ):
                src = metrics[number, a][table]
                dst = metrics[number, b][table]
                for key in sorted(src.keys() & dst.keys()):
                    result[table + "_pairs"].append(
                        dict(**tag, metric=key, **delta(src[key], dst[key], fields))
                    )
    for table in ("windows", "channels"):
        # (D-C)-(B-A) is an observed same-round contrast, never a sum of tails.
        pairs = {
            (x["round"], x["id"], x["reference"], x["metric"]): x
            for x in result[table + "_pairs"]
        }
        for (number, d, c, key), row in pairs.items():
            base = {
                ("P04", "P03"): ("P02", "P01"),
                ("P08", "P07"): ("P06", "P05"),
                ("P10", "P09"): ("P06", "P05"),
            }.get((d, c))
            if base:
                other = pairs[number, *base, key]
                result[table + "_interaction"].append(
                    dict(
                        round=number,
                        warmup=number == 0,
                        id=d,
                        metric=key,
                        contrast=f"({d}-{c})-({base[0]}-{base[1]})",
                        **{
                            k: v - other[k]
                            if v is not None and other[k] is not None
                            else None
                            for k, v in row.items()
                            if k.endswith("_delta")
                        },
                    )
                )
    return result


def export(spec, manifest, rows, roots, output):
    """One verified export. No job values, paths, raw keys or opaque metadata."""
    output = Path(output).resolve()
    require(not output.exists(), "refusing to overwrite output")
    data = project(spec, rows, roots)
    for row in rows:
        root = roots[row["run"]]
        data["stages"].extend(timings.project(row, root))
        if row["item"]["offset"] is not None:
            events = read(root, "checkpoint")["trace"]["events"]
            data["costs"].append(dict(**tables.header(row), **timings.costs(events)))
    env = manifest["environment"]
    version_info = metadata(
        dict(
            manifest,
            spec=dict(
                manifest["spec"],
                configuration="CAP-008",
                inputs=spec["trials"][0]["plan"],
            ),
        ),
        rows,
    )
    for field in ("case_sha256", "suite_sha256", "checkpoint_sha256", "catalog_sha256"):
        version_info[field] = hex_value(env[field], 64)
    if "suite_tree" in env:
        version_info["suite_tree"] = hex_value(env["suite_tree"], 40)
    output.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=output.parent) as staging:
        temp = Path(staging)
        (temp / "build.json").write_text(
            json.dumps(version_info, indent=2, allow_nan=False) + "\n"
        )
        for name, entries in data.items():
            if not entries:
                continue
            with (temp / f"{name}.csv").open("x", newline="") as stream:
                writer = csv.DictWriter(
                    stream, fieldnames=list(entries[0]), lineterminator="\n"
                )
                writer.writeheader()
                for row in entries:
                    require(
                        row.keys() == entries[0].keys(), "inconsistent export schema"
                    )
                    writer.writerow(row)
        temp.rename(output)
