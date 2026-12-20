"""Freeze S5 pairings separately from the S4 workload and reader templates."""

import argparse
import csv
import json

from ..harness.monitoring.evidence import require
from ..harness.monitoring.qualification import CONFIG, digest, monitoring
from ..paths import ASSETS
from ..schedule.plan import inputs, fingerprint

MATRIX = ASSETS / "checkpoints/matrix.csv"
INPUT = "593aa52f433e06a817f0a0ec9d47144d2fae9cf5e7d27eae99b4ade5332febd1"
PROFILE = ("M03", "M03", "M04", "M04", "M03", "M03", "M18", "M18", "M15", "M15")
IDS = tuple(f"P{i:02d}" for i in range(1, 11))
BLOCKS = (IDS[:4], IDS[4:])
PAIRS = (
    ("P02", "P01"),
    ("P04", "P03"),
    ("P03", "P01"),
    ("P04", "P02"),
    ("P06", "P05"),
    ("P08", "P07"),
    ("P07", "P05"),
    ("P08", "P06"),
    ("P10", "P09"),
    ("P09", "P05"),
    ("P10", "P06"),
    ("P07", "P09"),
    ("P08", "P10"),
)


def cells(path=MATRIX):
    require(digest(path) == INPUT, "changed checkpoint matrix")
    with path.open() as stream:
        rows = list(csv.DictReader(stream))
    templates = {r["id"]: r for r in monitoring()}
    require([r["id"] for r in rows] == list(IDS), "missing matrix row")
    result = {}
    for raw, name in zip(rows, PROFILE, strict=True):
        template = templates[name]
        for key in (
            "workload",
            "start",
            "transport",
            "python",
            "go",
            "tui",
            "warmups",
            "trials",
        ):
            require(raw[key] == str(template[key]), "changed S4 profile")
        offset = raw["save_offset_s"]
        cell = dict(
            template,
            id=raw["id"],
            reference=raw["without_monitor"].replace("-", ""),
            offset=None if offset == "-" else int(offset),
            block=raw["block"],
            cell=raw["cell"],
            without_save=raw["without_save"].replace("-", ""),
            single_cold=raw["single_cold"].replace("-", ""),
        )
        result[cell["id"]] = cell
    return result


def workload():
    plan = inputs("mixed")
    require(
        fingerprint(plan) == CONFIG["plans"]["mixed"]
        and CONFIG["seed"] == 20261216
        and plan["interval"] == 10
        and plan["seconds"] == 60
        and len(plan["rows"]) == 480
        and plan["leaves"] + plan["ancestors"] + 1 == 112643,
        "changed mixed inputs",
    )
    return plan


def specification(*, repeat=None):
    profile = cells()
    plan = workload()
    if repeat is not None:
        require(
            isinstance(repeat, list)
            and len(repeat) == 2
            and type(repeat[0]) is int
            and repeat[0] in range(4)
            and repeat[1] in IDS,
            "invalid repeat",
        )
    trials = []
    for number in range(4):
        order = []
        for block in BLOCKS:
            if repeat and (repeat[0] != number or repeat[1] not in block):
                continue
            # Alternate the saving and non-saving sides and rotate reader order.
            pairs = [block[i : i + 2] for i in range(0, len(block), 2)]
            for pair in pairs[number % len(pairs) :] + pairs[: number % len(pairs)]:
                order.extend(pair if number % 2 == 0 else reversed(pair))
        for key in order:
            trials.append(
                dict(
                    index=len(trials),
                    id=key,
                    round=number,
                    warmup=number == 0,
                    plan=CONFIG["plans"]["mixed"],
                    offset=profile[key]["offset"],
                )
            )
    return dict(
        matrix=INPUT,
        seed=CONFIG["seed"],
        clock=CONFIG["clock"],
        logging=CONFIG["logging"],
        tls=CONFIG["tls"],
        transport="grpc",
        monitor_identity=CONFIG["monitor_identity"],
        cold_lead_ms=CONFIG["cold_lead_ms"],
        seconds=plan["seconds"],
        limits=dict(CONFIG["resources"]),
        cells=profile,
        repeat=repeat,
        trials=trials,
    )


def validate(spec, rows, *, partial=False):
    require(
        fingerprint(spec) == fingerprint(specification(repeat=spec["repeat"])),
        "changed manifest",
    )
    plan = spec["trials"]
    require(
        len(rows) <= len(plan) if partial else len(rows) == len(plan),
        "incomplete trial set",
    )
    runs = set()
    previous = 0
    environment = None
    for item, row in zip(plan, rows):
        environment = environment or row["environment"]
        require(
            fingerprint(item) == fingerprint(row["item"])
            and row["environment"] == environment
            and environment
            and row["run"] not in runs
            and previous <= row["begin"] < row["end"],
            "duplicate run, overlapping windows or mixed inputs",
        )
        previous = row["end"]
        runs.add(row["run"])
    return {(r["item"]["round"], r["item"]["id"]): r for r in rows}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repeat", nargs=2, metavar=("ROUND", "CELL"))
    repeat = parser.parse_args().repeat
    print(
        json.dumps(
            specification(repeat=[int(repeat[0]), repeat[1]] if repeat else None),
            indent=2,
        )
    )
