"""Frozen tree, pairing, startup order and engineering targets for full monitoring."""

from collections import Counter
import csv
import hashlib
import tomllib

from ...paths import ASSETS
from ...replay.samples import SAMPLES, SEED, load
from ...schedule.plan import inputs, fingerprint
from ..forecast import REQUIREMENTS
from .evidence import require

DIRECTORY = ASSETS / "full_monitor"
CONFIG = tomllib.loads((DIRECTORY / "qualification.toml").read_text())


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def matrix(name, expected, directory):
    path = directory / name
    require(digest(path) == CONFIG[expected], f"changed matrix {name}")
    with path.open(newline="") as stream:
        return list(csv.DictReader(stream))


def monitoring(directory=DIRECTORY):
    require(
        digest(SAMPLES / "manifest.json") == CONFIG["samples_sha256"],
        "different samples",
    )
    _, shape, plans = load()
    require(
        CONFIG["seed"] == SEED
        and shape["tasks"] == CONFIG["leaves"]
        and shape["groups"] == CONFIG["ancestors"],
        "tree changed",
    )
    for name, expected in CONFIG["plans"].items():
        plan = plans[name] if name in plans else inputs(name)
        require(fingerprint(plan) == expected, f"input changed for {name}")
    rows = matrix("monitor-matrix.csv", "matrix_sha256", directory)
    require(len(rows) == 24, "incomplete matrix")
    seen = {}
    for i, row in enumerate(rows, 1):
        require(
            row["id"] == f"M{i:02}" and row["workload"] in CONFIG["plans"],
            "unknown window",
        )
        for k in ("python", "go", "tui", "warmups", "trials"):
            row[k] = int(row[k])
        readers = sum(row[k] for k in ("python", "go", "tui"))
        require((row["warmups"], row["trials"]) == (1, 3), "trial count")
        if row["start"] == "off":
            require(
                not readers and row["transport"] == "-" and not row["reference"],
                "control has readers",
            )
        else:
            require(
                readers in (1, 4) and row["transport"] in ("http", "grpc"),
                "bad reader mix",
            )
            require(
                row["reference"] in seen
                and seen[row["reference"]]["workload"] == row["workload"],
                "unpaired monitoring",
            )
        seen[row["id"]] = row
    require(
        Counter(row["start"] for row in rows) == dict(off=8, cold=12, steady=4),
        "startup count",
    )
    return rows


def workflows(directory=DIRECTORY):
    rows = matrix("workflow-matrix.csv", "workflow_sha256", directory)
    require(len(rows) == 12, "incomplete workflow matrix")
    for i, row in enumerate(rows):
        require(
            row["id"] == f"W{i + 1:02}"
            and row["pair"] == f"P{i // 2 + 1}"
            and row["trials"] == "1",
            "workflow order",
        )
        require(
            row["definition"] == REQUIREMENTS["definitions"][i % 2]
            and row["child_client"] + "/" + row["child_transport"]
            == REQUIREMENTS["child_routes"][i // 6],
            "wrong definition or child",
        )
        expected = REQUIREMENTS["scenarios"][row["scenario"]]
        require(
            (row["first_result"], row["final_result"], int(row["merge_runs"]))
            == (expected["first"], expected["final"], expected["merge_runs"]),
            "wrong outcome",
        )
        if i % 2:
            require(row["scenario"] == rows[i - 1]["scenario"], "unpaired workflows")
    require(sum(int(r["merge_runs"]) + 3 for r in rows) == 44, "unexpected job count")
    return rows


if __name__ == "__main__":
    print(
        len(monitoring()),
        "monitor configurations and",
        len(workflows()),
        "workflow trials verified",
    )
