"""Recount paired RCV-005 evidence without using the server's recovery decision."""

import argparse
from hashlib import sha256
import json
from pathlib import Path

from ..harness.runtime import require
from .boundaries import verify_order
from .inputs import A, B, OTHER, BOUNDARIES, MATRIX, matrix

PAIRS = {("go", "http"), ("python", "grpc")}
RELEASE = {"R01", "R02", "R03", "R04", "R07", "R10", "R13", "R15"}


def read(file):
    return json.loads(file.read_bytes())


def lines(file):
    return [json.loads(line) for line in file.read_text().splitlines()]


def services(root, report, expected):
    starts = report["server_history"]
    stops = report["cleanup_history"]
    require(len(starts) == len(stops) == len(expected), "Missing service generations")
    for i, (begin, end, (label, code)) in enumerate(
        zip(starts, stops, expected, strict=True), 1
    ):
        life = read(root / f"service-{i}-lifecycle.json")
        require(
            life["passed"]
            and life["cleanup_verified"]
            and end["cleanup_verified"]
            and not end["forced"]
            and end["port_free"]
            and begin["generation"] == i
            and life["pid"] == begin["pid"] == end["pid"]
            and life["returncode"] == end["returncode"] == code
            and begin["checkpoint"].startswith(label + "/" if label else "takler.check")
            and (life["ready"] is None) == (code == 1),
            "Wrong service lifetime",
        )


def jobs(directory, expected):
    births = list(directory.glob("*/birth"))
    require(len(births) == len(expected), "Unexpected number of external submissions")
    actual = []
    for birth in births:
        target = birth.parent
        attempt = read(birth)["attempt"]
        code = read(target / "reaped.json")["returncode"]
        product = target / "product"
        terminal = target / "kernel-exit.json"
        require(
            terminal.exists() == (code in (0, 7)) and product.exists() == (code == 0),
            "Cleanup and completion confused",
        )
        if code == 0:
            require(product.read_text() == attempt + "\n", "Wrong product identity")
        if terminal.exists():
            require(
                read(terminal)["code"] == code
                and read(terminal)["job"] == str(read(birth)["pid"]),
                "Wrong kernel exit",
            )
        actual.append(code)
    require(sorted(actual) == sorted(expected), "Unexpected process outcome")


def check_matrix(root, report):
    result = read(root / "matrix.json")
    keys = [row["id"] for row in matrix()]
    require(
        list(result) == keys and result == report["checks"]["rows"], "Incomplete matrix"
    )
    require(
        {key for key, x in result.items() if x["outcome"] == "explicit_release"}
        == RELEASE,
        "Wrong release set",
    )
    require(
        report["checks"]["competitors"]["jobs"] == len(RELEASE), "Missing competitor"
    )
    expected = [("", 0)]
    for key in keys:
        codes = {
            "R09": [0, 0],
            "R11": [0, 0],
            "R14": [0, 0, 0],
            "R15": [-9, 0],
            "R16": [1],
            "R17": [1],
        }.get(key, [0])
        require(
            result[key]["generations"]
            == list(range(len(expected) + 1, len(expected) + 1 + len(codes))),
            "Mismatched run ID",
        )
        expected.extend((key, code) for code in codes)
        if key in ("R16", "R17", "R18"):
            jobs(root / key, [])
            continue
        outcomes = {
            "R01": [0, 0],
            "R08": [7],
            "R09": [0],
            "R11": [-9, -9],
            "R12": [-9, -9],
        }.get(key, [0] if key in RELEASE else [-9])
        jobs(root / key, outcomes)
        first = read(root / (key + "-first.json"))["nodes_by_path"]
        held = read(root / (key + "-blocked.json"))["nodes_by_path"]
        require(
            all(
                first[p]["groups"]["runtime"] == held[p]["groups"]["runtime"]
                for p in first
                if p in (A, B, OTHER, "/source")
            )
            and all(not held[p]["groups"]["runtime"]["attempt_id"] for p in (B, OTHER)),
            "Unexpected command effect",
        )
        if key in RELEASE:
            active = read(root / (key + "-competitor.json"))
            complete = read(root / (key + "-complete.json"))
            require(
                active[B]["summary"]["status"] == "active"
                and complete[B]["summary"]["status"] == "complete"
                and active[B]["groups"]["runtime"]["attempt_id"]
                == complete[B]["groups"]["runtime"]["attempt_id"]
                and complete["/source"]["groups"]["runtime"]["limit_usage"]["work"][
                    "value"
                ]
                == 0,
                "Early release or extra attempt",
            )
    events = lines(root / "events.jsonl")
    old = [x["response"] for x in events if x["kind"] == "s4_resume"]
    require(
        len(old) == 15
        and all(r["flag"] == 33 and "recovery" in r["halt_causes"] for r in old),
        "Missing old-client refusal",
    )
    services(root, report, expected)


def check_boundaries(root, report):
    results = read(root / "boundaries.json")
    keys = [
        f"{event}-{position}"
        for event, position in (*BOUNDARIES, ("batch", "published"))
    ]
    require(
        list(results) == keys and results == report["checks"]["boundaries"],
        "Incomplete save boundaries",
    )
    expected = [("", 0)]
    for key in keys:
        event, position = key.split("-")
        expected.extend([(key, -9), (key, 0)])
        record = results[key]
        trace = lines(root / key / "order.jsonl")
        order = verify_order(trace, event, position)
        require(
            all(record[k] == v for k, v in order.items())
            and record["service"] == len(expected),
            "Crossed barrier",
        )
        file = root / f"private-{key}.check"
        require(
            sha256(file.read_bytes()).hexdigest() == record["source"],
            "Changed snapshot",
        )
        pinned = trace[order["pin_index"]]["nodes"]
        nodes = read(file)["runtime"]["nodes"]
        for path in (A, B, OTHER):
            before = pinned[path]
            disk = nodes[path]
            require(
                (before["attempt"], before["job"], before["unknown"])
                == (
                    disk["attempt_id"],
                    disk["task_id"],
                    bool(disk["submission_unknown_reason"]),
                )
                and bool(disk["ended_at"]) == (before["status"] == "complete"),
                "Wrong save cut",
            )
        jobs(root / key, [0] if event == "terminal" else [-9])
    services(root, report, expected)


def verify(roots):
    seen = set()
    for root in roots:
        report = read(root / "report.json")
        plan = read(root / "recovery-plan.json")
        kind = plan["selection"]
        pair = report["client"], report["transport"]
        require(
            report["result"] == "passed"
            and report["case_id"] == "RCV-005"
            and report["run_id"] == root.name
            and pair in PAIRS
            and kind in {"matrix", "boundaries"}
            and (kind, pair) not in seen
            and plan["sha256"] == sha256(MATRIX.read_bytes()).hexdigest(),
            "Wrong recovery run",
        )
        (check_matrix if kind == "matrix" else check_boundaries)(root, report)
        seen.add((kind, pair))
    require(len(seen) == 4, "Both transports and both selections required")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("runs", nargs=4, type=Path)
    verify(parser.parse_args().runs)
    print("Verified 36 recovery rows, 24 save boundaries and 2 interrupted batches")
