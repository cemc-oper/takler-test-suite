"""Recheck the S4 handoff export against the original run directories."""

import csv
from decimal import Decimal
import json
from pathlib import Path

from ..harness.runtime import require


def audit(root, export):
    with export.open() as source:
        rows = list(csv.DictReader(source))
    counts = {}
    selected = set()
    for row in rows:
        run = root / row["group"] / row["run"]
        report = json.loads((run / "report.json").read_text())
        require(
            (report["run_id"], report["result"], report["case_id"])
            == (run.name, row["verdict"], row["case"]),
            "Changed original verdict",
        )
        journal = json.loads((run / "process-intervals.json").read_text())
        require(not journal["observer_error"], "Incomplete process evidence")
        items = journal["intervals"]

        def matches(role):
            return sorted(
                (k for k in items if k.rsplit(".", 1)[0] == role),
                key=lambda k: items[k]["first_seen_ns"],
            )

        index = counts.get(run, 0) if row["prior"] == row["following"] else 0
        a = matches(row["prior"])[index]
        b = matches(row["following"])[index + int(row["prior"] == row["following"])]
        counts[run] = counts.get(run, 0) + 1
        require((run, a, b) not in selected, "Repeated pair")
        selected.add((run, a, b))
        gap = items[b]["start_floor_ns"] - items[a]["exit_upper_ns"]
        require(
            gap == Decimal(row["floor_minus_upper_ms"]) * 10**6,
            "Changed polling interval",
        )
        upper = (
            items[b]["start_floor_ns"] - Decimal(row["pidfd_gap_to_floor_ms"]) * 10**6
        )
        require(
            items[a]["last_alive_ns"] <= upper
            and row["pid_absent"] == "1"
            and row["order"] == "separated",
            "Unproven handoff",
        )
    return dict(
        runs=len(counts),
        pairs=len(rows),
        negative=sum(Decimal(r["floor_minus_upper_ms"]) < 0 for r in rows),
        original_failures=len({r["run"] for r in rows if r["verdict"] == "failed"}),
        script_absent=sum(int(r["script_absent"]) for r in rows),
    )


if __name__ == "__main__":
    import sys

    print(json.dumps(audit(*map(Path, sys.argv[1:]))))
