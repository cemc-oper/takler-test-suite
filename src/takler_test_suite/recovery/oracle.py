"""Independent comparison against test barriers, kernel identity and products."""

from collections import Counter, defaultdict
from dataclasses import dataclass

from ..harness.runtime import require
from .receipts import Ticket


@dataclass(frozen=True)
class Expected:
    target: Ticket
    events: tuple[str, ...]
    job: str = ""
    unit: str = ""


def compare(expected, rows):
    planned = {item.target.ticket: item for item in expected}
    require(len(planned) == len(expected), "Repeated planned ticket")
    actual = defaultdict(list)
    accepted = Counter()
    for row in rows:
        ticket = row["ticket"]
        require(ticket in planned, "Unexpected or late receipt")
        item = planned[ticket]
        require(
            (row["generation"], row["path"], row["attempt"])
            == (item.target.generation, item.target.path, item.target.attempt),
            "Changed attempt binding",
        )
        event = row["event"]
        if event == "accepted":
            accepted[row["path"]] += 1
            require(accepted[row["path"]] == 1, "Multiple business acceptances")
        required = (
            ("", "") if event in ("intent", "not_started") else (item.job, item.unit)
        )
        require(
            (row["job"], row["unit"]) == required, "Wrong external process identity"
        )
        actual[ticket].append(event)
    for ticket, item in planned.items():
        require(
            tuple(actual[ticket]) == item.events,
            "Missing, reordered or repeated receipt",
        )
    return sum(accepted.values())


def checkpoint_differences(doc, expected):
    nodes = doc["runtime"]["nodes"]
    held = doc["secrets"]["job_passwords"]
    missing = []
    stale = []
    for item in expected:
        target = item.target
        node = nodes.get(target.path)
        if not node or (node["definition_generation"], node["attempt_id"]) != (
            target.generation,
            target.attempt,
        ):
            missing.append(target.ticket)
        elif target.path in held and item.events[-1] in (
            "completed",
            "failed",
            "terminated",
        ):
            stale.append(target.ticket)
    return {"missing": missing, "stale": stale}
