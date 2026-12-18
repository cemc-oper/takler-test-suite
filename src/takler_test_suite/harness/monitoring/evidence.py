"""Independent comparisons on one Linux host. Never infer writes from polls."""

from bisect import bisect_left, bisect_right
from dataclasses import dataclass
from datetime import datetime, timezone
from itertools import zip_longest
from math import ceil

from ...replay.clock import CLOCK_NAME, monotonic_ns


def stamp():
    return dict(
        ns=monotonic_ns(), clock=CLOCK_NAME, utc=datetime.now(timezone.utc).isoformat()
    )


def require(ok, message):
    if not ok:
        raise ValueError(message)


@dataclass(frozen=True, order=True)
class Version:
    tree: int
    observation: int = 0

    def __post_init__(self):
        require(type(self.tree) is int and self.tree > 0, "invalid tree version")
        require(
            type(self.observation) is int and self.observation >= 0,
            "invalid observation",
        )


@dataclass(frozen=True)
class Sample:
    service: str
    selection: str
    version: Version
    ns: int
    clock: str = CLOCK_NAME
    reader: str = ""

    def __post_init__(self):
        require(self.clock == CLOCK_NAME, "mixed clock")
        require(type(self.ns) is int and self.ns >= 0, "invalid timestamp")
        require(self.service and self.selection, "missing identity")

    def match(self, other, *, exact=True):
        require(
            (self.service, self.selection) == (other.service, other.selection),
            "wrong service or selection",
        )
        if exact:
            require(self.version == other.version, "wrong version")


def compare(expected, actual, location="root"):
    """Give a reproducible location, never values or untrusted extra keys."""
    require(type(expected) is type(actual), f"{location}: different type")
    if isinstance(expected, dict):
        missing = expected.keys() - actual.keys()
        if missing:
            raise ValueError(f"{location}: missing {min(missing)}")
        require(expected.keys() == actual.keys(), f"{location}: unexpected key")
        for key, value in expected.items():
            compare(value, actual[key], f"{location}/{key}")
    elif isinstance(expected, list):
        require(len(expected) == len(actual), f"{location}: different lengths")
        for i, (left, right) in enumerate(zip(expected, actual)):
            compare(left, right, f"{location}/{i}")
    else:
        require(expected == actual, f"{location}: different value")


def check_view(reference, installed, expected_rows, actual_rows):
    """Consume the independent reference in tree order, with no delta application."""
    reference.match(installed)
    require(
        installed.ns >= reference.ns and installed.reader, "unattributed installation"
    )
    count = 0
    for count, (expected, actual) in enumerate(
        zip_longest(expected_rows, actual_rows), 1
    ):
        require(expected is not None and actual is not None, "different view lengths")
        compare(expected, actual, expected.get("path", f"record-{count}"))
    require(count > 0, "missing root")
    return count


def display_lag(installed, drawn, target, visible):
    """target and visible contain the path, generation and attempt read from evidence."""
    installed.match(drawn)
    require(installed.reader and installed.reader == drawn.reader, "wrong reader")
    require(
        target == visible and drawn.ns >= installed.ns,
        "stale display or wrong identity",
    )
    return drawn.ns - installed.ns


def request_times(planned, receipts):
    """Count first replies once, including late dispatch, and validate every retry."""
    first = {}
    for row in receipts:
        key = row["id"]
        require(
            key in planned and row["clock"] == CLOCK_NAME, "unknown request or clock"
        )
        start = planned[key]
        require(
            row["planned"] == start <= row["sent"] <= row["ack"],
            "invalid request timeline",
        )
        require(row["ok"] is True, "unsuccessful request")
        times = row["sent"] - start, row["ack"] - row["sent"], row["ack"] - start
        if key not in first or times[2] < first[key][2]:
            first[key] = times
    require(first.keys() == planned.keys(), "missing request")
    return first


def distribution(values):
    data = sorted(values)
    if not data:
        return {"count": 0}
    return dict(
        count=len(data),
        maximum=data[-1],
        **{f"p{p}": data[ceil(p * len(data) / 100) - 1] for p in (50, 95, 99)},
    )


def freshness(base, published, installed, *, steady_from=None):
    """Attribute every public change after V to its first covering installation.

    'published' excludes V. 'installed' includes V. The observation sequence
    is cumulative, including across tree revisions. Retries are not installs.
    """
    require(installed and installed[0].reader, "missing reader")
    base.match(installed[0])
    require(installed[0].ns >= base.ns, "premature installation")
    versions = [base.version]
    times = [base.ns]
    for event in published:
        base.match(event, exact=False)
        require(
            event.version > versions[-1]
            and event.version.observation >= versions[-1].observation
            and event.ns >= times[-1],
            "out of order publication",
        )
        versions.append(event.version)
        times.append(event.ns)
    covers = []
    previous_ns = base.ns
    for event in installed:
        base.match(event, exact=False)
        index = bisect_left(versions, event.version)
        require(
            index < len(versions) and versions[index] == event.version,
            "unknown installation",
        )
        require(
            event.reader == installed[0].reader
            and event.ns >= max(previous_ns, times[index]),
            "bad installation",
        )
        require(not covers or covers[-1] < index, "duplicate or reversed installation")
        covers.append(index)
        previous_ns = event.ns
    require(covers[-1] == len(published), "reader stopped early")
    backlog = bisect_right(times, installed[0].ns) - 1
    caught = installed[bisect_left(covers, backlog)].ns
    if steady_from is not None:
        require(caught <= steady_from, "reader not ready at start")
    lags = []
    for i in range(backlog + 1, len(times)):
        if steady_from is None or times[i] >= steady_from:
            lags.append(installed[bisect_left(covers, i)].ns - times[i])
    return dict(
        backlog=backlog,
        catch_up_ns=caught - installed[0].ns,
        oldest_ns=installed[0].ns - times[1] if backlog else None,
        steady_ns=distribution(lags),
        lags=lags,
    )
