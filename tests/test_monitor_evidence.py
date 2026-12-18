from dataclasses import replace

import pytest

from takler_test_suite.harness.monitoring.evidence import (
    CLOCK_NAME,
    Sample,
    Version,
    check_view,
    display_lag,
    distribution,
    freshness,
    request_times,
    stamp,
)

BASE = Sample("instance", "selection", Version(1), 1)
VIEW = replace(BASE, reader="tui", ns=3)
ROW = {
    "path": "/f",
    "children": ["/f/t", "/f/u"],
    "attempt_id": "new",
    "groups": {"runtime": {"m": 0, "e": False}},
}


@pytest.mark.parametrize(
    "change",
    [
        {"attempt_id": "old"},
        {"children": ["/f/u", "/f/t"]},
        {"groups": {"runtime": {"e": False}}},
        {"groups": {"runtime": {"m": False, "e": False}}},
        {"groups": {"runtime": {"m": 0, "e": 0}}},
        {"leaked": "sentinel"},
    ],
)
def test_rejects_damaged_views_without_diagnostic_values(change):
    assert check_view(BASE, VIEW, [ROW], [ROW]) == 1
    with pytest.raises(ValueError) as err:
        check_view(BASE, VIEW, [ROW], [ROW | change])
    assert "sentinel" not in str(err.value)


@pytest.mark.parametrize(
    "change",
    [
        {"service": "other"},
        {"selection": "other"},
        {"version": Version(1, 1)},
        {"ns": 0},
    ],
)
def test_exact_reference(change):
    with pytest.raises(ValueError):
        check_view(BASE, replace(VIEW, **change), [ROW], [ROW])


def test_display_identity():
    target = ("/f", "generation", "new")
    assert display_lag(VIEW, replace(VIEW, ns=5), target, target) == 2
    with pytest.raises(ValueError):
        display_lag(VIEW, replace(VIEW, ns=5), target, ("/f", "generation", "old"))
    with pytest.raises(ValueError):
        replace(VIEW, clock="CLOCK_MONOTONIC")


def test_first_reply_includes_dispatch_and_retains_the_denominator():
    row = dict(id=0, planned=2, sent=22, ack=23, clock=CLOCK_NAME, ok=True)
    assert request_times({0: 2}, [row | {"ack": 40}, row]) == {0: (20, 1, 21)}
    for bad in (
        [],
        [row | {"clock": "UTC"}],
        [row | {"planned": 22}],
        [row | {"ok": False}],
    ):
        with pytest.raises(ValueError):
            request_times({0: 2}, bad)
    assert stamp()["clock"] == CLOCK_NAME


def test_cold_midpoint_and_steady_lags():
    published = [
        replace(BASE, version=ver, ns=ns)
        for ns, ver in enumerate(
            [Version(2), Version(2, 1), Version(3, 1), Version(5, 1)], 2
        )
    ]
    installed = [
        VIEW,
        replace(published[2], ns=6, reader="tui"),
        replace(published[3], ns=10, reader="tui"),
    ]
    result = freshness(BASE, published, installed)
    assert (result["backlog"], result["catch_up_ns"], result["lags"]) == (2, 3, [2, 5])
    assert freshness(BASE, [], [VIEW])["steady_ns"] == {"count": 0}
    assert distribution(range(1, 101)) == dict(
        count=100, p50=50, p95=95, p99=99, maximum=100
    )
    for bad in (
        installed[:-1],
        installed + installed[-1:],
        [replace(VIEW, reader="x"), *installed[1:]],
    ):
        with pytest.raises(ValueError):
            freshness(BASE, published, bad)
    with pytest.raises(ValueError):
        freshness(BASE, published, installed, steady_from=5)
