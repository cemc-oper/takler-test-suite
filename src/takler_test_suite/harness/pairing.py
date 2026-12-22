"""Known service contracts for replayed evidence and live installations."""

from importlib.metadata import version
from typing import NamedTuple


class Release(NamedTuple):
    service: int
    recovery: bool
    summary: int | None


RELEASES = {
    "0.1.4": Release(9, False, None),
    "0.1.5": Release(10, True, None),
    "0.1.6": Release(10, True, 1),
}


def paired_runtime(api, distribution, summary_api=None):
    expected = RELEASES.get(distribution)
    return (
        expected is not None
        and type(api) is int
        and api == expected.service
        and type(summary_api) is type(expected.summary)
        and summary_api == expected.summary
    )


def monitor_pair(info):
    """Historical S4 reports predate the recovery and receiver fields."""
    name = info["distribution"]
    return (
        info["monitor"] is True
        and paired_runtime(info["api"], name, info.get("summary_api"))
        and info.get("recovery", False) is RELEASES[name].recovery
    )


def installed_release():
    """Use only in a capability probe or an operation already requiring the Core."""
    import takler_core_native as native

    name = version("takler-core-native")
    summary = getattr(native, "SUMMARY_API", None)
    if not paired_runtime(native.SERVICE_API, name, summary):
        raise ValueError("Unknown Core, service or summary version")
    if summary is not None:
        from takler._native.capabilities import supports_summary

        if not supports_summary(native):
            raise ValueError("Missing summary receiver")
    return RELEASES[name]
