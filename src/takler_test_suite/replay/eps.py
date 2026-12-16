"""EPS specialists use per-second counts and deliberately synthetic targets."""

EXPECTED = {
    "eps-progress": ("2026-11-24 14:06:16", {"meter": 315, "alter_add_variable": 13}),
    "eps-reads": (
        "2026-12-08 22:53:18",
        {
            "query": 2509,
            "news": 10,
            "sync": 35,
            "sync_full": 2,
            "alter_add_variable": 287,
        },
    ),
    "eps-force": ("2026-11-27 07:50:44", {"force": 620, "alter_add_variable": 8}),
}


def plan_for(name, sample):
    start, counts = EXPECTED[name]
    if (
        not isinstance(sample, dict)
        or sample.get("start") != start
        or type(sample.get("seconds")) is not int
        or sample["seconds"] != 60
        or not isinstance(sample.get("offsets"), dict)
        or set(sample["offsets"]) != set(counts)
    ):
        raise ValueError("invalid EPS header or offset columns")
    offsets = sample["offsets"]
    for kind, n in counts.items():
        values = offsets[kind]
        if not isinstance(values, list) or len(values) != n:
            raise ValueError(f"offsets.{kind} count")
        previous = 0
        for i, value in enumerate(values):
            if type(value) is not int or not previous <= value < 60:
                raise ValueError(f"offsets.{kind}[{i}]")
            previous = value
    return synthesize(name, start, offsets, 60)


def synthesize(name, start, offsets, seconds):
    reads = []
    meter_paths = []
    if name == "eps-force":
        steps = [[t, i, "force"] for i, t in enumerate(offsets["force"])]
        phases = ["new"] * len(steps)
    elif name == "eps-progress":
        # Preserve both the number of targets and the maximum per target.
        times = offsets["meter"]
        n, peak = (30, 20) if seconds == 60 else (3, 3)
        hot = {i * len(times) // peak for i in range(peak)}
        rest = iter(1 + i % (n - 1) for i in range(len(times)))
        steps = [
            [t, 0 if i in hot else next(rest), "meter"] for i, t in enumerate(times)
        ]
        phases = ["active"] * n
        meter_paths = list(range(n))
    elif name == "eps-reads":
        steps = []
        phases = ["new"]
        meter_paths = [0]
        reads = sorted(
            [
                [t, kind]
                for kind in ("news", "sync", "sync_full", "query")
                for t in offsets[kind]
            ],
            key=lambda row: row[0],
        )
    else:
        raise ValueError(name)
    for t in offsets["alter_add_variable"]:
        steps.append([t, len(phases), "alter_add_variable"])
        phases.append("new")
    return dict(
        start=start,
        seconds=seconds,
        phases=phases,
        after=phases.copy(),
        steps=sorted(steps, key=lambda step: step[0]),
        reads=reads,
        meter_paths=meter_paths,
        labels=0,
    )


SMALL_EPS = {
    "smoke-progress": synthesize(
        "eps-progress",
        "synthetic",
        {"meter": [0, 0, 0.01, 0.01, 0.02, 0.02, 0.03], "alter_add_variable": [0.02]},
        0.06,
    ),
    "smoke-reads": synthesize(
        "eps-reads",
        "synthetic",
        {
            "query": [0, 0, 0.01, 0.01, 0.01, 0.01],
            "news": [0],
            "sync": [0.02],
            "sync_full": [0.03],
            "alter_add_variable": [0.01],
        },
        0.06,
    ),
    "smoke-force": synthesize(
        "eps-force",
        "synthetic",
        {"force": [0, 0.01, 0.01], "alter_add_variable": [0.01]},
        0.04,
    ),
}
