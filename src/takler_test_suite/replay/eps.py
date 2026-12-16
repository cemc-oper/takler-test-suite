"""EPS specialists use per-second counts and deliberately synthetic targets."""

EXPECTED = {
    "eps-force": ("2026-11-27 07:50:44", {"force": 620, "alter_add_variable": 8})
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
    steps = [[t, i, "force"] for i, t in enumerate(offsets["force"])]
    phases = ["new"] * len(steps)
    for t in offsets["alter_add_variable"]:
        steps.append([t, len(phases), "alter_add_variable"])
        phases.append("new")
    return dict(
        start=start,
        seconds=seconds,
        phases=phases,
        after=phases.copy(),
        steps=sorted(steps, key=lambda step: step[0]),
        reads=[],
        labels=0,
    )


SMALL_EPS = {
    "smoke-force": synthesize(
        "eps-force",
        "synthetic",
        {"force": [0, 0.01, 0.01], "alter_add_variable": [0.01]},
        0.04,
    )
}
