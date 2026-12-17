"""Frozen load and graph. Positions are leaf ranks in native preorder."""

from datetime import datetime
import hashlib
import json
from random import Random

from takler.core import NodeStatus, Task
from takler.serialization.builder import walk

from ..replay.samples import SEED, load
from ..replay.tree import MARKER, SMALL, build

BURSTS = tuple(
    f"burst-{size}-{mode}"
    for size in (16, 128, 129, 512, 1681)
    for mode in ("fast", "slow")
)
DIAGNOSTICS = ("burst-16-overflow", "burst-14040-slow")
WINDOWS = (
    "smoke",
    "idle",
    "chain",
    "clock",
    "limit",
    "mixed",
    "faults",
    *BURSTS,
    *DIAGNOSTICS,
)
KINDS = ("done", "event", "meter", "force")


def fingerprint(data):
    return hashlib.sha256(json.dumps(data, sort_keys=True).encode()).hexdigest()


def inputs(window):
    if window not in WINDOWS:
        raise ValueError(window)
    if window == "faults":
        rows = []
        for gate, start, roles in (
            (0, 0, ["reject"]),
            (1, 1, ["lost"]),
            (2, 6287, 16 * ["hold"] + ["pause", "requeue"]),
            (3, 106296, ["replace"]),
            (4, 26313, 16 * ["flight"] + ["stop"]),
        ):
            for offset, role in enumerate(roles):
                rows.append(
                    dict(
                        id=len(rows),
                        source=50000 + gate,
                        actor=gate,
                        target=start + offset,
                        kind="event",
                        position=role,
                        shell=True,
                        launches=0 if role in ("pause", "stop") else 1,
                        authorizations=2 if role == "requeue" else 1,
                    )
                )
        return dict(
            inputs("idle"),
            window=window,
            rows=rows,
            gates=list(range(50000, 50005)),
            fault=dict(
                authorized=39,
                spawned=36,
                received=35,
                unknown=1,
                rejected=1,
                skipped=3,
                stale=2,
                in_flight=17,
                deadline=180,
                recovery_seconds=300,
            ),
        )
    if window.startswith("burst-"):
        _, size, mode = window.split("-")
        size = int(size)
        limits = (4, 2, 2) if mode == "overflow" else (128, 16, 256)
        # One event fans out to the large Flow and an ordinary task. A second
        # one adds three shells in the next Flow while the first is draining.
        rows = []
        for name, rank, count, gate in (
            ("large", 6287, size, 0),
            ("small", 26313, 3, 1),
            ("ordinary", 28802, 1, 0),
        ):
            for i in range(count):
                rows.append(
                    dict(
                        id=len(rows),
                        source=50000 + gate,
                        actor=gate,
                        target=rank + i,
                        kind="event",
                        position=name,
                        shell=name != "ordinary",
                    )
                )
        return dict(
            inputs("idle"),
            window=window,
            rows=rows,
            seconds=0,
            gates=[50000, 50001],
            burst=dict(
                size=size,
                slow=mode != "fast",
                pending=limits[0],
                running=limits[1],
                cache=limits[2],
                gate_ns=200_000_000,
                batch_ns=20_000_000,
                barrier_seconds=45,
                report_lanes=16,
            ),
        )
    if window == "mixed":
        # Keep every chain offset and rank identical to the uncontended group.
        return dict(
            inputs("chain"),
            window=window,
            load=dict(
                first=12000,
                meters=201,
                writes=231,
                reads=600,
                at_ns=15_000_000_000,
                width_ns=1_000_000_000,
            ),
        )
    if window == "clock":
        rows = [
            dict(
                id=i,
                source=50000 + i,
                target=i if i % 2 == 0 else 106300 - i,
                kind="meter" if i < 60 else "event",
                position="front" if i % 2 == 0 else "tail",
                time_only=i < 60,
                offset_ns=(i - 60 + (i >= 60)) * 100_000_000,
            )
            for i in range(120)
        ]
        return dict(
            inputs("idle"), window=window, rows=rows, seconds=7, lead_seconds=60
        )
    if window == "limit":
        # One withdrawn entry in f000. Another Flow becomes ready during that
        # interval. The third Flow has its own independent capacity.
        jobs = [
            (0, 200, 1000),
            (1, 1500, 180),
            (6300, 550, 1000),
            (2, 1600, 180),
            (6301, 1700, 180),
            (6302, 1800, 180),
            (27000, 350, 400),
            (27001, 500, 180),
        ]
        rows = [
            dict(
                id=i,
                kind="force",
                source=50000 + i,
                target=rank,
                offset_ns=ms * 1_000_000,
                hold_ns=hold * 1_000_000,
                position="shared" if i < 6 else "independent",
            )
            for i, (rank, ms, hold) in enumerate(jobs)
        ]
        return dict(
            inputs("idle"),
            window=window,
            rows=rows,
            seconds=2,
            withdraw=dict(actor=1, set_ns=300_000_000, clear_ns=450_000_000),
        )
    smoke = window == "smoke"
    shape = SMALL if smoke else load()[1]
    rng = Random(SEED)
    rows = []
    for second in range({"smoke": 1, "idle": 0}.get(window, 60)):
        for side in range(1 if smoke else 2):
            for kind in KINDS:
                index = len(rows)
                tail = bool(index % 2) if smoke else bool(side)
                rank = index // 2 if smoke else 4 * second + index % 4
                rows.append(
                    dict(
                        id=index,
                        kind=kind,
                        offset_ns=rng.randrange(10_000_000, 120_000_000)
                        if smoke
                        else second * 10**9 + rng.randrange(1_000_000, 999_000_000),
                        position="tail" if tail else "front",
                        target=shape["tasks"] - 1 - rank if tail else rank,
                        source=shape["tasks"] // 2 - (2 if smoke else 240) + index,
                    )
                )
    return dict(
        window=window,
        seed=SEED,
        seconds=0.2 if smoke else 60,
        interval=0.15 if smoke else 10.0,
        leaves=shape["tasks"],
        ancestors=shape["groups"],
        shape=fingerprint(shape),
        drain_seconds=3 if smoke else 120,
        rows=rows,
    )


def graph(plan):
    return prepare_graph(plan)[:3]


def prepare_graph(plan, due_wall_ns=None):
    shape = SMALL if plan["window"] == "smoke" else load()[1]
    tree = build(shape, {"phases": [], "steps": []}, begin=False)
    bunch = tree.bunch
    leaves = [n for n in walk(bunch) if isinstance(n, Task)]
    if len(leaves) != plan["leaves"]:
        raise ValueError("leaf count")
    extras = []
    if "load" in plan:
        load_spec = plan["load"]
        count = load_spec["meters"] + load_spec["writes"]
        extras = leaves[load_spec["first"] : load_spec["first"] + count + 1]
        for i, task in enumerate(extras):
            if i < load_spec["meters"] or i == count:
                task.add_meter("progress", 0, 100)
            else:
                task.add_parameter(MARKER, "unset")
    if plan["window"] == "limit":
        for pool, rank in (("shared", 0), ("independent", 27000)):
            leaves[rank].get_flow().add_limit(pool, 1)
    if "gates" in plan:
        from .external import configure_shells

        configure_shells(plan, leaves)
    actors = [leaves[i] for i in plan.get("gates", [])]
    for task in actors:
        task.add_event("e0")
    targets = []
    for row in plan["rows"]:
        source, target = leaves[row["source"]], leaves[row["target"]]
        kind = row["kind"]
        if kind == "done":
            condition = " == complete"
        elif kind == "meter":
            source.add_meter("progress", 0, 100)
            condition = ":progress >= 1"
        else:
            name = "ready" if kind == "force" else "e0"
            if "gates" not in plan:
                source.add_event(name)
            condition = f":{name} == set"
        # add_trigger(parse=True) resolves in one Flow. The reference graph
        # uses absolute paths across all twelve Flows, as in a loaded definition.
        if not row.get("time_only"):
            target.add_trigger(source.node_path + condition)
            target.trigger_expression.parse_expression()
            target.trigger_expression.ast.set_parent_node(target, bunch=bunch)
        if plan["window"] == "clock":
            target.add_time(
                datetime.fromtimestamp(due_wall_ns // 10**9).strftime("%H:%M")
            )
        if plan["window"] == "limit":
            pool = row["position"]
            owner = leaves[0 if pool == "shared" else 27000].get_flow()
            target.add_in_limit(pool, owner.node_path)
        if "gates" not in plan:
            actors.append(source)
        targets.append(target)
    if "fault" in plan:
        for task, name in zip(targets[:2], ("declined", "remote"), strict=True):
            owner = task.get_flow()
            owner.add_limit(name, 1)
            task.add_in_limit(name, owner.node_path)
    for flow in bunch.flows.values():
        flow.begin()
    selected = {id(n) for n in actors + targets + extras}
    if len(selected) != len(actors) + len(targets) + len(extras):
        raise ValueError("overlapping chains")
    if extras:
        for node in extras[plan["load"]["meters"] :]:
            selected.remove(id(node))
    for task in leaves:
        if id(task) not in selected:
            task.suspend()
        if task.state.node_status != NodeStatus.queued:
            raise ValueError("non-queued initial state")
    return bunch, actors, targets, extras
