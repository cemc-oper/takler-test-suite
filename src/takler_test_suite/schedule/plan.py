"""Frozen load and graph. Positions are leaf ranks in native preorder."""

import hashlib
import json
from random import Random

from takler.core import NodeStatus, Task
from takler.serialization.builder import walk

from ..replay.samples import SEED, load
from ..replay.tree import SMALL, build

WINDOWS = ("smoke", "idle", "chain")
KINDS = ("done", "event", "meter", "force")


def fingerprint(data):
    return hashlib.sha256(json.dumps(data, sort_keys=True).encode()).hexdigest()


def inputs(window):
    if window not in WINDOWS:
        raise ValueError(window)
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
    shape = SMALL if plan["window"] == "smoke" else load()[1]
    tree = build(shape, {"phases": [], "steps": []}, begin=False)
    bunch = tree.bunch
    leaves = [n for n in walk(bunch) if isinstance(n, Task)]
    if len(leaves) != plan["leaves"]:
        raise ValueError("leaf count")
    actors = []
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
            source.add_event(name)
            condition = f":{name} == set"
        # add_trigger(parse=True) resolves in one Flow. The reference graph
        # uses absolute paths across all twelve Flows, as in a loaded definition.
        target.add_trigger(source.node_path + condition)
        target.trigger_expression.parse_expression()
        target.trigger_expression.ast.set_parent_node(target, bunch=bunch)
        actors.append(source)
        targets.append(target)
    for flow in bunch.flows.values():
        flow.begin()
    selected = {id(n) for n in actors + targets}
    if len(selected) != len(actors) + len(targets):
        raise ValueError("overlapping chains")
    for task in leaves:
        if id(task) not in selected:
            task.suspend()
        if task.state.node_status != NodeStatus.queued:
            raise ValueError("non-queued initial state")
    return bunch, actors, targets
