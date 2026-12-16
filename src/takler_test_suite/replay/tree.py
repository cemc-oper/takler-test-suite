"""Build synthetic definitions without any original paths or executable jobs."""

from collections import Counter
from dataclasses import dataclass
from random import Random

from takler.core import Bunch, NodeStatus, Task

from .samples import SEED, WRITE, check

MARKER = "LOAD_MARKER"
SMALL = {
    "tasks": 12,
    "nodes": 15,
    "groups": 3,
    "ancestor_counts_by_depth": {"1": 1, "2": 2},
    "depth_hist": {"2": 2, "3": 10},
    "group_hist": {"1": [[2, 2, 1]], "2": [[0, 4, 1], [0, 6, 1]]},
    "byte_hist_by_depth": {"2": {"13": 2}, "3": {"20": 7, "23": 3}},
}
# A subsecond example with both boundary states, an untouched task and a hot event.
SMOKE = {
    "start": "synthetic",
    "seconds": 0.12,
    "labels": 1,
    "phases": ["active", "submitted", "new", "active", "new", "submitted"],
    "steps": [
        [0, 0, "event"],
        [0, 1, "init"],
        [0, 2, "submit"],
        [0, 4, "submit"],
        [0.01, 2, WRITE],
        [0.01, 4, WRITE],
        [0.02, 2, "init"],
        [0.03, 0, "event"],
        [0.04, 1, "done"],
        [0.06, 2, "done"],
    ],
    "after": ["active", "done", "done", "active", "submitted", "submitted"],
    "reads": [[0, "news"], [0.05, "sync"], [0.08, "sync_full"]],
}


@dataclass
class Tree:
    bunch: Bunch
    actors: list[Task]
    idle: Task


def build(shape, plan, *, begin=True):
    rng = Random(SEED)
    bunch = Bunch()
    leaves = []
    parents = [
        bunch.add_flow(f"f{i:03d}")
        for i in range(shape["ancestor_counts_by_depth"]["1"])
    ]
    for depth in range(1, len(shape["group_hist"]) + 1):
        pairs = [
            (groups, tasks)
            for groups, tasks, n in shape["group_hist"][str(depth)]
            for _ in range(n)
        ]
        rng.shuffle(pairs)
        bins = shape["byte_hist_by_depth"][str(depth + 1)]
        lengths = [
            int(size)
            for size, n in sorted(bins.items(), key=lambda item: int(item[0]))
            for _ in range(n)
        ]
        rng.shuffle(lengths)
        children = []
        for parent, (groups, tasks) in zip(parents, pairs, strict=True):
            for i in range(groups):
                children.append(parent.add_container(f"g{i:04d}"))
            prefix = len(parent.node_path) + 1
            for i in range(tasks):
                name = f"t{i:03d}".ljust(lengths.pop() - prefix, "x")
                leaves.append(parent.add_task(name))
        parents = children
    rng.shuffle(leaves)
    check(len(leaves) > len(plan["phases"]), "idle task")
    actors = leaves[: len(plan["phases"])]
    for actor in plan.get("meter_paths", []):
        actors[actor].add_meter("progress", 0, 100)
    counts = Counter()
    for _, actor, kind in plan["steps"]:
        if kind == WRITE and actors[actor].find_user_parameter(MARKER) is None:
            actors[actor].add_parameter(MARKER, "unset")
        if kind == "force":
            actors[actor].add_event("ready")
        if kind == "event":
            actors[actor].add_event(f"e{counts[actor]}")
            counts[actor] += 1
    if begin:
        for flow in bunch.flows.values():
            flow.begin()
    tree = Tree(bunch, actors, leaves[-1])
    if begin:
        verify_tree(tree, shape, plan)
    return tree


def verify_tree(tree, shape, plan):
    """Walk actual children independently of generation order."""
    layer = list(tree.bunch.flows.values())
    for flow in layer:
        check(flow.state.node_status == NodeStatus.queued, flow.node_path)
    markers = {
        tree.actors[actor].node_path
        for _, actor, kind in plan["steps"]
        if kind == WRITE
    }
    groups = leaves = 0
    for depth in range(1, len(shape["group_hist"]) + 1):
        key = str(depth)
        check(len(layer) == shape["ancestor_counts_by_depth"][key], f"groups at {key}")
        groups += len(layer)
        pairs = Counter()
        sizes = Counter()
        children = []
        for parent in layer:
            tasks = 0
            for node in parent.children:
                check(node.state.node_status == NodeStatus.queued, node.node_path)
                if isinstance(node, Task):
                    check(not node.try_no and not node.attempt_id, node.node_path)
                    param = node.find_user_parameter(MARKER)
                    if node.node_path in markers:
                        check(
                            param is not None and param.value == "unset",
                            node.node_path + " marker",
                        )
                        markers.remove(node.node_path)
                    else:
                        check(param is None, node.node_path + " unexpected marker")
                    sizes[str(len(node.node_path.encode()))] += 1
                    tasks += 1
                else:
                    children.append(node)
            pairs[len(parent.children) - tasks, tasks] += 1
            leaves += tasks
        check(
            pairs == {(g, t): n for g, t, n in shape["group_hist"][key]},
            f"fanout at {depth}",
        )
        check(
            sizes == shape["byte_hist_by_depth"][str(depth + 1)],
            f"path sizes at {depth + 1}",
        )
        check(
            sum(sizes.values()) == shape["depth_hist"][str(depth + 1)],
            f"leaves at {depth + 1}",
        )
        layer = children
    check(not markers, "missing marker targets")
    check(
        not layer
        and groups == shape["groups"]
        and leaves == shape["tasks"]
        and groups + leaves == shape["nodes"],
        "tree totals",
    )
    check(
        len({a.node_path for a in [*tree.actors, tree.idle]})
        == len(plan["phases"]) + 1,
        "actor mapping",
    )
    for actor in plan.get("meter_paths", []):
        node = tree.actors[actor]
        meter = node.find_meter("progress")
        check(meter is not None and meter.value == 0, node.node_path + " meter")
    events = Counter()
    for _, actor, kind in plan["steps"]:
        node = tree.actors[actor]
        if kind == "force":
            event = node.find_event("ready")
            check(event is not None and not event.value, node.node_path + " ready")
        if kind == "event":
            event = node.find_event(f"e{events[actor]}")
            check(event is not None and not event.value, node.node_path + " event")
            events[actor] += 1
