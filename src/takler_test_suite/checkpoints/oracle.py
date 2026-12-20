"""Independent v3 field, allocation, identity and post-restore checks."""

from collections import defaultdict
from datetime import datetime
import posixpath

from takler.server.auth import CallCredentials
from takler.server.connect_config import AuthMode
from takler.server.zombie import detect_zombie_condition

from ..harness.monitoring.evidence import require
from .ledger import digest

TASK_FIELDS = """definition_generation attempt_id task_id try_no aborted_reason submission_unknown_reason
submitted_at started_at ended_at job_path jobout_path orvix_info_path""".split()


def flatten(document):
    root = document["definition"]["root"]
    pending = [("/", root)]
    while pending:
        path, entry = pending.pop()
        key = "flows" if path == "/" else "children"
        children = [(path.rstrip("/") + "/" + c["name"], c) for c in entry[key]]
        pending.extend(reversed(children))
        yield path, entry, [p for p, _ in children], key


def ancestors(path):
    while True:
        yield path
        if path == "/":
            break
        path = posixpath.dirname(path)


def resources(document, active):
    """Rebuild each limit's ownership from declarations and active attempts."""
    declared = {}
    requests = {}
    nodes = document["runtime"]["nodes"]
    for path, entry, *_ in flatten(document):
        attrs = entry if path != "/" else nodes[path]["root_attributes"]
        require(
            {i["name"] for i in attrs["limits"]} == nodes[path]["limit_usage"].keys(),
            "limit missing",
        )
        for limit in attrs["limits"]:
            declared[path, limit["name"]] = limit["limit"]
        if attrs["in_limits"]:
            requests[path] = attrs["in_limits"]
    expected = defaultdict(dict)
    for task in active:
        for owner in ancestors(task):
            for request in requests.get(owner, ()):
                name = request["limit_name"]
                ref = request["node_path"]
                if ref is None:
                    ref = next(
                        (p for p in ancestors(owner) if (p, name) in declared), None
                    )
                elif not ref.startswith("/"):
                    ref = posixpath.normpath(
                        posixpath.join(posixpath.dirname(owner), ref)
                    )
                require((ref, name) in declared, "unknown limit reference")
                expected[ref, name].setdefault(task, request["tokens"])
    total = 0
    for key, capacity in declared.items():
        used = nodes[key[0]]["limit_usage"][key[1]]
        value = sum(expected[key].values())
        require(
            value == used["value"] <= capacity
            and sorted(expected[key]) == sorted(used["node_paths"]),
            "incorrect limit allocation",
        )
        total += value
    return dict(limits=len(declared), tokens=total)


def check_file(doc, point, expected, states):
    require(
        doc.keys()
        == {
            "format_version",
            "definition",
            "runtime",
            "source_address",
            "secrets",
            "saved_at",
        }
        and doc["format_version"] == 3
        and doc["saved_at"] == point["saved_at"]
        and doc["definition"]["kind"] == "takler.definition"
        and doc["definition"]["schema_version"] == 1
        and doc["source_address"] == expected["address"]
        and doc["runtime"]["server_state"] == expected["service"],
        "wrong v3 header",
    )
    nodes = doc["runtime"]["nodes"]
    secrets = doc["secrets"]["job_passwords"]
    require(
        nodes.keys() == expected["nodes"].keys() and states.keys() <= nodes.keys(),
        "missing runtime or attempt",
    )
    active = {
        path
        for path, row in nodes.items()
        if row["kind"] == "task" and row["state"]["status"] in (4, 5)
    }
    require(
        active == secrets.keys() == expected["credentials"].keys(),
        "missing in-flight identity",
    )
    for p, s in secrets.items():
        require(
            nodes[p]["attempt_id"]
            and nodes[p]["attempt_id"] == s["attempt_id"]
            and digest(s) == expected["credentials"][p],
            "wrong attempt credential",
        )
    budget = resources(doc, active)
    seen = set()
    for path, entry, children, key in flatten(doc):
        require(path not in seen and path in nodes, "missing or duplicate definition")
        seen.add(path)
        r = nodes[path]
        if path in states:
            live = states[path]
            for k, v in live.items():
                if k == "parameters":
                    require(
                        {x["name"]: x["value"] for x in entry["user_parameters"]} == v,
                        "parameter outside cut",
                    )
                elif k == "credential":
                    require(
                        (digest(secrets[path]["password"]) if path in active else None)
                        == v,
                        "different source credential",
                    )
                else:
                    require(r[k] == v, "different committed " + k)
        require(
            digest([children, {**entry, key: []}, r]) == expected["nodes"][path],
            "different frozen definition or state",
        )
    require(seen == nodes.keys(), "unreachable runtime")
    return dict(nodes=len(seen), in_flight=len(active), tracked=len(states), **budget)


def check_node(node, entry, row, children, secret):
    require(
        node.state.node_status.value == row["state"]["status"]
        and node.state.suspended == row["state"]["suspended"]
        and {i.name: i.value for i in node.events} == row["event_values"]
        and {i.name: i.value for i in node.meters} == row["meter_values"]
        and {i.time.strftime("%H:%M"): i.free for i in node.times} == row["time_free"]
        and (node.repeat.r.value if node.repeat else None) == row["repeat_value"]
        and {k: v.value for k, v in node.user_parameters.items()}
        == {i["name"]: i["value"] for i in entry["user_parameters"]}
        and {
            i.name: dict(value=i.value, node_paths=sorted(i.node_paths))
            for i in node.limits
        }
        == row["limit_usage"],
        "restored fields differ",
    )
    kind = row["kind"]
    attrs = entry if kind != "bunch" else row["root_attributes"]
    for name in ("trigger", "complete_trigger"):
        exp = getattr(node, name + "_expression")
        require(
            (exp.expression_str if exp else None) == attrs[name]
            and bool(exp and exp.free) == row[name + "_free"],
            "restored expression",
        )
    if kind == "task":
        require(
            all(getattr(node, key) == row[key] for key in TASK_FIELDS),
            "restored task differs",
        )
        if secret:
            require(
                node.attempt_id == secret["attempt_id"]
                and detect_zombie_condition(
                    node,
                    "complete",
                    auth_mode=AuthMode.ENABLED,
                    credentials=CallCredentials(job_password=secret["password"]),
                )
                is None,
                "original report would be rejected",
            )
    if kind == "flow":
        calendar = node.calendar.to_dict()
        for k in ("initial_time", "flow_time", "initial_real_time", "last_real_time"):
            if calendar[k] is not None:
                calendar[k] = (
                    datetime.fromisoformat(calendar[k]).astimezone().isoformat()
                )
        require(
            node.begun == row["begun"]
            and node.definition_generation == row["definition_generation"]
            and calendar == row["calendar"],
            "restored calendar or generation",
        )
    group = node.flows.values() if kind == "bunch" else node.children
    require([n.node_path for n in group] == children, "restored order")
    return group


def restored(doc, bunch):
    state = doc["runtime"]["server_state"]
    expected = list(state["halt_causes"])
    if "recovery" not in expected:
        expected.append("recovery")
    require(
        [x.value for x in bunch.server_state.halt_causes] == expected,
        "missing recovery hold",
    )
    pending = [bunch]
    for p, entry, children, _ in flatten(doc):
        node = pending.pop()
        group = check_node(
            node,
            entry,
            doc["runtime"]["nodes"][p],
            children,
            doc["secrets"]["job_passwords"].get(p),
        )
        pending.extend(reversed(tuple(group)))
    require(not pending, "additional restored nodes")
