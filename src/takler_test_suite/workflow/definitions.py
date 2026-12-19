"""Build the same requirements twice. Neither builder consumes the other's graph."""

from dataclasses import dataclass
from hashlib import sha256
import json
from pathlib import Path
import shlex

from takler.core import Flow
from takler.schema.definition import parse_definition
from takler.serialization import export_definition
from takler.tasks.shell import ShellScriptTask

from ..harness.forecast import REQUIREMENTS as SPEC, STEPS, check_graph
from ..harness.runtime import require
from ..paths import ASSETS
from .inputs import digest

ORVIX = {
    "TAKLER_SHELL_JOB_CMD": "orvix submit --scheduler local {{ TAKLER_JOB | shquote }}",
    "TAKLER_SHELL_KILL_CMD": 'orvix kill {{ (TAKLER_JOB ~ ".info.yaml") | shquote }}',
    "ORVIX_SCHEDULER": "local",
}


@dataclass(frozen=True)
class Inputs:
    root: Path
    child: Path
    child_seconds: int

    @property
    def templates(self):
        return self.root / "templates"

    def script(self, name):
        return str(self.templates / f"{name}.takler")

    @property
    def parameters(self):
        return {
            "PRODUCT": "forecast",
            "TAKLER_HOME": str(self.root / "jobs"),
            "TAKLER_INCLUDE": str(self.templates / "shared"),
            "SCENARIO_DATA_SHELL": shlex.quote(str(self.root / "data")),
            "SCENARIO_CHILD_TIMEOUT_SECONDS": str(self.child_seconds),
            "SCENARIO_CHILD": shlex.quote(str(self.child)),
            "BODY": (ASSETS / "workflow_body.sh").read_text(),
        }


def make_templates(inputs):
    from takflow.jobspec import ResourceSpec, render_resource_block

    root = inputs.templates
    shared = root / "shared"
    shared.mkdir(parents=True)
    source = (ASSETS / "controlled.takler").read_text()
    require(
        source.startswith("#!/bin/bash\n") and source.count("{{ BODY }}") == 1,
        "Controlled template contract changed",
    )
    control = source.split("\n", 1)[1].replace(
        "{{ BODY }}", 'export SCN09_FLOW="{{ PRODUCT }}"\n{{ BODY }}'
    )
    (shared / "control.takler").write_text(control)
    for name in STEPS:
        directives = render_resource_block(
            ResourceSpec(job_name=f"forecast_{name}", output="{{ TAKLER_JOBOUT }}")
        )
        require(
            directives
            == f"#ORVIX job-name=forecast_{name}\n"
            + '#ORVIX output="{{ TAKLER_JOBOUT }}"',
            "Unexpected local resource directives",
        )
        Path(inputs.script(name)).write_text(
            f"#!/bin/bash\n{directives}\n" + "{% include 'control.takler' %}\n"
        )
    for name, value in {
        "cycle": "{% include 'cycle.takler' %}",
        "outside": "{% include '../unapproved.takler' %}",
        "variable": "{{ UNDECLARED_VALUE }}",
        "dynamic": "{% include PRODUCT %}",
    }.items():
        Path(inputs.script(name)).write_text(value)
    result = {}
    for path in sorted(root.rglob("*")):
        if path.is_file():
            path.chmod(0o400)
            result[path.relative_to(root).as_posix()] = digest(path)
    shared.chmod(0o500)
    root.chmod(0o500)
    return result


def python_definition(inputs):
    flow = Flow("forecast")
    flow.add_parameter(inputs.parameters | ORVIX)
    flow.add_limit("workers", 2)

    def task(parent, name):
        path = inputs.script(name)
        child = parent.add_task(ShellScriptTask(name, path))
        child.add_parameter("TAKLER_SCRIPT", path)
        return child

    start = task(flow, "prepare")
    start.add_event("ready")
    start.add_meter("step", 0, 100)
    branches = flow.add_container("branches")
    for name in ("left", "right"):
        branch = task(branches, name)
        branch.add_trigger("../prepare == complete")
        branch.add_in_limit("workers")
    task(flow, "merge").add_trigger(
        "./branches/left == complete and ./branches/right == complete"
    )
    output = inputs.root / "python.json"
    output.write_text(export_definition(flow).model_dump_json(indent=2) + "\n")
    return flow, output


def takflow_definition(inputs):
    from takflow.backends.runtime.orvix import orvix_job
    from takflow.backends.takler import TaklerBackend
    from takflow.flow import WorkflowEngine

    engine = WorkflowEngine(TaklerBackend())
    suite = engine.Suite("forecast")
    suite.add_variables(inputs.parameters | orvix_job(engine, "local"))
    suite.add_limit("workers", 2)
    prepare = suite.add_task("prepare")
    prepare.add_variable("TAKLER_SCRIPT", inputs.script("prepare"))
    prepare.add_event("ready")
    prepare.add_meter("step", 0, 100)
    group = suite.add_family("branches")
    left = group.add_task("left")
    left.add_variable("TAKLER_SCRIPT", inputs.script("left"))
    left.add_inlimit("workers", tokens=1)
    left.add_trigger("../prepare == complete")
    right = group.add_task("right")
    right.add_variable("TAKLER_SCRIPT", inputs.script("right"))
    right.add_inlimit("workers", tokens=1)
    right.add_trigger("../prepare == complete")
    merge = suite.add_task("merge")
    merge.add_variable("TAKLER_SCRIPT", inputs.script("merge"))
    merge.add_trigger("./branches/left == complete and ./branches/right == complete")
    output = inputs.root / "takflow.json"
    engine.save_suite(suite, output)
    return output


def _parameters(node):
    return {p["name"]: p["value"] for p in node["user_parameters"]}


def validate_graph(document, inputs):
    """Derive the actual edge/token list before comparing it to the frozen inputs."""
    root = parse_definition(document).model_dump(mode="json")["root"]
    expected = inputs.parameters | ORVIX
    require(
        _parameters(root) == expected
        and expected[SPEC["parameter"]] == SPEC["product"],
        "Root parameters or local submission differ",
    )
    steps = []
    paths = []

    def visit(node, parent):
        path = parent + "/" + node["name"]
        paths.append(path)
        require(
            node["default_node_status"] == "queued"
            and node["complete_trigger"] is None
            and node["repeat"] is None
            and not node["times"],
            "Unexpected scheduling gate",
        )
        require(
            node["limits"]
            == (
                [dict(name=SPEC["limit"], limit=SPEC["capacity"])]
                if path == SPEC["root"]
                else []
            ),
            "Shared capacity or owner differs",
        )
        prepare = path == STEPS["prepare"]["path"]
        require(
            node["events"]
            == ([dict(name=SPEC["event"], initial_value=False)] if prepare else [])
            and node["meters"]
            == (
                [dict(name=SPEC["meter"], min_value=0, max_value=100)]
                if prepare
                else []
            ),
            "Unexpected event or progress range",
        )
        if node["type_id"] == "takler.shell":
            script = inputs.script(node["name"])
            require(
                node["script_path"] == script
                and _parameters(node) == {"TAKLER_SCRIPT": script},
                "Task script or parameter shadowing differs",
            )
            edges = []
            if node["trigger"]:
                for clause in node["trigger"].split(" and "):
                    token, sep, state = clause.partition(" == ")
                    require(sep and state == "complete", "Unexpected trigger condition")
                    prefix = "../" if parent.endswith("/branches") else "./branches/"
                    require(token.startswith(prefix), "Unexpected reference scope")
                    edges.append(token[len(prefix) :])
            claims = node["in_limits"]
            require(
                len(claims) <= 1
                and all(
                    c["limit_name"] == SPEC["limit"] and c["node_path"] is None
                    for c in claims
                ),
                "Unexpected shared claim",
            )
            steps.append(
                dict(path=path, requires=edges, tokens=sum(c["tokens"] for c in claims))
            )
        else:
            kind = "takler.flow" if not parent else "takler.container"
            require(
                node["type_id"] == kind
                and not node["in_limits"]
                and not node["trigger"]
                and (not parent or not node["user_parameters"]),
                "Unexpected container or gate",
            )
            for child in node["children"]:
                visit(child, path)

    visit(root, "")
    require(
        paths
        == [
            SPEC["root"],
            STEPS["prepare"]["path"],
            SPEC["root"] + "/branches",
            *(STEPS[name]["path"] for name in ("left", "right", "merge")),
        ],
        "Tree shape or order differs",
    )
    check_graph(steps)
    return root


def normalized_digest(root, inputs):
    """Only run-private path prefixes vary between paired service directories."""
    raw = json.dumps(root, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    prefix = json.dumps(str(inputs.root), ensure_ascii=False)[1:-1]
    return sha256(raw.replace(prefix, "<RUN>").encode()).hexdigest()
