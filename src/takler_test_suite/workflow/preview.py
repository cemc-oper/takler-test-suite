"""Reconcile both definition routes and check the absence of preflight effects."""

from contextlib import contextmanager
from contextvars import ContextVar
from copy import deepcopy
from dataclasses import asdict
from hashlib import sha256
import os
import secrets
import sys
import time
import uuid

from takler.client import TaklerServiceClient
from takler.core import Bunch, Flow, Task, Limit
from takler.preflight import preflight
from takler.tasks.shell import ShellScriptTask
from takler.tasks.shell.shell_render import (
    MAX_SUBMIT_COMMAND_BYTES,
    MAX_JOB_SCRIPT_BYTES,
)

from ..harness.forecast import STEPS
from ..harness.runtime import require
from .definitions import (
    Inputs,
    make_templates,
    normalized_digest,
    python_definition,
    takflow_definition,
    validate_graph,
)
from .inputs import digest

_ACTIVE = ContextVar("forecast_preview", default=None)
_INSTALLED = False


def _audit(event, args):
    effects = _ACTIVE.get()
    if effects is None:
        return
    if event == "open":
        if args[2] & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_APPEND | os.O_TRUNC):
            effects["writes"] += 1
    elif event in (
        "os.remove",
        "os.rename",
        "os.rmdir",
        "os.mkdir",
        "os.link",
        "os.chmod",
        "os.symlink",
        "os.truncate",
        "tempfile.mkstemp",
        "tempfile.mkdtemp",
    ):
        effects["writes"] += 1
    elif event in (
        "subprocess.Popen",
        "os.exec",
        "os.fork",
        "os.system",
        "os.posix_spawn",
        "socket.connect",
    ):
        effects["process_or_network"] += 1


@contextmanager
def observe_effects():
    """Only watch the synchronous preview thread, excluding the live reader."""
    global _INSTALLED
    if not _INSTALLED:
        sys.addaudithook(_audit)
        _INSTALLED = True
    tracked = {
        fn.__code__: fn.__name__
        for fn in (
            uuid.uuid4,
            secrets.token_urlsafe,
            Bunch.add_flow,
            Flow.begin,
            Flow.ensure_definition_generation,
            Task.increment_try_no,
            Task.run,
            Task.before_run,
            Limit.increment,
            ShellScriptTask.submit,
            ShellScriptTask.create_job_script,
        )
    }
    effects = dict(writes=0, process_or_network=0, hooks=[])
    previous = sys.getprofile()

    def count(frame, event, arg):
        if event == "call" and frame.f_code in tracked:
            effects["hooks"].append(tracked[frame.f_code])

    token = _ACTIVE.set(effects)
    sys.setprofile(count)
    try:
        yield effects
    finally:
        sys.setprofile(previous)
        _ACTIVE.reset(token)


def _manifest(root):
    items = {}
    for name in ("python.json", "takflow.json", "templates", "jobs", "data"):
        path = root / name
        if not path.exists():
            continue
        for item in [path, *sorted(path.rglob("*"))]:
            items[str(item.relative_to(root))] = dict(
                mode=item.stat().st_mode,
                sha256=digest(item) if item.is_file() else None,
            )
    return items


def _variants(root, inputs):
    for name, field, rule in (
        ("variable", "template", "undefined"),
        ("cycle", "template", "include_cycle"),
        ("outside", "template", "outside_roots"),
        ("dynamic", "template", "unsupported_statement"),
        ("script", "TAKLER_SCRIPT", "missing_parameter"),
        ("reference", "trigger", "unresolved_reference"),
        ("capacity", "in_limits[0]", "invalid_reference"),
        ("plugin", "definition", "unknown_type"),
        ("large", "template", "script_too_large"),
        ("command", "TAKLER_SHELL_JOB_CMD", "command_too_large"),
        ("time", "times", "invalid_field"),
    ):
        copy = deepcopy(root)
        task = copy["children"][0]
        node = STEPS["prepare"]["path"]
        if name in ("variable", "cycle", "outside", "dynamic"):
            task["script_path"] = task["user_parameters"][0]["value"] = inputs.script(
                name
            )
        elif name == "script":
            task["script_path"] = None
            task["user_parameters"] = []
        elif name == "reference":
            task["trigger"] = "./missing == complete"
        elif name == "capacity":
            node = STEPS["left"]["path"]
            copy["children"][1]["children"][0]["in_limits"][0]["tokens"] = 3
        elif name == "plugin":
            task["type_id"] = "custom.unsafe"
        elif name == "large":
            task["user_parameters"].append(
                dict(name="BODY", value="x" * (MAX_JOB_SCRIPT_BYTES + 1))
            )
        elif name == "command":
            task["user_parameters"].append(
                dict(
                    name="TAKLER_SHELL_JOB_CMD",
                    value="x" * (MAX_SUBMIT_COMMAND_BYTES + 1),
                )
            )
        elif name == "time":
            task["times"] = [{"time": "25:70"}]
        expected = "unverified" if name in ("dynamic", "plugin") else "failed"
        yield (
            name,
            dict(kind="takler.definition", schema_version=1, root=copy),
            expected,
            node,
            field,
            rule,
        )


def check_previews(inputs, flow, files, roots):
    before = flow.to_dict()
    manifest = _manifest(inputs.root)
    require(
        all(
            item["mode"] & 0o222 == 0
            for name, item in manifest.items()
            if name.startswith("templates")
        ),
        "Template tree must be read-only",
    )
    require(
        not any(k == "jobs" or k.startswith("data/") for k in manifest),
        "Unexpected job before preview",
    )
    problems = {}

    def inspect(source):
        return preflight(source, template_roots=inputs.templates)

    documents = {name: path.read_bytes() for name, path in files.items()}
    started = time.monotonic_ns()
    with observe_effects() as effects:
        live = inspect(flow)
        require(
            live.ok and live.node_count == 6 and len(live.jobs) == 4,
            "Builder preview failed",
        )
        for job in live.jobs:
            require(
                {
                    "TAKLER_PASS",
                    "TAKLER_ATTEMPT_ID",
                    "TAKLER_HOST",
                    "TAKLER_PORT",
                    "TAKLER_JOBOUT",
                    "TAKLER_JOB",
                }
                <= set(job.assumptions),
                "Runtime assumptions missing",
            )
        for kind, root in roots.items():
            require(inspect(documents[kind]) == live, "Different v1 preview")
            problems[kind] = {}
            for name, doc, expected, node, field, rule in _variants(root, inputs):
                report = inspect(doc)
                matches = [
                    item
                    for item in (*report.problems, *report.unverified)
                    if (item.node, item.field, item.code) == (node, field, rule)
                ]
                require(
                    report.status == expected and len(matches) == 1,
                    f"Wrong preflight result for {kind}/{name}",
                )
                problems[kind][name] = dict(status=report.status, **asdict(matches[0]))
    elapsed = time.monotonic_ns() - started
    require(
        problems["python"] == problems["takflow"], "Negative preflight results differ"
    )
    require(
        not any(effects.values()), "Preview invoked a hook, write or external action"
    )
    require(
        before == flow.to_dict()
        and flow.definition_generation is None
        and flow.limits[0].value == 0
        and not flow.limits[0].node_paths,
        "Builder state or authorization changed",
    )
    require(
        _manifest(inputs.root) == manifest, "Preflight changed the directory manifest"
    )
    return dict(
        success=asdict(live),
        controls=problems,
        effects=effects,
        manifest=manifest,
        elapsed_ns=elapsed,
        builder_unchanged=True,
        files_unchanged=True,
    )


def reader_client(service):
    return TaklerServiceClient(
        host="127.0.0.1",
        port=service.port,
        transport_name=service.transport,
        secret_file=getattr(service, "env", {}).get("TAKLER_SECRET_FILE"),
        retry_window=0,
        single_timeout=5,
    )


def _snapshot(reader):
    view = reader.refresh(10)
    require(
        view.ordered_paths == ("/",) and view.service["status"] == "running",
        "Preview needs a fresh service without registered flows",
    )
    return dict(
        session=view.session_id,
        position=view.position.model_dump(),
        public_sha256=sha256(b"\n".join(view.iter_records())).hexdigest(),
    )


def qualify(evidence, service):
    inputs = Inputs(
        evidence.directory, service.client_bin, service.control_timeouts["child"]
    )
    templates = make_templates(inputs)
    flow, python = python_definition(inputs)
    files = {"python": python, "takflow": takflow_definition(inputs)}
    roots = {
        name: validate_graph(path.read_bytes(), inputs) for name, path in files.items()
    }
    require(roots["python"] == roots["takflow"], "Definition documents differ")
    graph = normalized_digest(roots["python"], inputs)
    selected = files[evidence.report["workflow"]["definition"]]
    evidence.write_json(
        "definitions.json",
        dict(
            templates=templates,
            normalized_sha256=graph,
            documents={name: digest(path) for name, path in files.items()},
            selected=selected.name,
        ),
    )
    with reader_client(service).open_monitor() as reader:
        before = _snapshot(reader)
        result = check_previews(inputs, flow, files, roots)
        after = _snapshot(reader)
        require(
            before == after,
            "Preview changed the service, visible tree or observation version",
        )
    evidence.write_json("preflight.json", dict(before=before, after=after, **result))
    return selected, dict(
        definition_pair=True,
        graph_sha256=graph,
        preflight=True,
        controls_per_route=len(result["controls"]["python"]),
        no_side_effects=True,
    )
