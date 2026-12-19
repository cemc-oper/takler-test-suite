"""Bind actual Orvix files and running processes to the matching public attempt."""

import json
from pathlib import Path
import shlex
import subprocess
import time

import yaml

from ..harness.forecast import STEPS
from ..harness.jobs import process_identity
from ..harness.runtime import require, wait_for
from .inputs import digest


def stamp():
    return time.clock_gettime_ns(time.CLOCK_BOOTTIME)


def read(root, name):
    return json.loads((root / name).read_bytes())


def status(service, sidecar, binary):
    result = subprocess.run(
        [binary, "status", "--format", "json", str(sidecar)],
        cwd=service.directory,
        env=service.env,
        text=True,
        capture_output=True,
        timeout=5,
    )
    require(result.returncode == 0, "Orvix status failed")
    return json.loads(result.stdout)


def receipt(jobs, name, node):
    root = jobs.evidence.directory
    service = jobs.service
    components = read(root, "components.json")
    runtime = node["groups"]["runtime"]
    refs = node["groups"]["artifacts"]
    path = STEPS[name]["path"]
    attempt = runtime["attempt_id"]
    key = jobs.key(path, attempt)
    interval = jobs.intervals[key]
    pid = interval["pid"]
    require(
        process_identity(pid) == interval["start_ticks"]
        and str(pid) == runtime["task_id"],
        "Kernel PID or start tick differs from Init",
    )
    require(
        runtime["try_no"] == 1
        and runtime["started_at"]
        and not runtime["submission_unknown_reason"],
        "Invalid or unresolved execution identity",
    )
    home = root / "jobs"
    job = Path(f"{home}{path}.job{attempt}")
    output = Path(f"{home}{path}.{attempt}")
    sidecar = Path(f"{job}.info.yaml")
    generated = Path(f"{job}.submit")
    require(
        refs["job_ref"] == dict(path=str(job), origin="current")
        and refs["jobout_ref"] == dict(path=str(output), origin="current")
        and refs["orvix_info_path"] == str(sidecar),
        "Public artifacts are not scoped to this attempt",
    )
    wait_for("Orvix sidecar", sidecar.is_file, timeout=5, interval=0.02)
    for file in (job, generated, output, sidecar, Path(f"{job}.submit.log")):
        require(
            file.is_file()
            and not file.is_symlink()
            and file.resolve().is_relative_to(home.resolve()),
            "Missing or misplaced Orvix artifact",
        )
    info = yaml.safe_load(sidecar.read_bytes())
    require(
        info["version"] == components["orvix"]["version"]
        and info["scheduler"] == "local"
        and str(info["job_id"]) == str(pid)
        and info["script_source"] == str(job)
        and info["script_generated"] == str(generated),
        "Orvix receipt identity mismatch",
    )
    require(
        info["directives"]
        == [
            dict(key="scheduler", value="local"),
            dict(key="job-name", value="forecast_" + name),
            dict(key="output", value=str(output)),
        ],
        "Resource directives differ",
    )
    binary = components["orvix"]["binary"]
    observed = status(service, sidecar, binary)
    require(
        observed["scheduler"] == "local"
        and observed["state"] == "RUNNING"
        and not observed["terminal"]
        and str(observed["job_id"]) == str(pid),
        "No independent active receipt",
    )
    child = components["child"]
    require(
        digest(service.client_bin) == child["sha256"], "Selected child binary changed"
    )
    call = (
        "child() { timeout --foreground "
        + str(service.control_timeouts["child"])
        + "s "
        + shlex.quote(child["binary"])
        + ' "$@"; }'
    )
    for file in (job, generated):
        body = file.read_text().splitlines()
        require(
            body.count(call) == 1
            and 'export SCN09_FLOW="forecast"' in body
            and f'export TAKLER_NAME="{path}"' in body
            and f'export TAKLER_ATTEMPT_ID="{attempt}"' in body,
            "Rendered child or inherited value differs",
        )
    preview = read(root, "preflight.json")["success"]
    predicted = next(job for job in preview["jobs"] if job["node"] == path)
    require(
        job.stat().st_size == predicted["script_bytes"]
        and len(("orvix submit --scheduler local " + shlex.quote(str(job))).encode())
        == predicted["command_bytes"],
        "Actual sizes differ from preflight",
    )
    return dict(
        path=path,
        attempt=attempt,
        generation=node["summary"]["definition_generation"],
        key=key,
        pid=pid,
        start_ticks=interval["start_ticks"],
        sampled_ns=stamp(),
        sidecar=str(sidecar.relative_to(root)),
        sidecar_sha256=digest(sidecar),
        running=observed,
        child_sha256=child["sha256"],
        script_bytes=job.stat().st_size,
        script_sha256=digest(job),
        generated_sha256=digest(generated),
        command_bytes=predicted["command_bytes"],
    )


def check_departed(jobs, item):
    root = jobs.evidence.directory
    sidecar = root / item["sidecar"]
    require(digest(sidecar) == item["sidecar_sha256"], "Orvix receipt changed")
    final = status(
        jobs.service, sidecar, read(root, "components.json")["orvix"]["binary"]
    )
    require(
        final["terminal"]
        and final["scheduler"] == "local"
        and str(final["job_id"]) == str(item["pid"]),
        "Orvix still reports a local process",
    )
    # Local FINISHED alone cannot distinguish a shell failure from success.
    item.update(terminal=final, terminal_ns=stamp())
