"""Resolve a single frozen workflow row and its actual local components."""

from hashlib import sha256
from importlib.metadata import version, PackageNotFoundError
import os
from pathlib import Path
import shutil
import subprocess
import time

from ..harness.forecast import REQUIREMENTS
from ..harness.runtime import EnvironmentBlocked
from ..paths import ASSETS


def paired_runtime(api, distribution):
    """Support archived S4 workflow evidence and the S5 recovery runtime."""
    return type(api) is int and (api, distribution) in ((9, "0.1.4"), (10, "0.1.5"))


def digest(path):
    return sha256(path.read_bytes()).hexdigest()


def select(name, client, transport):
    try:
        from ..harness.monitoring.qualification import workflows
    except ImportError as exc:
        raise EnvironmentBlocked("EXE-004 requires the paired Takler package") from exc
    for row in workflows():
        if (row["child_client"], row["child_transport"]) == (client, transport) and (
            name is None or row["id"] == name
        ):
            return row
    raise EnvironmentBlocked(
        "EXE-004 needs W01–W06 with Python/gRPC or W07–W12 with Go/HTTP"
    )


def components(service):
    binary = Path(os.environ.get("SCENARIO_ORVIX_BIN", ""))
    for name, path in (
        ("orvix", binary),
        ("child", service.client_bin),
        ("takler-server", service.bin / "takler-server"),
    ):
        if not (path.is_absolute() and path.is_file() and os.access(path, os.X_OK)):
            raise EnvironmentBlocked(
                f"EXE-004 needs an absolute executable path for {name}"
            )
    if binary.name != "orvix":
        raise EnvironmentBlocked("SCENARIO_ORVIX_BIN must be named orvix")
    try:
        import takler_core_native as native
        from takflow.backends.takler import TaklerBackend
        from takflow.spec.jobspec import contract_version
        from takler.preflight import preflight
        from takler.client.results import wait_for_result

        TaklerBackend()
        packages = {
            key: version(key) for key in ("takler", "takler-core-native", "takflow")
        }
        if not paired_runtime(native.SERVICE_API, packages["takler-core-native"]):
            raise EnvironmentBlocked(
                "EXE-004 requires takler-core-native 0.1.4 with API 9 or 0.1.5 with API 10"
            )
        if not callable(preflight) or not callable(wait_for_result):
            raise EnvironmentBlocked(
                "EXE-004 needs the paired monitor, preflight and result reader"
            )
        jobspec = str(contract_version())
    except (ImportError, AttributeError, PackageNotFoundError) as exc:
        raise EnvironmentBlocked(
            "EXE-004 needs the workflow group and paired Takler with native service API 9 or 10"
        ) from exc
    service.env["PATH"] = f"{binary.parent}:{service.env['PATH']}"
    service.env["PYTHONDONTWRITEBYTECODE"] = "1"
    service.env["TZ"] = "UTC"
    for name in ("orvix", "bash", "timeout", "ss"):
        if not shutil.which(name, path=service.env["PATH"]):
            raise EnvironmentBlocked(f"EXE-004 requires {name}")
    try:
        orvix = subprocess.check_output(
            [str(binary), "version"], text=True, timeout=5, env=service.env
        ).strip()
    except (OSError, subprocess.SubprocessError) as exc:
        raise EnvironmentBlocked("Cannot read the local Orvix version") from exc
    return dict(
        packages=packages,
        jobspec=jobspec,
        native_api=native.SERVICE_API,
        native_sha256=digest(Path(native.takler_core_native.__file__)),
        orvix=dict(version=orvix, binary=str(binary), sha256=digest(binary)),
        child=dict(
            binary=str(service.client_bin),
            sha256=digest(service.client_bin),
            client=service.client_kind,
            transport=service.transport,
        ),
        inputs={
            name: digest(ASSETS / name)
            for name in (
                "controlled.takler",
                "workflow_body.sh",
                "forecast/requirements.toml",
                "full_monitor/workflow-matrix.csv",
            )
        },
    )


def prepare(evidence, service):
    start = time.monotonic()
    service.workflow_deadline = start + REQUIREMENTS["controls"]["workflow_seconds"]
    row = select(os.getenv("SCENARIO_FORECAST"), service.client_kind, service.transport)
    evidence.report["workflow"] = row
    evidence.report["workflow_start"] = start
    evidence.write_json("components.json", components(service))
