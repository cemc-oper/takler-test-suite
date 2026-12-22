"""Record private process provenance after an operation, without importing Takler."""

from hashlib import file_digest
from importlib import metadata
import os
from pathlib import Path
import platform
import sys
import sysconfig

PACKAGES = ("takler", "takler_core_native", "takler_summary_kernel")
RECEIVERS = {"combined": PACKAGES[1], "standalone": PACKAGES[2]}


def artifact(path):
    path = Path(path)
    if not path.is_absolute() or not path.is_file():
        raise ValueError(f"Missing absolute artifact path: {path}")
    with path.open("rb") as stream:
        sha = file_digest(stream, "sha256").hexdigest()
    return dict(path=str(path), resolved=str(path.resolve()), sha256=sha)


def package(name):
    # Reading distribution metadata must not initialize a module or run a lazy export.
    try:
        version = metadata.version(name)
    except metadata.PackageNotFoundError:
        version = None
    module = sys.modules.get(name)
    binary = sys.modules.get(f"{name}.{name}")
    data = dict(version=version, loaded=module is not None)
    if module is not None:
        data["entry"] = artifact(vars(module)["__file__"])
        for key in ("SERVICE_API", "SUMMARY_API", "API_VERSION"):
            if key in vars(module):
                data[key] = vars(module)[key]
    if binary is not None:
        data["library"] = artifact(vars(binary)["__file__"])
    return data


def capture(role, *, inputs, receiver=None, pages=0, fallback=0):
    """Snapshot this process. Query counters belong to the completed operation."""
    if role not in {"driver", "server", "client", "executor"}:
        raise ValueError("Unknown process role")
    if any(type(n) is not int or n < 0 for n in (pages, fallback)):
        raise ValueError("Invalid page counts")
    packages = {name: package(name) for name in PACKAGES}
    if receiver in RECEIVERS:
        source = packages[RECEIVERS[receiver]]
        if "library" not in source or pages + fallback == 0:
            raise ValueError("Missing native receiver evidence")
    elif receiver == "python":
        if fallback or not pages:
            raise ValueError("Expected strictly decoded pages")
    elif receiver is not None or pages or fallback:
        raise ValueError("Unknown receiver or unattributed pages")
    return dict(
        schema=1,
        role=role,
        pid=os.getpid(),
        program=artifact(sys.executable),
        prefix=sys.prefix,
        python=platform.python_version(),
        abi=sysconfig.get_config_var("SOABI"),
        packages=packages,
        inputs={key: artifact(path) for key, path in inputs.items()},
        query=dict(receiver=receiver, pages=pages, fallback=fallback),
    )


def external(role, pid, program, version, *, inputs):
    """Bind an observed external process to a specific executable on Linux."""
    if type(pid) is not int or pid <= 0 or not version:
        raise ValueError("Missing process identity")
    if not Path(f"/proc/{pid}/exe").samefile(program):
        raise ValueError("External program mismatch")
    return dict(
        schema=1,
        role=role,
        pid=pid,
        program=artifact(program),
        version=version,
        inputs={key: artifact(path) for key, path in inputs.items()},
    )


def verify(record, *, program, inputs, libraries):
    """Recheck paths while the measured installation is still available."""
    if record["schema"] != 1 or record["program"] != artifact(program):
        raise ValueError("Unexpected interpreter or executable")
    if record["inputs"] != {name: artifact(path) for name, path in inputs.items()}:
        raise ValueError("Changed inputs")
    packages = record.get("packages", {})
    actual = {}
    for name, data in packages.items():
        if data["loaded"] and data["entry"] != artifact(data["entry"]["path"]):
            raise ValueError(f"Changed entry for {name}")
        if "library" in data:
            actual[name] = data["library"]
    if actual != {name: artifact(path) for name, path in libraries.items()}:
        raise ValueError("Loaded library mismatch")
