"""Record private process provenance after an operation, without importing Takler."""

from hashlib import file_digest, sha256
import json
from importlib import metadata
from importlib.machinery import PathFinder
import os
from pathlib import Path
import platform
import sys
import sysconfig
from zipfile import ZipFile

from .pairing import paired_runtime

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
        dist = metadata.distribution(name)
        version = dist.version
    except metadata.PackageNotFoundError:
        version = None
    module = sys.modules.get(name)
    binary = sys.modules.get(f"{name}.{name}")
    data = dict(version=version, loaded=module is not None)
    if version is not None:
        data["site"] = str(Path(dist.locate_file("")).resolve())
    elif PathFinder.find_spec(name) is not None:
        data["unregistered"] = True
    if module is not None:
        data["entry"] = artifact(vars(module)["__file__"])
        for key in ("SERVICE_API", "SUMMARY_API", "API_VERSION"):
            if key in vars(module):
                data[key] = vars(module)[key]
        capabilities = sys.modules.get("takler._native.capabilities")
        if name == PACKAGES[1] and capabilities is not None:
            data["summary_capable"] = capabilities.supports_summary(module)
    if binary is not None:
        data["library"] = artifact(vars(binary)["__file__"])
    return data


def _check_pages(packages, receiver, pages, fallback):
    if any(type(n) is not int or n < 0 for n in (pages, fallback)):
        raise ValueError("Invalid page counts")
    if receiver in RECEIVERS:
        source = packages[RECEIVERS[receiver]]
        if "library" not in source or pages + fallback == 0:
            raise ValueError("Missing native receiver evidence")
    elif receiver == "python":
        if fallback or not pages:
            raise ValueError("Expected strictly decoded pages")
    elif receiver is not None or pages or fallback:
        raise ValueError("Unknown receiver or unattributed pages")


def capture(role, *, inputs, receiver=None, pages=0, fallback=0, client=None):
    """Snapshot this process. Query counters belong to the completed operation."""
    if role not in {"driver", "server", "client", "executor"}:
        raise ValueError("Unknown process role")
    if client is not None:
        usage = client._last_summary
        if usage is None or receiver is not None or pages or fallback:
            raise ValueError("Expected one published summary")
        receiver = usage.source
        if (receiver == "python" and usage.native_pages) or (
            receiver != "python" and usage.python_pages
        ):
            raise ValueError("Inconsistent published page counts")
        if any(
            type(n) is not int or n < 0
            for n in (usage.python_pages, usage.native_pages)
        ):
            raise ValueError("Invalid page counts")
        pages = usage.python_pages + usage.native_pages
        fallback = usage.fallback_pages
    packages = {name: package(name) for name in PACKAGES}
    _check_pages(packages, receiver, pages, fallback)
    command = Path(sys.argv[0]).absolute() if sys.argv else None
    origins = {
        name: str(Path(vars(module)["__file__"]).resolve())
        for name, module in tuple(sys.modules.items())
        if name.startswith("takler.") and module and vars(module).get("__file__")
    }
    return dict(
        command=artifact(command) if command and command.is_file() else None,
        origins=origins,
        published=client is not None,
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


def _wheel(record, name, manifest, directory):
    spec = manifest["packages"][name]
    package = record["packages"][name]
    if package["version"] != spec["version"]:
        raise ValueError(f"Unexpected installed version of {name}")
    site = Path(package["site"])
    prefix = Path(record["prefix"]).resolve()
    if not site.is_relative_to(prefix) or site.name != "site-packages":
        raise ValueError(f"External installation of {name}")
    wheel = directory / spec["wheel"]
    if (
        wheel.parent != directory
        or wheel.is_symlink()
        or artifact(wheel)["sha256"] != spec["sha256"]
    ):
        raise ValueError(f"Unexpected wheel for {name}")
    with ZipFile(wheel) as archive:
        members = set(archive.namelist())
        meta = f"{name}-{spec['version']}.dist-info/METADATA"
        expected = {meta, f"{name}/__init__.py"}
        if name == "takler":
            for path in record["origins"].values():
                relative = Path(path).relative_to(site).as_posix()
                if not relative.startswith("takler/"):
                    raise ValueError("Shadowed Takler module")
                expected.add(relative)
        else:
            target = manifest["target"]
            if target["abi"] != record["abi"] or not record["python"].startswith(
                target["python"] + "."
            ):
                raise ValueError(f"Unexpected ABI for {name}")
            binaries = [
                item
                for item in members
                if item.startswith(name + "/") and item.endswith((".so", ".pyd"))
            ]
            if len(binaries) != 1:
                raise ValueError(f"Expected one library in {wheel}")
            binary = binaries[0]
            expected.add(binary)
        for relative in expected:
            path = site / relative
            if (
                relative not in members
                or path.resolve() != path
                or artifact(path)["sha256"]
                != sha256(archive.read(relative)).hexdigest()
            ):
                raise ValueError(
                    f"Installed payload differs from {wheel.name}: {relative}"
                )
        if package["loaded"]:
            if package["entry"] != artifact(site / name / "__init__.py"):
                raise ValueError(f"Shadowed entry for {name}")
            if name != "takler":
                library = artifact(site / binary)
                if (
                    package.get("library") != library
                    or spec.get("library_sha256", library["sha256"])
                    != library["sha256"]
                ):
                    raise ValueError(f"Wrong loaded library for {name}")
                return site / binary
        elif "library" in package:
            raise ValueError("Library without package entry")


def verify_install(
    record,
    *,
    program,
    inputs,
    manifests,
    command=None,
    receiver=None,
    native_required=False,
):
    """Compare a live installation with trusted, independently verified wheel sets.

    Supply a manifest path per installed distribution, including dormant legacy
    modules. Run after timing. The returned receipt can be retained privately.
    """
    if record.get("command") != (artifact(command) if command else None):
        raise ValueError("Unexpected command path")
    if Path(program).parent.parent.resolve() != Path(record["prefix"]).resolve():
        raise ValueError("Interpreter outside installation prefix")
    packages = record["packages"]
    installed = {
        name
        for name, data in packages.items()
        if data["version"]
        or data["loaded"]
        or "library" in data
        or data.get("unregistered")
    }
    if (
        set(manifests) != installed
        or "takler" not in installed
        or set(packages) != set(PACKAGES)
    ):
        raise ValueError("Unexpected installed distributions")
    receipts = {}
    libraries = {}
    for name, path in manifests.items():
        path = Path(path)
        manifest = json.loads(path.read_text())
        binary = _wheel(record, name, manifest, path.parent)
        if binary is not None:
            libraries[name] = binary
        receipts[name] = dict(
            manifest=artifact(path),
            wheel=manifest["packages"][name],
            commit=manifest.get("commit"),
            format=manifest.get("format", 1),
        )
    verify(record, program=program, inputs=inputs, libraries=libraries)
    core, old = PACKAGES[1:]
    if (
        core in installed
        and receipts[core]["manifest"] != receipts["takler"]["manifest"]
    ):
        raise ValueError("Core and main wheel are not paired")
    if core in libraries:
        data = packages[core]
        if not paired_runtime(
            data.get("SERVICE_API"), data["version"], data.get("SUMMARY_API")
        ):
            raise ValueError("Incompatible installed Core")
        if data["version"] == "0.1.6" and data.get("summary_capable") is not True:
            raise ValueError("Incomplete Summary interface")
    if record["role"] == "server" and core not in libraries:
        raise ValueError("Missing service library")
    query = record["query"]
    _check_pages(packages, **query)
    if query["receiver"] != receiver:
        raise ValueError("Unexpected receiver")
    if (
        receiver is not None
        and receipts["takler"]["format"] == 2
        and not record["published"]
    ):
        raise ValueError("Missing published summary counters")
    if receiver == "combined" and (
        core not in libraries or packages[core].get("SUMMARY_API") != 1
    ):
        raise ValueError("Missing combined receiver")
    if receiver == "standalone":
        if (
            old not in libraries
            or packages[old]["version"] != "0.1.0"
            or type(packages[old].get("API_VERSION")) is not int
            or packages[old]["API_VERSION"] != 1
        ):
            raise ValueError("Incompatible standalone receiver")
        if core in installed and receipts["takler"]["format"] == 2:
            raise ValueError("Standalone receiver with Core")
    if native_required and (
        receiver not in RECEIVERS or not query["pages"] or query["fallback"]
    ):
        raise ValueError("Expected exclusively native pages")
    return receipts
