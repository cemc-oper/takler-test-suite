"""Private process evidence retained even if readiness is never reported."""

import asyncio
import hashlib
import json
import os
from pathlib import Path
import re
import resource
import subprocess
import sys

from .handoff import clocks


def ticks(pid):
    try:
        raw = Path(f"/proc/{pid}/stat").read_text()
    except (FileNotFoundError, ProcessLookupError):
        return None
    return int(raw.rsplit(")", 1)[1].split()[19])


def listeners(ports):
    if not ports:
        return None
    selector = " or ".join(f"sport = :{p}" for p in ports)
    return subprocess.check_output(
        ["ss", "-H", "-ltnp", selector], text=True, timeout=3
    ).splitlines()


def libraries(pid):
    paths = set()
    for row in Path(f"/proc/{pid}/maps").read_text().splitlines():
        fields = row.split(None, 5)
        if len(fields) == 6 and fields[5].startswith("/") and ".so" in fields[5]:
            paths.add(fields[5])
    return sorted(paths)


class Lifecycle:
    def __init__(self, file, pid, role, program, ports=()):
        self.file = file
        self.data = {
            "pid": pid,
            "role": role,
            "program": str(program),
            "observer": os.getpid(),
            "start": clocks(),
            "ticks": ticks(pid),
            "ports": list(ports),
            "ready": None,
            "expected_refusal": False,
            "errors": [],
            "cleanup_verified": False,
        }
        self.write()

    def write(self):
        temporary = self.file.with_suffix(".tmp")
        temporary.write_text(json.dumps(self.data, indent=2) + "\n")
        temporary.replace(self.file)

    def error(self, where, error):
        self.data["errors"].append(
            {"stage": where, "type": type(error).__name__, "at": clocks()}
        )
        self.write()

    def sample_imports(self):
        """Retain the last successful map sample if startup ends abruptly."""
        if self.data.get("native_before_ready"):
            return
        pid = self.data["pid"]
        try:
            paths = libraries(pid)
        except (FileNotFoundError, ProcessLookupError):
            return
        if (
            paths
            and self.data["ticks"] is not None
            and ticks(pid) == self.data["ticks"]
        ):
            self.data["startup_libraries"] = paths
            self.data["native_before_ready"] = any(
                Path(p).name.startswith("takler_core_native.") for p in paths
            )
            self.write()

    async def read_ready(self, reader, timeout):
        async with asyncio.timeout(timeout):
            while True:
                try:
                    return await asyncio.wait_for(reader.readline(), 0.25)
                except TimeoutError:
                    self.sample_imports()

    def ready(self, ports):
        data = self.data
        data["ports"] = list(ports)
        pid = data["pid"]
        try:
            lines = listeners(ports)
            data["listeners"] = lines
            if (
                not all(
                    any(
                        re.search(rf":{port}\s", line)
                        and re.findall(r"pid=(\d+),", line) == [str(pid)]
                        for line in lines
                    )
                    for port in ports
                )
                or not lines
            ):
                raise RuntimeError("Incomplete listener ownership")
            paths = data["libraries"] = libraries(pid)
            (native,) = [
                p for p in paths if Path(p).name.startswith("takler_core_native.")
            ]
            data["native_sha256"] = hashlib.sha256(
                Path(native).read_bytes()
            ).hexdigest()
            data["executable"] = str(Path(f"/proc/{pid}/exe").resolve(strict=True))
            if data["ticks"] is None or ticks(pid) != data["ticks"]:
                raise RuntimeError("Unverified launch identity")
            data["ready"] = clocks()
        except BaseException as exc:
            self.error("readiness_observer", exc)
            raise
        self.write()

    def finish(self, code, *, free, forced, expected=0):
        data = self.data
        if data.get("exit") is not None:
            raise RuntimeError("Duplicate exit record")
        data.update(
            exit=clocks(),
            returncode=code,
            signal=-code if code is not None and code < 0 else None,
            expected=expected,
            port_free=free,
            forced=forced,
            exited_before_ready=data["ready"] is None,
            process_gone=ticks(data["pid"]) is None,
        )
        if data["signal"]:
            data["core_limit"] = resource.getrlimit(resource.RLIMIT_CORE)[0]
            pattern = Path("/proc/sys/kernel/core_pattern").read_text().strip()
            data["core_destination"] = "handler" if pattern.startswith("|") else "file"
            data["local_dumps"] = [
                p.name for p in self.file.parent.glob("core*") if p.is_file()
            ]
        data["cleanup_verified"] = (
            code is not None
            and data["ticks"] is not None
            and data["process_gone"]
            and free is True
            and bool(data["ports"])
            and not forced
        )
        data["passed"] = (
            data["cleanup_verified"]
            and code == expected
            and (data["ready"] is not None or data["expected_refusal"])
            and not data["errors"]
        )
        self.write()
        return data["cleanup_verified"]


def check_ports(lifecycle):
    try:
        rows = listeners(lifecycle.data["ports"])
    except (OSError, subprocess.SubprocessError) as exc:
        lifecycle.error("port_observer", exc)
        return None
    return not rows if rows is not None else None


def interrupted(lifecycle):
    """Capture the active exception without logging credentials or commands."""
    exc = sys.exception()
    if exc is not None:
        lifecycle.error(
            "before_ready" if lifecycle.data["ready"] is None else "observer", exc
        )
