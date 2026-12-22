"""Version and resource evidence for the current run, excluding command lines."""

import asyncio
import hashlib
import json
import os
import platform
import subprocess
from importlib.metadata import version
from pathlib import Path
from time import monotonic as adjusted_clock, time

import takler
from takler.logging.backends import get_backend
from takler_core_native import takler_core_native as native

from takler_test_suite.harness.capacity import descendants
from takler_test_suite.harness.installed_runtime import pinned_service
from takler_test_suite.paths import ROOT

from .clock import CLOCK_NAME, monotonic


def revision(root):
    if not (root / ".git").exists():
        return None

    def git(*args):
        return subprocess.check_output(
            ["git", *args], cwd=root, timeout=5, text=True
        ).strip()

    return dict(
        commit=git("rev-parse", "HEAD"), dirty=bool(git("status", "--porcelain"))
    )


def source_digest(root):
    digest = hashlib.sha256()
    for path in sorted(root.rglob("*.py")):
        digest.update(path.relative_to(root).as_posix().encode() + b"\0")
        digest.update(hashlib.sha256(path.read_bytes()).digest())
    return digest.hexdigest()


def logging_backend():
    backend = type(get_backend()).__name__
    return dict(
        name=backend, loguru=version("loguru") if backend == "LoguruBackend" else None
    )


def environment():
    cpu = next(
        (
            line.partition(":")[2].strip()
            for line in Path("/proc/cpuinfo").read_text().splitlines()
            if line.startswith("model name")
        ),
        platform.machine(),
    )
    return dict(
        suite=revision(ROOT),
        takler=pinned_service() or revision(Path(takler.__file__).resolve().parents[2]),
        lock_sha256=hashlib.sha256((ROOT / "uv.lock").read_bytes()).hexdigest(),
        replay_sha256=source_digest(Path(__file__).parent),
        takler_sha256=source_digest(Path(takler.__file__).resolve().parent),
        service_api=native.SERVICE_API,
        versions={p: version(p) for p in ("takler", "takler-core-native", "grpcio")},
        native_sha256=hashlib.sha256(Path(native.__file__).read_bytes()).hexdigest(),
        python=platform.python_version(),
        kernel=platform.release(),
        clock=CLOCK_NAME,
        machine=platform.machine(),
        logging_backend=logging_backend(),
        cpu=cpu,
        affinity=sorted(os.sched_getaffinity(0)),
        memory_bytes=os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES"),
        background=os.environ.get("SCENARIO_REPLAY_BACKGROUND", "unknown"),
    )


async def sample_resources(directory, pid, stop):
    """Sample only the driver and its children. RSS may include shared pages."""
    with (directory / "replay-resources.jsonl").open("w") as stream:
        while not stop.is_set():
            started = monotonic()
            utc = time()
            adjusted = adjusted_clock()
            rows = await asyncio.to_thread(descendants, os.getpid(), server_pid=pid)
            stream.write(
                json.dumps(dict(at=started, utc=utc, adjusted=adjusted, processes=rows))
                + "\n"
            )
            stream.flush()
            try:
                await asyncio.wait_for(stop.wait(), 1)
            except TimeoutError:
                continue
