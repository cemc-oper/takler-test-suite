"""Private build provenance for the Linux CAP-007 runner."""

from importlib.metadata import version
import os
from pathlib import Path
import re
import subprocess
import sys

import takler
from takler_core_native import takler_core_native as native

from ...paths import ROOT, SOURCE_DIR
from ...replay.environment import source_digest
from ...schedule.evidence import identity
from ...schedule.provenance import environment
from .evidence import require
from .qualification import CONFIG, digest


def command(*args):
    return subprocess.check_output(
        args, text=True, stderr=subprocess.PIPE, timeout=8
    ).strip()


def go_build():
    path = Path(os.environ.get("SCENARIO_GO_MONITOR", "")).resolve(strict=True)
    require(
        path.is_file() and os.access(path, os.X_OK), "missing executable monitor probe"
    )
    data = command("go", "version", "-m", str(path))
    fields = {}
    for line in data.splitlines():
        if line.lstrip().startswith("build\t"):
            key, _, value = line.split("\t")[-1].partition("=")
            fields[key] = value
    commit = fields.get("vcs.revision", "")
    require(
        "\tpath\tgithub.com/cemc-oper/takler-client/internal/monitorprobe\n" in data
        and re.fullmatch("[0-9a-f]{40}", commit)
        and fields.get("vcs.modified") == "false"
        and fields.get("-trimpath") == "true"
        and fields.get("GOOS") == "linux",
        "use a clean traceable Go monitor build",
    )
    return dict(
        path=str(path),
        sha256=digest(path),
        commit=commit,
        go=data.splitlines()[0].rsplit(" ", 1)[-1],
        arch=fields["GOARCH"],
        trimpath=True,
    )


def machine(root, *, suite_tree=None):
    path = root if root.exists() else root.parent
    require(
        not root.is_relative_to(Path(takler.__file__).resolve().parents[2]),
        "use a directory outside the service checkout",
    )
    base = environment()
    if suite_tree is not None:
        # Bind a staged test harness to its exact Git tree before the first
        # trial. Preserve the dirty bit and parent revision in the manifest.
        require(
            re.fullmatch("[0-9a-f]{40}", suite_tree)
            and command("git", "-C", str(ROOT), "write-tree") == suite_tree
            and not command("git", "-C", str(ROOT), "diff", "--name-only")
            and not command(
                "git", "-C", str(ROOT), "ls-files", "--others", "--exclude-standard"
            ),
            "suite tree changed",
        )
        base["suite_tree"] = suite_tree
    require(
        base["logging_backend"] == dict(name="StdlibBackend", loguru=None)
        and base["clock"] == CONFIG["clock"]
        and base["suite"]
        and base["takler"]
        and (suite_tree is not None or not base["suite"]["dirty"])
        and not base["takler"]["dirty"],
        "run against two clean checkouts and the standard logging backend",
    )
    return dict(
        **base,
        go_monitor=go_build(),
        source_sha256=source_digest(SOURCE_DIR),
        executable=str(Path(sys.executable).resolve(strict=True)),
        suite_path=str(ROOT),
        native_path=str(Path(native.__file__).resolve(strict=True)),
        takler_path=str(Path(takler.__file__).resolve(strict=True)),
        fs_type=command("findmnt", "-n", "-o", "FSTYPE", "-T", str(path)),
        device=path.stat().st_dev,
        tmux=command("tmux", "-V"),
        rustc=command("rustc", "--version"),
        libraries={
            name: version(name) for name in ("textual", "pydantic", "protobuf", "httpx")
        },
        tick_hz=os.sysconf("SC_CLK_TCK"),
    )


def peer(ready, machine, item):
    identity(machine, ready)
    require(
        ready["plan"] == item["plan"]
        and ready["interval"] == CONFIG["watchdog_seconds"]
        and ready["monitor_source"] == machine["source_sha256"]
        and ready["monitor_protocol"] == 1,
        "peer and candidate inputs differ",
    )
