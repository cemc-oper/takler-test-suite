"""Frozen recovery cases and v3 test inputs, separate from service decisions."""

import csv
from itertools import product
import json
import os
from pathlib import Path
import stat
from unittest.mock import patch

from ..harness.runtime import EnvironmentBlocked, require
from ..paths import ASSETS, ROOT
from .receipts import Ticket

A = "/source/a"
B = "/source/b"
OTHER = "/other/competitor"
EVENTS = ("accepted", "reply_lost", "init", "terminal")
POSITIONS = ("before", "pinned", "published")
BOUNDARIES = tuple(product(EVENTS, POSITIONS))
MATRIX = ASSETS / "recovery/recovery.csv"


def matrix():
    with MATRIX.open(encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    require(
        [r["id"] for r in rows] == [f"R{i:02d}" for i in range(1, 19)]
        and all(r["case"] == "RCV-005" and all(r.values()) for r in rows),
        "Recovery matrix drift",
    )
    return rows


def private_root(root):
    path = Path(root).resolve()
    if (
        path.is_relative_to(ROOT)
        or path.is_relative_to(ROOT.parent / "takler")
        or path.is_relative_to(ROOT.parent / "takler-client")
    ):
        raise EnvironmentBlocked("Use a private directory outside the checkout")
    path.mkdir(mode=0o700, parents=True, exist_ok=True)
    info = path.stat()
    if info.st_uid != os.geteuid() or stat.S_IMODE(info.st_mode) != 0o700:
        raise EnvironmentBlocked(
            "Private runs require a 0700 directory owned by this user"
        )
    return path


def selection(config, client, transport):
    if (client, transport) not in {("python", "grpc"), ("go", "http")}:
        raise EnvironmentBlocked("Use Python/gRPC or Go/HTTP for recovery")
    if config not in {
        "baseline",
        "matrix",
        "boundaries",
        *(row["id"] for row in matrix()),
    }:
        raise EnvironmentBlocked("Unknown recovery selection")
    return config


def install(directory, source, current, older=None):
    """Only create new isolated inputs. The original pair is never mutated."""
    directory.mkdir(mode=0o700)
    primary = directory / "state.check"
    backup = directory / "state.check.b"
    if source in ("older_primary", "older_backup"):
        require(older is not None, "Missing earlier checkpoint")
    if source == "primary":
        primary.write_bytes(current)
    elif source == "older_primary":
        primary.write_bytes(older)
    elif source == "only_backup":
        backup.write_bytes(current)
    elif source in ("bad_primary", "older_backup", "invalid_both"):
        primary.write_bytes(b"{invalid")
        backup.write_bytes(
            {"bad_primary": current, "older_backup": older, "invalid_both": b"["}[
                source
            ]
        )
    else:
        require(source == "absent_both", "Unknown recovery file layout")
    for file in directory.iterdir():
        file.chmod(0o600)
    return primary


class Source:
    """A stopped scheduler loop and a real service checkpoint implementation."""

    def __init__(
        self,
        directory,
        port,
        *,
        include_a=True,
        competitor=None,
        jobs=None,
        finished=False,
    ):
        from takler.server import TaklerServer

        self.path = directory / "source.check"
        self.server = TaklerServer(
            host="127.0.0.1", port=port, checkpoint_file=self.path
        )
        self.manager = self.server.checkpoint_manager
        self.owner = self.server.add_flow(jobs.flow("source") if jobs else "source")
        self.limit = self.owner.add_limit("work", 1)
        self.other = self.server.add_flow("other")
        if include_a:
            self.a = self.owner.add_task("a")
            self.a.add_in_limit("work")
            self.a.add_event("ready")
            self.a.add_meter("step", 0, 10)
        if finished:
            self.finished = self.owner.add_task("finished")
        self.b = (
            jobs.task(self.owner, "b")
            if jobs
            else self.owner.add_task(competitor if competitor is not None else "b")
        )
        self.b.add_in_limit("work")
        self.other.add_task("competitor").add_in_limit("work", node_path="/source")
        self.owner.begin()
        self.other.begin()

    def begin(self):
        self.a.run()
        require(
            self.a.attempt_id and self.limit.value == 1,
            "A did not reserve the shared token",
        )
        return Ticket(A, self.a.definition_generation, self.a.attempt_id)

    def save(self, position=None, event=None):
        require(
            (event is None and position is None)
            or (callable(event) and position in POSITIONS),
            "Unknown save barrier",
        )
        publish = self.manager._publish_prepared

        def prepared(sequence, file):
            if position == "pinned":
                event()
            return publish(sequence, file)

        if position == "before":
            event()
        with patch.object(self.manager, "_publish_prepared", prepared):
            require(self.manager.write_checkpoint(), "Source save failed")
        if position == "published":
            event()
        return self.path.read_bytes()

    def close(self):
        self.server.scheduler.query_service.close()


def states(raw):
    doc = json.loads(raw)
    return doc["runtime"]["nodes"]
