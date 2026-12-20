"""Append durable local receipts independently of Takler and its snapshots."""

from dataclasses import asdict, dataclass, field
import hashlib
import json
import os
from pathlib import Path
import tempfile
import threading
import time
from uuid import uuid4

from ..harness.runtime import require
from ..harness.handoff import boot

BOOT_ID = Path("/proc/sys/kernel/random/boot_id")


def digest(value):
    return hashlib.sha256(
        json.dumps(value, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()


def publish(path, content):
    parent = path.parent
    require(
        parent.stat().st_mode & 0o077 == 0
        and parent.stat().st_uid == os.geteuid()
        and not parent.is_symlink(),
        "Receipts require an owner-only directory",
    )
    fd, temporary = tempfile.mkstemp(dir=parent)
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(content)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
        directory = os.open(parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
    finally:
        Path(temporary).unlink(missing_ok=True)


@dataclass(frozen=True)
class Ticket:
    path: str
    generation: str
    attempt: str
    ticket: str = field(default_factory=lambda: str(uuid4()))


class Journal:
    """One explicitly scoped fixture, one writer, full history starting at 1."""

    def __init__(self, path, *, scope, submitter, source="local", page_size=64):
        self.path = Path(path)
        require(
            not self.path.exists() and not self.path.is_symlink(),
            "New journal required",
        )
        require(1 <= page_size <= 256, "Invalid receipt page size")
        self.page_size = page_size
        self.scope = scope
        self.submitter = submitter
        self.source = source
        self.records = []
        self.lock = threading.RLock()
        self.snapshot()

    def append(self, target, event, *, job="", unit="", proof, operation=""):
        with self.lock:
            item = dict(
                **asdict(target),
                seq=len(self.records) + 1,
                event=event,
                job=job,
                unit=unit,
                proof=digest(proof),
                operation=operation,
            )
            self.records.append(item)
            # An in-progress producer cannot attest to a stopped submitter.
            self.snapshot()
            return item

    def snapshot(self, *, fenced=False):
        with self.lock:
            total = len(self.records)
            pages = [
                dict(
                    number=i // self.page_size + 1,
                    last=i + self.page_size >= total,
                    rows=self.records[i : i + self.page_size],
                )
                for i in range(0, max(1, total), self.page_size)
            ]
            document = dict(
                format=1,
                source=self.source,
                boot_id=BOOT_ID.read_text().strip(),
                scope=self.scope,
                submitter=self.submitter,
                fenced=fenced,
                first=1,
                through=total,
                pages=pages,
            )
            document.update(
                revision=digest(document), observed_ns=boot(), utc_ns=time.time_ns()
            )
            publish(self.path, json.dumps(document, separators=(",", ":")).encode())
            return document


def read_history(
    path, *, scope, submitter, source="local", minimum=0, require_fence=True
):
    """Check coverage without consulting service decisions or diagnostic logs."""

    def unique(items):
        require(len(items) == len(dict(items)), "Duplicate receipt field")
        return dict(items)

    data = json.loads(Path(path).read_bytes(), object_pairs_hook=unique)
    require(
        data["format"] == 1
        and data["source"] == source
        and data["scope"] == scope
        and data["submitter"] == submitter
        and data["first"] == 1,
        "Wrong receipt coverage",
    )
    require(not require_fence or data["fenced"] is True, "Producer not fenced")
    revision = data.pop("revision")
    require(
        data["boot_id"] == BOOT_ID.read_text().strip() and data.pop("utc_ns") > 0,
        "Wrong boot or missing UTC",
    )
    require(0 <= boot() - data.pop("observed_ns") <= 300 * 10**9, "Stale receipt")
    require(revision == digest(data), "Receipt digest differs")
    rows = []
    pages = data["pages"]
    require(pages, "Missing final page")
    for i, page in enumerate(pages, 1):
        require(
            page["number"] == i
            and page["last"] is (i == len(pages))
            and (page["rows"] or len(pages) == 1),
            "Incomplete receipt page",
        )
        for item in page["rows"]:
            require(item["seq"] == len(rows) + 1, "Out of order receipt")
            rows.append(item)
    require(len(rows) == data["through"] >= minimum, "Lost receipt range")
    return rows
