"""Private JSON lines for an actual resident Python client, matching monitorprobe."""

import argparse
import json
from pathlib import Path
import resource
import sys
import threading

from takler.client import TaklerServiceClient
from takler.exceptions import TaklerError

from ..replay.clock import monotonic_ns
from ..harness.runtime import wait_for


def peak_kib(status):
    # A reader forked by the recovered scheduler inherits its parent's high
    # water mark across exec in getrusage. VmHWM describes this process image.
    for line in status.splitlines():
        if line.startswith("VmHWM:"):
            _, size, unit = line.split()
            if unit == "kB" and int(size) > 0:
                return int(size)
    raise ValueError("missing process image peak")


class Recorder:
    def __init__(self, output, directory, capture):
        self.output = output
        self.directory = Path(directory)
        if not self.directory.is_dir() or self.directory.stat().st_mode & 0o077:
            raise ValueError("private reader directory required")
        self.lock = threading.RLock()
        self.armed = False
        self.all = capture == "all"
        self.targets = (
            set() if self.all or not capture else set(map(int, capture.split(",")))
        )
        self.saved = set()

    def dump(self, index, view):
        if view is None:
            return False
        if index not in self.saved:
            path = self.directory / f"installed-{index:06d}.ndjson"
            with path.open("xb", buffering=256 << 10) as stream:
                stream.writelines(view.iter_records())
            self.saved.add(index)
        return True

    def emit(self, event, *, ns=None, ok=True, **fields):
        with self.lock:
            doc = dict(event=event, ns=ns or monotonic_ns(), ok=ok, **fields)
            print(json.dumps(doc, separators=(",", ":")), file=self.output, flush=True)

    def snapshot(self, event, status, view, **fields):
        if view is not None:
            fields.update(
                session_id=view.session_id,
                monitor_id=view.monitor_id,
                selection_hash=view.selection_hash,
                nodes=len(view.nodes),
                as_of=view.as_of,
            )
        self.emit(
            event,
            state=status.state,
            reason=status.reason,
            stale=status.stale,
            legacy=status.legacy,
            position=status.position.model_dump() if status.position else None,
            target=status.target.model_dump() if status.target else None,
            index=status.installations,
            pages=status.pages,
            records=status.records,
            bytes=status.bytes_received,
            reconnects=status.reconnects,
            rebuilds=status.rebuilds,
            sequence=status.sequence,
            **fields,
        )

    def update(self, status, view):
        at = monotonic_ns()
        if status.state == "receiving" and status.pages > 1:
            return
        with self.lock:
            self.snapshot("update", status, view, ns=at)
            if status.state == "confirming" and (
                self.all or self.armed or status.installations in self.targets
            ):
                self.armed = False
                ok = self.dump(status.installations, view)
                self.snapshot("saved", status, view, ok=ok)

    def command(self, command, reader):
        ok = True
        if command in ("pause", "resume", "refresh"):
            try:
                getattr(
                    reader, "request_refresh" if command == "refresh" else command
                )()
            except TaklerError:
                ok = False
        elif command not in ("arm", "dump", "status"):
            ok = False
        status, view = reader.snapshot()
        with self.lock:
            if command == "arm":
                self.armed = True
            if command == "dump":
                ok = not status.stale and self.dump(status.installations, view)
            self.snapshot(command, status, view, ok=ok)

    def closed(self, start):
        self.emit(
            "closed",
            start_ns=start,
            peak_kib=peak_kib(Path("/proc/self/status").read_text()),
            rusage_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
        )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", required=True)
    parser.add_argument("--port", required=True)
    parser.add_argument("--transport", required=True)
    parser.add_argument("--scope", default="/")
    parser.add_argument("--directory", type=Path, required=True)
    parser.add_argument("--capture", default="")
    parser.add_argument("--armed", action="store_true")
    parser.add_argument("--cancel", action="store_true")
    args = parser.parse_args()
    client = TaklerServiceClient(
        args.host, args.port, transport_name=args.transport, retry_window=0
    )
    recorder = Recorder(sys.stdout, args.directory, args.capture)
    if args.armed:
        recorder.emit("mounted")
        wait_for(
            "reader start",
            (args.directory / "start").exists,
            timeout=60,
            interval=0.001,
        )
    recorder.emit("open")
    opened = threading.Event()

    def report(status, view):
        recorder.update(status, view)
        if args.cancel and status.state == "receiving" and status.pages == 1:
            # Identify only this process at the page boundary. The next request
            # is held by the peer. The client is free to issue and cancel it.
            if not opened.wait(5):
                raise TimeoutError("reader was not opened")
            identity = reader._address["monitor_id"]
            (args.directory / "hold").write_text(identity)
            recorder.emit("barrier", monitor_id=identity, pages=1, stale=status.stale)

    reader = client.open_monitor(scope_path=args.scope, on_update=report)
    opened.set()
    try:
        for line in sys.stdin:
            command = line.strip()
            if command == "close":
                break
            recorder.command(command, reader)
    finally:
        start = monotonic_ns()
        reader.close()
        recorder.closed(start)


if __name__ == "__main__":
    main()
