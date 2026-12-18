"""Own a product reader and collect events without delaying its network calls."""

import json
from pathlib import Path
import subprocess
import sys
import threading
import time

from ..harness.runtime import require
from ..paths import ROOT
from ..replay.clock import monotonic_ns


class Reader:
    def __init__(
        self,
        directory,
        port,
        transport,
        env,
        *,
        go=None,
        scope="/",
        capture="all",
        armed=False,
        cancel=False,
    ):
        self.directory = Path(directory)
        self.directory.mkdir(mode=0o700)
        self.events = []
        self.cv = threading.Condition()
        self.done = False
        self.error = None
        self.launched = monotonic_ns()
        argv = (
            [str(go)]
            if go
            else [
                sys.executable,
                "-B",
                "-m",
                "takler_test_suite.full_monitor.python_probe",
            ]
        )
        argv += [
            "--host",
            "127.0.0.1",
            "--port",
            str(port),
            "--transport",
            transport,
            "--scope",
            scope,
            "--directory",
            str(self.directory),
            "--capture",
            capture,
        ]
        if armed and go:
            argv = [
                sys.executable,
                "-B",
                "-m",
                "takler_test_suite.full_monitor.start_go",
                str(self.directory),
                *argv,
            ]
        elif armed:
            argv += ["--armed"]
        if cancel:
            require(not go, "cancellation target must be Python")
            argv += ["--cancel"]
        with (self.directory / "reader.log").open("xb") as log:
            self.process = subprocess.Popen(
                argv,
                cwd=ROOT,
                env=env,
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=log,
                start_new_session=True,
            )
        self.thread = threading.Thread(target=self._follow, daemon=True)
        self.thread.start()

    def _follow(self):
        try:
            with (
                self.process.stdout,
                (self.directory / "events.jsonl").open("xb", buffering=0) as stream,
            ):
                for line in self.process.stdout:
                    stream.write(line)
                    row = json.loads(line)
                    with self.cv:
                        self.events.append(row)
                        self.cv.notify_all()
        except Exception as exc:
            self.error = exc
        finally:
            with self.cv:
                self.done = True
                self.cv.notify_all()

    def wait(self, predicate, *, after=0, timeout=15):
        deadline = time.monotonic() + timeout
        with self.cv:
            while True:
                while after < len(self.events):
                    row = self.events[after]
                    after += 1
                    if predicate(row):
                        require(row["ok"], f"reader failed {row['event']}")
                        return row
                if self.done:
                    raise RuntimeError(
                        "reader exited without requested event"
                    ) from self.error
                left = deadline - time.monotonic()
                if left <= 0:
                    raise TimeoutError("reader event deadline exceeded")
                self.cv.wait(left)

    def state(self, state, index=0, **options):
        return self.wait(
            lambda row: (
                row["event"] == "update"
                and row["state"] == state
                and row["index"] >= index
            ),
            **options,
        )

    def send(self, command):
        self.process.stdin.write((command + "\n").encode())
        self.process.stdin.flush()

    def command(self, command, timeout=10):
        after = len(self.events)
        self.send(command)
        return self.wait(
            lambda row: row["event"] == command, after=after, timeout=timeout
        )

    def close(self):
        try:
            if self.process.poll() is None:
                self.send("close")
                self.process.wait(timeout=8)
        finally:
            if self.process.poll() is None:
                self.process.kill()
                self.process.wait(timeout=5)
            self.process.stdin.close()
            self.thread.join(5)
        require(
            self.process.returncode == 0
            and self.done
            and self.error is None
            and self.events
            and self.events[-1]["event"] == "closed"
            and self.events[-1]["ok"],
            "reader cleanup failed",
        )
        return self.events[-1]

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()
