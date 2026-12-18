"""Run the CAP-004 Textual client on a private, independently observed PTY."""

import json
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile

from ..runtime import require, wait_for
from ...paths import ROOT
from ...replay.clock import monotonic_ns


class Terminal:
    """Capture actual screen cells. A telemetry update alone is not a paint."""

    def __init__(
        self, directory, port, transport, env, *, scope="/", capture="all", armed=False
    ):
        self.directory = Path(directory)
        self.directory.mkdir(mode=0o700)
        self.env = dict(
            env,
            LANG="C.UTF-8",
            LC_ALL="C.UTF-8",
            TERM="xterm-256color",
            SHELL="/bin/sh",
        )
        self.env.pop("TMUX", None)
        tmux = shutil.which("tmux", path=self.env.get("PATH"))
        require(tmux, "tmux required for the independent Textual terminal")
        self.temp = tempfile.TemporaryDirectory(prefix="cap-pty-")
        socket = Path(self.temp.name) / "s"
        self.argv = [tmux, "-S", str(socket), "-f", "/dev/null"]
        self.launched = monotonic_ns()
        self.process = None
        try:
            with (self.directory / "terminal.log").open("xb") as log:
                self.process = subprocess.Popen(
                    [*self.argv, "-D"],
                    env=self.env,
                    cwd=ROOT,
                    start_new_session=True,
                    stdin=subprocess.DEVNULL,
                    stdout=log,
                    stderr=log,
                )
            wait_for("private tmux server", socket.exists, timeout=5, interval=0.02)
            self._run(
                "new-session",
                "-d",
                "-s",
                "live",
                "-x",
                "144",
                "-y",
                "42",
                sys.executable,
                "-B",
                "-m",
                "takler_test_suite.full_monitor.tui_probe",
                "--directory",
                str(self.directory),
                "--port",
                str(port),
                "--transport",
                transport,
                "--scope",
                scope,
                "--capture",
                capture,
                *(["--armed"] if armed else []),
            )
            self._run("set-option", "-w", "-t", "live", "remain-on-exit", "on")
            self.pid = int(
                self._run("display-message", "-p", "-t", "live", "#{pane_pid}")
            )
        except BaseException:
            self.stop()
            raise

    def _run(self, *args):
        return subprocess.check_output(
            [*self.argv, *args], env=self.env, cwd=ROOT, text=True, timeout=4
        )

    def keys(self, *keys):
        self._run("send-keys", "-t", "live", *keys)

    def click(self, point):
        x, y = point
        packet = f"\x1b[<0;{x};{y}M\x1b[<0;{x};{y}m"
        self.keys("-H", *("%02x" % b for b in packet.encode()))

    def screen(self):
        content = self._run("capture-pane", "-p", "-t", "live")
        return monotonic_ns(), content

    def frame(self, label, *words, absent=(), timeout=10):
        dest = self.directory / (label + ".txt")

        def sample():
            ns, content = self.screen()
            dest.write_text(content)
            if all(key in content for key in words) and not any(
                key in content for key in absent
            ):
                row = dict(ns=ns, label=label, words=words, absent=absent)
                with (self.directory / "frames.jsonl").open("a") as stream:
                    print(json.dumps(row), file=stream)
                return row

        return wait_for(label, sample, timeout=timeout, interval=0.05)

    def rows(self, name="events"):
        path = self.directory / (name + ".jsonl")
        if not path.exists():
            return []
        return [json.loads(line) for line in path.read_bytes().split(b"\n")[:-1]]

    def observe(self, *, timeout=8, after=0, **expected):
        def sample():
            rows = self.rows("ui")
            if (
                rows
                and rows[-1]["ns"] > after
                and all(rows[-1].get(k) == v for k, v in expected.items())
            ):
                return rows[-1]

        return wait_for("UI state", sample, timeout=timeout, interval=0.025)

    def close(self):
        try:
            self.keys("q")

            def stopped():
                result = self._run(
                    "display-message",
                    "-p",
                    "-t",
                    "live",
                    "#{pane_dead}:#{pane_dead_status}:#{pane_dead_signal}",
                ).strip()
                dead, status, signal = result.split(":")
                if dead != "1" or not (status or signal):
                    return False
                exit_row = dict(
                    ns=monotonic_ns(), pid=self.pid, status=status, signal=signal
                )
                (self.directory / "exit.json").write_text(json.dumps(exit_row))
                return exit_row

            try:
                row = wait_for("TUI exit", stopped, timeout=8, interval=0.03)
                require(
                    row["status"] == "0" and row["signal"] in ("", "0"),
                    "terminal process failed",
                )
            except Exception:
                (self.directory / "last-screen.txt").write_text(self.screen()[1])
                raise
            events = self.rows()
            require(
                events and events[-1]["event"] == "closed" and events[-1]["ok"],
                "reader not closed",
            )
            return events[-1]
        finally:
            self.stop()

    def stop(self):
        try:
            if self.process and self.process.poll() is None:
                try:
                    self._run("kill-server")
                except (OSError, subprocess.SubprocessError):
                    self.process.terminate()
                try:
                    self.process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    self.process.kill()
                    self.process.wait(timeout=5)
        finally:
            self.temp.cleanup()

    def __enter__(self):
        return self

    def __exit__(self, kind, *_):
        if kind is None:
            self.close()
        else:
            self.stop()
