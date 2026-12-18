"""Observe the unmodified product UI and its single reader in a real terminal."""

import argparse
import faulthandler
import json
import os
from pathlib import Path
import sys

from takler.tui.app import TaklerTuiApp
from takler.tui.service import TaklerTuiService
from textual.widgets import TabbedContent

from ..harness.runtime import require
from ..replay.clock import monotonic_ns
from .python_probe import Recorder


def point(widget):
    rect = widget.region
    return [rect.x + 1 + rect.width // 2, rect.y + 1 + rect.height // 2]


def run(args, output, ui):
    directory = args.directory
    recorder = Recorder(output, directory, args.capture)

    class Observed(TaklerTuiService):
        readers = 0
        reader = None
        closing = None

        def open_monitor(self, *, scope_path="/", on_update=None):
            require(on_update is None, "unexpected second monitor consumer")
            self.readers += 1
            dest = directory
            if self.readers != 1:
                dest = directory / f"scope-{self.readers}"
                dest.mkdir(mode=0o700)
            observer = Recorder(output, dest, args.capture)
            recorder.emit(
                "open", scope=scope_path, number=self.readers, pid=os.getpid()
            )
            self.reader = super().open_monitor(
                scope_path=scope_path, on_update=observer.update
            )
            return self.reader

        def suspend(self, *args, **kwargs):
            recorder.emit("suspend")
            return super().suspend(*args, **kwargs)

    class App(TaklerTuiApp):
        prior = None

        def on_mount(self):
            self.set_interval(0.04, self.observe)
            recorder.emit("mounted")

        def action_refresh(self, **options):
            if (
                args.armed
                and not service.readers
                and not (directory / "start").exists()
            ):
                self.set_timer(0.01, self.action_refresh)
                return
            super().action_refresh(**options)

        def action_quit(self):
            service.closing = monotonic_ns()
            return super().action_quit()

        def observe(self):
            live = service.reader
            if live is not None and (directory / "dump").exists():
                (directory / "dump").unlink()
                recorder.command("dump", live)
            status = self._monitor_status
            if not status or self._exiting:
                return
            view = self._snapshot
            current = self._current_node
            path = self._selected_path
            tabs = self.query_one(TabbedContent)
            fields = dict(
                number=service.readers,
                state=status.state,
                reason=status.reason,
                index=status.installations,
                stale=self._status_bar._stale,
                scope=self._scope_path,
                selected=path,
                detail=current.path if current else None,
                attempt=current.attempt_id if current else None,
                node_state=current.state if current else None,
                position=view.query.position.model_dump() if view else None,
                monitor_id=view.query.monitor_id if view else None,
                nodes=len(view.query.nodes) if view else 0,
                alerts=len(view.alerts) if view else 0,
                expanded_alerts=sum(p in self._tree._path_nodes for p in view.alerts)
                if view
                else 0,
                cached_rows=len(self._tree._path_nodes),
                matches=len(self._matches),
                input=bool(self._search.value),
                tab=tabs.active,
                parameters=self._params_tab._table.row_count,
                files=self.allow_file_read(),
                controls=bool(path and self._target_identity(path) is not None),
                toggle=point(self.query_one("#toolbar-auto-switch")),
                params=point(tabs.get_tab("tab-params-pane")),
                info=point(tabs.get_tab("tab-info-pane")),
            )
            if fields != self.prior:
                print(
                    json.dumps(dict(ns=monotonic_ns(), **fields)), file=ui, flush=True
                )
                self.prior = fields

    require(
        sys.stdout.isatty() and sys.stdin.isatty(),
        "Textual requires an independent PTY",
    )
    service = Observed("127.0.0.1", args.port, transport_name=args.transport)
    app = App(service, scope_path=args.scope)
    app.run()
    require(
        service.closing is not None
        and service.reader is not None
        and service.reader.status.state == "closed",
        "unclean terminal shutdown",
    )
    recorder.closed(service.closing)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--transport", choices=("http", "grpc"), required=True)
    parser.add_argument("--scope", default="/")
    parser.add_argument("--directory", type=Path, required=True)
    parser.add_argument("--capture", default="")
    parser.add_argument("--armed", action="store_true")
    args = parser.parse_args()
    with (
        (args.directory / "events.jsonl").open("x") as output,
        (args.directory / "ui.jsonl").open("x") as ui,
        (args.directory / "crash.log").open("x") as faults,
    ):
        faulthandler.enable(file=faults)
        run(args, output, ui)


if __name__ == "__main__":
    main()
