"""Run an installed command and record its imports without loading Takler first."""

import json
import os
import runpy
import sys
import time


def main():
    begin = time.clock_gettime_ns(time.CLOCK_BOOTTIME)
    output, mode, *args = sys.argv[1:]
    installed = os.path.join(os.path.dirname(sys.executable), "takler-client-py")
    try:
        if mode == "cli":
            sys.argv = [installed, *args]
            runpy.run_path(installed, run_name="__main__")
        elif mode in {"takler", "takler_core_native", "takler_summary_kernel"}:
            __import__(mode)
        else:
            raise ValueError("Unknown import")
    finally:
        end = time.clock_gettime_ns(time.CLOCK_BOOTTIME)
        paths = {
            name: vars(module).get("__file__")
            for name, module in tuple(sys.modules.items())
            if module
            and (
                name
                in {"takler", "takler.client._console", "takler.client.query_client"}
                or name.split(".")[0] in {"takler_core_native", "takler_summary_kernel"}
            )
        }
        with open(output, "x") as stream:
            json.dump(
                dict(
                    command=installed if mode == "cli" else mode,
                    operation=args[0] if args else mode,
                    begin_boot_ns=begin,
                    end_boot_ns=end,
                    pid=os.getpid(),
                    parent=os.getppid(),
                    executable=sys.executable,
                    modules=paths,
                    attempt=os.environ.get("TAKLER_ATTEMPT_ID"),
                ),
                stream,
            )


if __name__ == "__main__":
    main()
