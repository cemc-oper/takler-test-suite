"""Pre-arm an independent Go client. Exec preserves process ownership and the pipes."""

import json
import os
from pathlib import Path
import sys

from ..harness.runtime import wait_for
from ..replay.clock import monotonic_ns


def main():
    _, directory, binary, *options = sys.argv
    print(json.dumps(dict(event="mounted", ns=monotonic_ns(), ok=True)), flush=True)
    wait_for(
        "reader start", (Path(directory) / "start").exists, timeout=60, interval=0.001
    )
    os.execv(binary, [binary, *options])


if __name__ == "__main__":
    main()
