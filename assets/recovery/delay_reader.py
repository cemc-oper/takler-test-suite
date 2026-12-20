"""Block a real receipt reader, leaving the event loop and RPC deadline intact."""

from pathlib import Path
import time

from takler.server.checkpoint import CheckpointManager
from takler.server.cli import main

read = CheckpointManager._read_history


def delayed(manager, require_fence):
    deadline = time.monotonic() + 8
    while Path("delay-read").exists() and time.monotonic() < deadline:
        time.sleep(0.05)
    return read(manager, require_fence)


if __name__ == "__main__":
    CheckpointManager._read_history = delayed
    main()
