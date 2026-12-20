"""A submit command for A and a real executing child for its competitor."""

import json
import os
from pathlib import Path
import subprocess
import sys
import time

root = Path(sys.argv[1])
path = os.environ["TAKLER_NAME"]
attempt = os.environ["TAKLER_ATTEMPT_ID"]
owner = path.split("/")[1]
ticket = root / attempt


def emit(name, **fields):
    temporary = ticket / (name + ".tmp")
    temporary.write_text(
        json.dumps(dict(boot_ns=time.clock_gettime_ns(time.CLOCK_BOOTTIME), **fields))
    )
    temporary.replace(ticket / name)


ticket.mkdir(mode=0o700)
emit("launch", path=path, attempt=attempt, pid=os.getpid())
if owner == "source":
    emit("binding", password=os.environ["TAKLER_PASS"], attempt_id=attempt)
else:
    config = json.loads((root / "receiver.json").read_bytes())

    def child(name, *args):
        result = subprocess.run(
            [
                config["cli"],
                name,
                *config["address"],
                "--attempt-id",
                attempt,
                "--node-path",
                path,
                *args,
            ],
            capture_output=True,
            text=True,
            timeout=12,
        )
        if result.returncode or "received: success" not in result.stdout:
            raise RuntimeError(name)

    child("init", "--task-id", str(os.getpid()))
    emit("product", attempt=attempt)
    child("complete")
emit("returned", path=path, attempt=attempt)
