"""Owned executor child. Report synchronously and wait for separate exit permission."""

import json
import os
from pathlib import Path
import subprocess
import sys
import time

attempt = sys.argv[1]
root = Path.cwd().parent
config = json.loads((root / "receiver.json").read_bytes())
binding = json.loads((root / attempt / "binding").read_bytes())
assert binding["attempt_id"] == attempt
os.environ["TAKLER_NAME"] = "/source/a"
os.environ["TAKLER_PASS"] = binding["password"]
os.environ["TAKLER_ATTEMPT_ID"] = attempt
os.environ.pop("TAKLER_SECRET_FILE", None)
os.environ.pop("TAKLER_CONNECT_FILE", None)


def now():
    return time.clock_gettime_ns(time.CLOCK_BOOTTIME)


def report(name, *args):
    before = now()
    result = subprocess.run(
        [
            config["old"],
            name,
            *config["address"],
            "--node-path",
            "/source/a",
            "--attempt-id",
            attempt,
            *args,
        ],
        text=True,
        capture_output=True,
        timeout=12,
    )
    accepted = result.returncode == 0 and "received: success" in result.stdout
    entry = dict(
        boot_ns=now(),
        before=before,
        name=name,
        attempt=attempt,
        exit=result.returncode,
        accepted=accepted,
    )
    with open("reports.jsonl", "a") as f:
        f.write(json.dumps(entry) + "\n")
    assert accepted, name
    print(name, flush=True)


with open("birth", "x") as f:
    json.dump(dict(pid=os.getpid(), attempt=attempt), f)
print("ready", flush=True)
for line in sys.stdin:
    cmd = line.strip()
    if cmd == "init":
        report("init", "--task-id", str(os.getpid()))
    elif cmd == "report_complete":
        Path("product").write_text(attempt + "\n")
        report("complete")
    elif cmd == "report_abort":
        report("abort", "--reason", "controlled nonzero exit")
    elif cmd == "spawn":
        child = subprocess.Popen(
            [
                sys.executable,
                "-IB",
                str(Path(__file__).with_name("block.py")),
                str(Path.cwd()),
                "child",
            ],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
        )
        print(child.pid, flush=True)
    elif cmd == "complete":
        Path("product").write_text(attempt + "\n")
        sys.exit(0)
    elif cmd == "abort":
        sys.exit(7)
    else:
        sys.exit(2)
sys.exit(2)
