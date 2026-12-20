"""A test-owned child. The parent independently observes this process and exit."""

import json
import os
from pathlib import Path
import sys

attempt = sys.argv[1]
with open("birth", "x") as stream:
    json.dump({"attempt": attempt, "pid": os.getpid()}, stream)
print("ready", flush=True)
command = sys.stdin.readline().strip()
if command == "complete":
    Path("product").write_text(attempt + "\n")
    sys.exit(0)
sys.exit(7 if command == "abort" else 2)
