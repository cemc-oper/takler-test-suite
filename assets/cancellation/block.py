"""Occupy a real command slot with a bounded test process."""

import os
from pathlib import Path
import sys
import time

root = Path(sys.argv[1])
(root / ("full-" + sys.argv[2])).write_text(str(os.getpid()))
stop = time.monotonic() + 40
while not (root / "release").exists():
    if time.monotonic() > stop:
        sys.exit(1)
    time.sleep(0.02)
