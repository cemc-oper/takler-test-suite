"""Actual result-wait caller interrupted by SIGINT after its first live sample."""

import os
from pathlib import Path
import sys

from takler.client import TaklerServiceClient
from takler.client.results import ResultTarget, wait_for_result

root = Path(sys.argv[1])
client = TaklerServiceClient(
    host="127.0.0.1",
    port=sys.argv[2],
    transport_name=os.environ["TAKLER_TRANSPORT"],
    secret_file=os.environ["TAKLER_SECRET_FILE"],
    retry_window=0,
)
target = ResultTarget(
    "/source", sys.argv[3], ("/source/a",), attempts={"/source/a": sys.argv[4]}
)
try:
    wait_for_result(
        client,
        target,
        timeout=20,
        on_progress=lambda _: (root / "waiting-result").touch(),
    )
except KeyboardInterrupt:
    (root / "interrupted").touch()
    sys.exit(130)
sys.exit(2)
