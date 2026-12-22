"""Optional post-read evidence for installed package comparisons."""

import json
from pathlib import Path
import sys

from .installation import capture, verify_install
from .runtime import require


def installed_summary(client, manifest, scope, depth):
    manifest = Path(manifest)
    expected = json.loads(manifest.read_text())["packages"]
    legacy = expected["takler_core_native"]["version"] == "0.1.5"
    pages = 0

    def count(frame, event, _value):
        nonlocal pages
        if event == "call" and frame.f_code is query_code:
            if (
                frame.f_locals["self"] is client.transport
                and frame.f_locals["document"].kind == "page_request"
            ):
                pages += 1

    if legacy:
        # The archived reader has no published counters. Observe its existing
        # transport method without replacing the method or selecting a receiver.
        query_code = client.transport.query.__func__.__code__
        require(sys.getprofile() is None, "Unexpected active profiler")
        sys.setprofile(count)
    try:
        view = client.run_query_snapshot(scope_path=scope, depth=depth)
    finally:
        if legacy:
            sys.setprofile(None)
    inputs = dict(manifest=manifest)
    if legacy:
        record = capture("client", inputs=inputs, receiver="python", pages=pages)
    else:
        record = capture("client", inputs=inputs, client=client.query_client)
    receipts = verify_install(
        record,
        program=sys.executable,
        command=Path(sys.argv[0]).absolute(),
        inputs=inputs,
        manifests={name: manifest for name in ("takler", "takler_core_native")},
        receiver="python" if legacy else "combined",
        native_required=not legacy,
    )
    with Path("receiver.jsonl").open("a") as stream:
        print(
            json.dumps(
                dict(snapshot=view.snapshot_id, probe=record, receipts=receipts)
            ),
            file=stream,
        )
    return view
