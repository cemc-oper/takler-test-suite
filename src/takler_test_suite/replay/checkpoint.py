"""Single fixed-version save. Timings use the same host clock as the driver."""

import asyncio
import hashlib
import stat

from takler.serialization.checkpoint import restore_checkpoint
from takler.server.checkpoint import CheckpointManager

from .clock import monotonic
from .ledger import latency
from .samples import CHILD, WRITE
from .tree import MARKER


class TimedSave(CheckpointManager):
    """Observe the real pin and publication without changing the write path."""

    def _pin_fixed_for_write(self):
        sequence, version, saved_at = super()._pin_fixed_for_write()
        self.timing.update(
            pinned=monotonic(),
            version=version.state_version if version else None,
            saved_at=saved_at,
        )
        return sequence, version, saved_at

    def _publish_prepared(self, sequence, prepared):
        self.timing["prepared"] = monotonic()
        result = super()._publish_prepared(sequence, prepared)
        self.timing["published"] = monotonic()
        return result

    async def once(self, scheduler):
        self.query_scheduler = scheduler
        self.timing = dict(start=monotonic(), precision="observed")
        try:
            ok = await self.write_checkpoint_async()
            return dict(flag=int(not ok), end=monotonic(), **self.timing)
        finally:
            # stop() would write a second checkpoint over the measured file.
            if self._background_pool is not None:
                await asyncio.to_thread(
                    self._background_pool.shutdown, wait=True, cancel_futures=True
                )


def overlaps(rows, save):
    groups = {"overlap": [], "possible_overlap": [], "outside": [], "unsent": []}
    for row in rows:
        if row["kind"] in ("checkpoint", "submit"):
            continue
        if row["sent"] is None:
            key = "unsent"
        elif row["sent"] < save["end"] and row["finished"] > save["start"]:
            key = "overlap" if save["precision"] == "observed" else "possible_overlap"
        else:
            key = "outside"
        groups[key].append(row)
    return {
        key: dict(
            ids=[r["id"] for r in group],
            latency=latency(group),
            channels={
                c: latency([r for r in group if r["channel"] == c])
                for c in sorted({r["channel"] for r in group})
            },
        )
        for key, group in groups.items()
    }


def check_saved_state(root, ledger, prepared, save):
    """Use versioned receipts for fixtures and bound the cut for unversioned replies."""
    states = {}
    for row in prepared:
        states[row["path"]] = {"active" if row["kind"] == "init" else "submitted"}
    confirmed = ambiguous = events = 0
    for row in ledger.rows.values():
        kind = row["kind"]
        if row["outcome"] != "ok" or kind not in ("submit", WRITE, *CHILD):
            continue
        receipt = row["receipt"]
        path = receipt["path"]
        if kind == "submit":
            included = receipt["version"] <= save["version"]
            states[path] = {"submitted" if included else "queued"}
        elif kind == WRITE:
            if receipt["version"] > save["version"]:
                marker = root.find_node(path).find_user_parameter(MARKER)
                if marker is None or marker.value != "unset":
                    raise ValueError(f"Later marker in checkpoint at {row['id']}")
        else:
            before = row["finished"] <= save["start"]
            after = row["sent"] >= save["pinned"]
            confirmed += int(before)
            ambiguous += int(not before and not after)
            if kind == "event":
                if before or after:
                    event = root.find_node(path).find_event(receipt["event"])
                    if event is None or event.value != before:
                        raise ValueError(f"Saved event mismatch at {row['id']}")
                    events += 1
            else:
                status = "active" if kind == "init" else "complete"
                if before:
                    states[path] = {status}
                elif not after:
                    # A reply crossing the pin cannot establish which side committed.
                    states.setdefault(path, set()).add(status)
    for path, allowed in states.items():
        node = root.find_node(path)
        if node is None or node.state.node_status.name not in allowed:
            raise ValueError(f"Saved state mismatch at {path}")
        if allowed == {"queued"} and (node.try_no or node.attempt_id):
            raise ValueError(f"Later attempt in checkpoint at {path}")
    return dict(
        verified_tasks=len(states),
        confirmed_children=confirmed,
        ambiguous_children=ambiguous,
        verified_events=events,
    )


def validate_saved(directory, ledger, prepared):
    path = directory / "replay.check"
    if stat.S_IMODE(path.stat().st_mode) != 0o600:
        raise ValueError("Unexpected checkpoint permissions")
    raw = path.read_bytes()
    root = restore_checkpoint(raw)
    save = ledger.rows["checkpoint"]["receipt"]
    version = save["version"]
    receipts = [
        *prepared,
        *(
            dict(kind=r["kind"], **r["receipt"])
            for r in ledger.rows.values()
            if r["outcome"] == "ok" and r["kind"] in ("submit", WRITE)
        ),
    ]
    checked = 0
    for row in receipts:
        if row["kind"] not in ("submit", WRITE) or row["version"] > version:
            continue
        node = root.find_node(row["path"])
        if node is None or node.attempt_id != row["attempt"]:
            raise ValueError(f"Saved attempt mismatch at {row['path']}")
        if (
            row["kind"] == WRITE
            and node.find_user_parameter(MARKER).value != row["value"]
        ):
            raise ValueError(f"Saved marker mismatch at {row['path']}")
        checked += 1
    return dict(
        verified_receipts=checked,
        bytes=len(raw),
        sha256=hashlib.sha256(raw).hexdigest(),
        **check_saved_state(root, ledger, prepared, save),
    )
