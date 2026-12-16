"""Single fixed-version save. Timings use the same host clock as the driver."""

import asyncio
import hashlib
import stat
from time import monotonic

from takler.serialization.checkpoint import restore_checkpoint
from takler.server.checkpoint import CheckpointManager

from .ledger import latency
from .samples import WRITE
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


def validate_saved(directory, ledger, prepared):
    path = directory / "replay.check"
    if stat.S_IMODE(path.stat().st_mode) != 0o600:
        raise ValueError("Unexpected checkpoint permissions")
    raw = path.read_bytes()
    root = restore_checkpoint(raw)
    version = ledger.rows["checkpoint"]["receipt"]["version"]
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
    )
