"""Observe complete service commits and pin references without serializing on the writer."""

from hashlib import sha256
import json

from takler.server.checkpoint import CheckpointManager

from ..harness.monitoring.evidence import require
from ..replay.clock import monotonic_ns


def digest(value):
    return sha256(
        json.dumps(
            value,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
        ).encode()
    ).hexdigest()


def live(node):
    status = node.state.node_status.value
    return dict(
        state=dict(status=status, suspended=node.state.suspended),
        definition_generation=node.definition_generation,
        attempt_id=node.attempt_id,
        try_no=node.try_no,
        task_id=node.task_id,
        submission_unknown_reason=node.submission_unknown_reason,
        aborted_reason=node.aborted_reason,
        event_values={x.name: x.value for x in node.events},
        meter_values={x.name: x.value for x in node.meters},
        parameters={k: v.value for k, v in node.user_parameters.items()},
        credential=digest(node.job_password) if status in (4, 5) else None,
    )


def reference(version):
    """Flatten shallow shards independently of v3 encoding and child traversal."""
    rows = {}
    passwords = {}
    for shard, secrets in zip(version.nodes, version.secrets, strict=True):
        for row, secret in zip(shard, secrets, strict=True):
            require(row.path not in rows, "duplicate frozen node")
            rows[row.path] = digest(
                [row.children, json.loads(row.definition), json.loads(row.runtime)]
            )
            if secret is not None:
                passwords[row.path] = digest(json.loads(secret))
    return dict(
        nodes=rows,
        credentials=passwords,
        service=json.loads(version.server_state),
        address=json.loads(version.source_address),
    )


class RecordedWriter(CheckpointManager):
    def observe(self, scheduler, paths):
        self.query_scheduler = scheduler
        self.targets = {p: scheduler.bunch.find_node(p) for p in paths}
        self.initial = {p: live(t) for p, t in self.targets.items()}
        self.initial_version = scheduler.version_store.pin().state_version
        self.commits = []
        self.pins = []

    def record(self, version, hints):
        now = monotonic_ns()
        require(version is not None, "missing committed version")
        tree = self.bunch._native_tree
        values = {p: live(self.targets[p]) for p in hints if p in self.targets}
        self.commits.append(
            dict(
                ns=now,
                revision=version.state_version,
                serial=tree.serial,
                public=self.query_scheduler.query_changes.revision,
                values=values,
            )
        )

    def _pin_fixed_for_write(self):
        sequence, version, saved_at = super()._pin_fixed_for_write()
        if version is not None:
            # Store a single immutable root and a ledger position, including when
            # the same field is assigned several times around the pin.
            self.pins.append(
                (
                    dict(
                        sequence=sequence,
                        version=version.state_version,
                        through=len(self.commits),
                        serial=self.bunch._native_tree.serial,
                        saved_at=saved_at,
                        ns=monotonic_ns(),
                    ),
                    version,
                )
            )
        return sequence, version, saved_at

    def seal(self, root):
        saves = []
        for point, version in self.pins:
            path = root / f"expected-{point['sequence']}.json"
            data = json.dumps(reference(version), separators=(",", ":")).encode()
            path.write_bytes(data)
            saves.append(dict(**point, sha256=sha256(data).hexdigest()))
        doc = dict(
            run=root.name,
            initial=self.initial,
            version=self.initial_version,
            commits=self.commits,
            saves=saves,
        )
        (root / "commits.json").write_text(json.dumps(doc, separators=(",", ":")))
        self.pins.clear()


def reconstruct(ledger, point):
    """Independent last-value replay. Do not infer commit order from client replies."""
    states = dict(ledger["initial"])
    previous = ledger["version"]
    at = 0
    count = point["through"]
    require(type(count) is int and 0 <= count <= len(ledger["commits"]), "unproved cut")
    for i, row in enumerate(ledger["commits"]):
        rev = row["revision"]
        require(
            previous <= rev == row["public"]
            and at <= row["ns"]
            and (i < count) == (row["ns"] <= point["ns"])
            and (i < count) == (rev <= point["version"]),
            "boundary and committed revisions disagree",
        )
        if i < count:
            states.update(row["values"])
        previous, at = rev, row["ns"]
    require(
        (ledger["commits"][count - 1]["revision"] if count else ledger["version"])
        == point["version"],
        "pin lacks commit",
    )
    return states
