"""Apply only the root, six-group contract. No scheduler or product client."""

from dataclasses import dataclass
from hashlib import sha256
import json
from pathlib import Path

from ..harness.monitoring.evidence import require

GROUPS = ["summary", "definition", "parameters", "runtime", "artifacts", "service"]
SELECT = dict(scope_path="/", depth=None, field_groups=GROUPS)
SELECTION = sha256(
    json.dumps([1, "/", None, GROUPS], separators=(",", ":")).encode()
).hexdigest()
MAX_BATCH = 512 << 20
MAX_VIEW = 640 << 20


def parse(raw):
    def obj(pairs):
        value = dict(pairs)
        require(len(value) == len(pairs), "duplicate key")
        return value

    def constant(_):
        raise ValueError("nonfinite number")

    return json.loads(raw.decode(), object_pairs_hook=obj, parse_constant=constant)


def position(value):
    require(
        type(value) is dict and set(value) == {"tree", "observation"}, "position keys"
    )
    point = (value["tree"], value["observation"])
    require(
        all(type(x) is int and x >= 0 for x in point) and point[0] > 0,
        "invalid position",
    )
    return point


def canonical(path):
    return (
        type(path) is str
        and path.startswith("/")
        and (
            path == "/"
            or all(part not in ("", ".", "..") for part in path[1:].split("/"))
        )
    )


@dataclass(frozen=True, slots=True)
class Row:
    line: bytes
    children: tuple
    generation: str | None
    attempt: str | None
    kind: str


class View:
    def __init__(self, target, prior=None):
        self.target = target
        self.table = {} if prior is None else prior.table.copy()
        self.bytes = 0 if prior is None else prior.bytes - len(prior.context)
        self.context = None
        self.puts = {}
        self.removed = set()
        self.total = self.count = self.page = 0
        self.digest = sha256()
        self.order = None

    def add(self, index, count, data):
        require(type(index) is int and self.page == index, "page sequence")
        require(type(count) is int and 1 <= count <= 2048, "page count")
        require(data.endswith(b"\n") and data.count(b"\n") == count, "incomplete page")
        self.total += len(data)
        require(self.total <= MAX_BATCH, "batch size")
        self.digest.update(data)
        self.page += 1
        for record in data.split(b"\n")[:-1]:
            self.count += 1
            self._apply(parse(record), record + b"\n")
            require(self.bytes <= MAX_VIEW, "view budget")

    def _apply(self, item, line):
        require(type(item) is list and len(item) == 4, "record shape")
        op, value, a, b = item
        if self.context is None:
            require(op == "context" and value == [] and type(a) is dict, "root context")
            self.context = line
            self.bytes += len(line)
            return
        if op == "remove":
            require(not self.puts and value in self.table, "replacement order")
            old = self.table[value]
            require((old.generation, old.attempt) == (a, b), "stale deletion")
            stack = [value]
            while stack:
                path = stack.pop()
                require(
                    path not in self.removed and path in self.table,
                    "duplicate deletion",
                )
                self.removed.add(path)
                row = self.table.pop(path)
                self.bytes -= len(row.line)
                stack.extend(row.children)
            return
        require(
            op == "put" and type(value) is list and len(value) == 5,
            "unsupported record",
        )
        path, parent, children, summary, groups = value
        require(canonical(path) and path not in self.puts, "invalid or duplicate path")
        expected_parent = None if path == "/" else path.rsplit("/", 1)[0] or "/"
        require(
            parent == expected_parent and (path == "/" or parent in self.table),
            "parent order",
        )
        require(
            type(children) is list and len(set(children)) == len(children), "child list"
        )
        require(
            all(
                canonical(p) and p != "/" and (p.rsplit("/", 1)[0] or "/") == path
                for p in children
            ),
            "child edge",
        )
        require(type(summary) is list and len(summary) == 7, "summary shape")
        generation, attempt = summary[5:]
        require(
            all(x is None or type(x) is str for x in (generation, attempt)),
            "invalid identity",
        )
        require(
            type(groups) is list and [len(g) for g in groups] == [9, 2, 22, 4],
            "group shape",
        )
        require(
            summary[3] == groups[2][14] and attempt == groups[2][4], "runtime identity"
        )
        if a is not None:
            require(
                len(a) == 4 and type(a[1]) is int and 0 < a[1] <= self.target[0],
                "check version",
            )
        require(b is None, "unexpected extension in frozen plan")
        previous = self.table.get(path)
        if previous is not None:
            require(
                (generation, attempt) == (previous.generation, previous.attempt),
                "identity changed without removal",
            )
            self.bytes -= len(previous.line)
        self.table[path] = Row(line, tuple(children), generation, attempt, summary[1])
        self.bytes += len(line)
        self.puts[path] = None

    def seal(self, proof):
        require(
            self.context
            and proof
            == dict(count=self.count, size=self.total, sha256=self.digest.hexdigest()),
            "batch digest or count",
        )
        require(
            type(proof["count"]) is int and type(proof["size"]) is int,
            "invalid proof type",
        )
        stack = [("/", None)]
        order = []
        updates = iter(self.puts)
        while stack:
            path, generation = stack.pop()
            require(path in self.table, "missing child")
            row = self.table[path]
            if row.kind == "flow":
                generation = row.generation
                require(generation, "missing generation")
            if row.kind == "task":
                require(generation and generation == row.generation, "wrong generation")
            if path in self.puts:
                require(next(updates, None) == path, "target preorder")
            order.append(path)
            stack.extend((child, generation) for child in reversed(row.children))
        require(len(order) == len(self.table) and next(updates, None) is None, "orphan")
        self.order = order
        self.puts.clear()
        self.removed.clear()

    def save(self, path):
        require(self.order is not None, "unverified view")
        digest = sha256()
        with Path(path).open("xb") as output:
            output.write(self.context)
            digest.update(self.context)
            for key in self.order:
                data = self.table[key].line
                output.write(data)
                digest.update(data)
        return digest.hexdigest()
