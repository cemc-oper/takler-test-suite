"""Reconstruct a paired first read and cached read from the archived wire bytes."""

import gzip
from hashlib import sha256
import json
from pathlib import Path

from .benchmark_install import CORE, LEGACY, MAIN
from .monitoring.evidence import compare, require

# Fixed workload from the short and long path controls. The digest of the public
# fields includes page boundaries, while the CLI tree digest excludes headers.
SHAPES = {
    0: (
        49,
        11042572,
        225964,
        "de4ba9b1ede4c9fc2eb3b0af617c0b86fc2842cce29c8060e715d820bcdf62ae",
        "02de2cb963d63b3e6ea88413bb5a9999260ae27d3e737bb795de335d7dd0d757",
    ),
    80: (
        84,
        19084952,
        228087,
        "d9460cee4a59926a73da1c95661f8e3199f7befa5fd0b1d719fddd269b30b99e",
        "0b1a6e3714f36306a23a78525539275ed07186ff46e4f92574a536a98c98c456",
    ),
}
IDENTITY = (
    "session_id",
    "query_id",
    "snapshot_id",
    "base_revision",
    "as_of",
    "expires_at",
    "root_name",
)


def read(path):
    return json.loads(path.read_bytes())


def costs(usage, code=0):
    require(
        usage.get("exit", 0) == code
        and usage["wall_ns"] == usage["end"] - usage["begin"] > 0
        and usage["cpu_s"] > 0
        and usage["rss_kib"] > 0,
        "Invalid timing or process exit",
    )
    return dict(
        wall_ns=usage["wall_ns"],
        cpu_ns=round(usage["cpu_s"] * 1e9),
        rss_kib=usage["rss_kib"],
        launcher_kib=usage.get("launcher_kib"),
    )


def page(info, raw, index, cursor, identity, last):
    req = info["request"]
    require(
        req["kind"] == "page_request"
        and req["schema_version"] == 1
        and req["scope_path"] in ("/", None)
        and req["flow_name"] is req["depth"] is None
        and req["field_groups"] == ["summary"]
        and req["cursor"] == cursor
        and sha256(raw).hexdigest() == info["sha256"]
        and 0 < len(raw) == info["size"] <= 262144
        and info["elapsed_ns"] > 0,
        "Wrong request or page bytes",
    )
    result = json.loads(raw)
    require(
        result["kind"] == "page"
        and result["schema_version"] == 1
        and result["page_index"] == index
        and result["complete"] is last
        and (result["next_cursor"] is None) == last
        and result["total_nodes"] in (None, 100101)
        and 0 < len(result["nodes"]) <= 2048
        and [result[k] for k in IDENTITY] == identity,
        "Wrong page order, identity or workload",
    )
    return result


def workload(folder, data, shape, fresh):
    count, size, largest, tree, fields = SHAPES[shape]
    items = data["pages"]
    identity = data["identity"]
    require(
        len(items) == count
        and all(identity[:-1])
        and identity[3] == 4
        and identity[-1] == ""
        and sum(q["size"] for q in items) == size
        and max(q["size"] for q in items) == largest,
        "Unexpected query workload",
    )
    digest = sha256()
    total = 0
    flows = {}
    cursor = None
    with gzip.open(folder / "pages.gz") as stream:
        for i, (item, line) in enumerate(zip(items, stream, strict=True)):
            result = page(
                item, line.removesuffix(b"\n"), i, cursor, identity, i == count - 1
            )
            cursor = result["next_cursor"]
            for key, value in result["flow_generations"].items():
                require(
                    value and flows.setdefault(key, value) == value,
                    "Different generation",
                )
            total += len(result["nodes"])
            digest.update(
                json.dumps(
                    result["nodes"], sort_keys=True, separators=(",", ":")
                ).encode()
            )
    require(
        len(flows) == 100
        and flows == data["generations"]
        and total == 100101
        and data["fields"] == digest.hexdigest() == fields,
        "Different summary contents",
    )
    digest = sha256()
    lines = 0
    with gzip.open(folder / "output.gz") as output:
        for line in output:
            if b"|- " in line:
                lines += 1
                digest.update(line)
    require(
        lines == 100100 and data["output"] == digest.hexdigest() == tree,
        "Different tree output",
    )
    builds = data["builds"]
    first = items[0]["elapsed_ns"]
    elapsed = sum(item["elapsed_ns"] for item in items)
    require(
        len(builds) == int(fresh)
        and (
            not fresh or (builds[0][:2] == [count, size] and 0 < builds[0][2] <= first)
        )
        and first <= elapsed <= data["costs"]["wall_ns"],
        "Invalid capture or page time",
    )
    return dict(
        pages=count,
        total_bytes=size,
        largest_page=largest,
        fields=fields,
        tree_sha256=tree,
        lines=lines,
        first_ns=first,
        service_ns=elapsed,
        build_ns=builds[0][2] if fresh else None,
        identities=sha256(json.dumps(identity).encode()).hexdigest(),
    )


def publication(cell, data, installed, go, count):
    client = cell["client"]
    cmd = data["command"]
    native = {"combined": CORE, "standalone": LEGACY}.get(client)
    tally = dict(
        source=client,
        python_pages=count if client == "python" else 0,
        native_pages=count if native else 0,
        fallback_pages=0,
    )
    require(
        cmd[-5:-1] == ["show", "--host", "127.0.0.1", "--port"]
        and data["client"] == client,
        "Wrong query command",
    )
    pub = data["receipt"]
    if client == "go":
        require(
            pub is None and len(cmd) == 6 and cmd[0] == go["path"], "Wrong Go program"
        )
        return tally
    env = installed["s6-pure" if client == "python" else "s6-" + client]
    probe = env["probe"]
    modules = {MAIN: probe["packages"][MAIN]["entry"]["path"]}
    for key in ("takler._native.query", "takler.client.query_client"):
        modules[key] = probe["origins"][key]
    if native:
        modules[native + "." + native] = probe["packages"][native]["library"]["path"]
    require(
        len(cmd) == 10
        and cmd[1] == "-IB"
        and Path(cmd[2]).name == "summary_command.py"
        and cmd[4] == cell["phase"]
        and cmd[0] == pub["executable"] == probe["program"]["path"]
        and pub["command"] == env["cli"]["path"]
        and pub["modules"] == modules
        and not pub["timings"],
        "Wrong receiver installation",
    )
    result = dict(
        zip(IDENTITY, data["identity"], strict=True),
        scope="/",
        nodes=100101,
        usage=tally,
    )
    compare([result], pub["results"], "publication")
    return tally


def queries(folder, cell, frozen, phase, pids, seen):
    proof = read(folder / "complete.json")
    installed = frozen["inputs"]
    env = installed[cell["server"] + "-server"]["probe"]
    compare(cell, proof["cell"])
    require(
        proof["closed"] is True
        and proof["steps"] == 2
        and proof["pid"] in pids
        and proof["limits"] == [2048, 230000, 262144]
        and proof["python"] == env["program"]["path"]
        and proof["library"] == env["packages"][CORE]["library"]["path"]
        and Path(proof["query"])
        == Path(env["packages"][MAIN]["site"]) / "takler/server/query_service.py",
        "Different query service or limits",
    )
    tag = ("r" if phase == "repeat" else "q") + folder.name
    for step, cache in enumerate(("fresh", "reuse")):
        path = folder / str(step)
        data = read(path / "record.json")
        usage = read(folder / f"usage-{step}.json")
        compare(usage, data["costs"])
        require(
            usage["exit"] == 0
            and usage["rss_kib"] > usage["launcher_kib"]
            and data["cache"] == cache,
            "Wrong query process",
        )
        pub = folder / f"publication-{step}.json"
        if cell["client"] == "go":
            require(not pub.exists(), "Unexpected Go publication")
        else:
            compare(read(pub), data["receipt"])
        stats = workload(path, data, cell["extra"], not step)
        tally = publication(
            cell, data, installed, frozen["proof"]["go"], stats["pages"]
        )
        if not step:
            key = stats["identities"]
            require(key not in seen, "Reused service session")
            seen.add(key)
            generations = data["generations"]
            end = usage["end"]
        else:
            require(
                key == stats["identities"]
                and generations == data["generations"]
                and usage["begin"] > end,
                "Unrelated cached read",
            )
        yield dict(
            sample=f"{tag}-{step}",
            phase=phase,
            trial=cell["trial"],
            warmup=cell["warmup"],
            extra=cell["extra"],
            transport=cell["transport"],
            cache=cache,
            operation="show",
            group="summary",
            role=cell["server"] + "-" + cell["client"],
            side=cell["side"],
            valid=True,
            **costs(usage),
            **stats,
            **tally,
        )
