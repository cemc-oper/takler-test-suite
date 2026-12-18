"""Declare the full matrix and every planned comparison before starting a trial."""

from .evidence import require
from .qualification import CONFIG, DIRECTORY, digest, monitoring
from .matrix_views import layout

# The CSV supplies the primary reference. Extra pairs isolate startup and
# transport differences with the same input, round and logging settings.
SECONDARY = {"M15": "M04", "M19": "M15", "M20": "M16", "M21": "M17"}


def references(cell):
    return [r for r in (cell["reference"], SECONDARY.get(cell["id"])) if r]


def configuration(repeat=None):
    cells = monitoring()
    rows = []
    for number in CONFIG["trial_order"]:
        for cell in cells:
            rows.append(
                dict(
                    index=len(rows),
                    id=cell["id"],
                    round=number,
                    warmup=number == 0,
                    references=references(cell),
                    plan=CONFIG["plans"][cell["workload"]],
                )
            )
    require(
        len(rows) == 96 and sum(r["warmup"] for r in rows) == 24,
        "incomplete monitor matrix",
    )
    if repeat is not None:
        rows = paired(rows, repeat)
    return dict(
        scope="repeat" if repeat is not None else "matrix",
        repeat=repeat,
        configuration=digest(DIRECTORY / "qualification.toml"),
        limits=CONFIG["resources"],
        seconds=CONFIG["seconds"],
        matrix=CONFIG["matrix_sha256"],
        inputs=CONFIG["samples_sha256"],
        cells=cells,
        trials=rows,
    )


def paired(rows, index):
    """Select the affected cell and controls, always in the original order."""
    require(type(index) is int and 0 <= index < len(rows), "invalid repeat index")
    selected = rows[index]
    same_round = [r for r in rows if r["round"] == selected["round"]]
    chosen = {selected["id"]}
    chosen.update(r["id"] for r in same_round if selected["id"] in r["references"])
    for row in reversed(same_round):
        if row["id"] in chosen:
            chosen.update(row["references"])
    return [r for r in same_round if r["id"] in chosen]


def group(root, item):
    return root / f"{item['index']:02d}-r{item['round']}-{item['id']}"


def validate(spec, rows, *, partial=False):
    require(spec == configuration(spec["repeat"]), "batch definition changed")
    original = spec["trials"]
    require(
        len(rows) <= len(original) if partial else len(rows) == len(original),
        "missing or extra trial",
    )
    cells = {cell["id"]: cell for cell in spec["cells"]}
    seen = {}
    runs = set()
    for item, row in zip(original, rows):
        require(row["item"] == item, "trial order, round, reference or input changed")
        require(row["run"] not in runs, "duplicate execution")
        runs.add(row["run"])
        key = item["round"], item["id"]
        require(key not in seen, "duplicate trial")
        for earlier in item["references"]:
            ref = seen.get((item["round"], earlier))
            require(ref and ref["item"]["plan"] == item["plan"], "unpaired trial")
        seen[key] = row
        if row["evidence"] == "complete":
            stats = row["result"]
            cell = cells[item["id"]]
            names = {
                f"{kind}-{i + 1}"
                for kind in ("python", "go", "tui")
                for i in range(cell[kind])
            }
            cancelled = {"python-2"} if cell["id"] == "M22" else set()
            require(
                all(
                    stats[k] == cell[k]
                    for k in ("id", "start", "workload", "reference", "transport")
                )
                and stats["readers"].keys() == names
                and {name for name, r in stats["readers"].items() if r["cancelled"]}
                == cancelled
                and stats["verified"] == len(names - cancelled) * len(layout(cell))
                and ("recovery" in stats) == (cell["workload"] == "faults"),
                "cell or participant mismatch",
            )
            require(
                stats["plan"] == item["plan"]
                and stats["host"]["indexed"]
                and stats["performance"] == row["performance"]
                and stats["behavior"] == row["behavior"] == "passed"
                and row["code"] == 0
                and row["cleanup"],
                "inconsistent trial or missing samples",
            )
        else:
            require(
                row["evidence"] == "incomplete"
                and "result" not in row
                and row["performance"] == "unverified"
                and row["behavior"] in ("failed", "unverified"),
                "inconsistent failed trial",
            )
    return seen
