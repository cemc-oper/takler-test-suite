"""Use only the selected operator CLI and require complete, coherent pages."""

from hashlib import sha256
import json
from uuid import uuid4

from ..harness.runtime import require


def call(service, name, *, expected=0, **fields):
    argv = [value for k, v in fields.items() for value in ("--" + k, v)]
    result = service.client("recovery", name, *argv, allow_failure=True)
    try:
        reply = json.loads(result.stdout)
    except ValueError:
        (service.directory / "operator-error.log").write_text(result.stderr)
        require(False, f"Missing {name} reply")
    service.evidence.record(
        "recovery",
        generation=service.generation,
        operation=name,
        reply=reply,
        exit=result.returncode,
    )
    require(
        reply["version"] == 1
        and result.returncode == (1 if expected else 0)
        and reply.get("flag", 0) == expected,
        f"Unexpected {name} result, expected flag {expected}",
    )
    return reply


def inventory(service):
    page = call(service, "inspect")
    require(
        page["op"] == "inventory" and page["offset"] == 0, "Missing inventory start"
    )
    stable = {
        k: v for k, v in page.items() if k not in ("offset", "entries", "next_cursor")
    }
    entries = list(page["entries"])
    while page["next_cursor"]:
        page = call(service, "inspect", cursor=page["next_cursor"])
        require(
            all(page[k] == v for k, v in stable.items())
            and page["offset"] == len(entries)
            and page["entries"],
            "Changed recovery inventory",
        )
        entries.extend(page["entries"])
    require(
        len({e["item"] for e in entries}) == len(entries) == stable["total"],
        "Incomplete recovery pages",
    )
    return dict(**stable, entries=entries)


def resume(service, *, held=False):
    result = service.client("server-resume", allow_failure=True)
    response = json.loads(result.stdout)
    require(
        result.returncode == int(held)
        and response["flag"] == (33 if held else 0)
        and response["status"] == ("halted" if held else "running")
        and ("recovery" in response["halt_causes"]) == held,
        "Unexpected resume decision",
    )
    return response


def approve(service, view=None):
    view = view or inventory(service)
    require(
        not view["unresolved"] and view["scope"] and view["evidence"],
        "Unverified handoff",
    )
    fields = {k: view[k] for k in ("session", "revision", "manifest", "evidence")}
    operation = str(uuid4())
    result = call(service, "confirm", operation=operation, **fields)
    require(
        result["phase"] == "approved"
        and result["verified"]
        and result["operation"] == operation
        and result["snapshot"] == sha256(service.checkpoint.read_bytes()).hexdigest(),
        "Missing durable confirmation",
    )
    require(inventory(service)["approved"], "Approval expired before resume")
    status = json.loads(service.client("server-status").stdout)
    require(
        status["status"] == "halted" and "recovery" in status["halt_causes"],
        "Confirmation released work",
    )
    return result


def resolve(service, view, entry):
    require(entry["action"] and entry["evidence"], "Missing verified decision")
    operation = str(uuid4())
    result = call(
        service,
        "resolve",
        session=view["session"],
        revision=view["revision"],
        operation=operation,
        item=entry["item"],
        action=entry["action"],
        proof=entry["evidence"],
    )
    require(
        result["phase"] == "resolved"
        and result["verified"]
        and result["snapshot"] == sha256(service.checkpoint.read_bytes()).hexdigest()
        and result == call(service, "operation", operation=operation),
        "Uncommitted or inconsistent resolution",
    )
    return result
