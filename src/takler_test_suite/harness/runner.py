import argparse
import ast
import os
import re
import sys
import traceback
from pathlib import Path

from takler_test_suite.paths import ROOT

from .catalog import CatalogError, load_catalog
from .loader import load_entry
from .runtime import EnvironmentBlocked, Evidence, LocalService, RunError


def describe(case):
    description = None
    if case.entry is not None:
        try:
            source = ast.parse(case.entry.read_bytes(), filename=str(case.entry))
        except (OSError, SyntaxError) as exc:
            raise CatalogError(
                f"{case.id}: cannot read case description: {exc}"
            ) from exc
        description = ast.get_docstring(source)

    print(description or f"{case.id}: {case.title}\n\nNo case description available.")
    if case.status == "executable":
        command = "uv run"
        if "takflow" in case.capabilities:
            command += " --group workflow"
        if "orvix_local" in case.capabilities:
            command = f"SCENARIO_ORVIX_BIN=/absolute/path/to/orvix {command}"
        print("\nRun from the suite root:")
        for profile in case.profiles:
            print(f"  {command} run.py run {case.id} --profile {profile}")
        if "local" in case.profiles:
            print("\nLocal setup: docs/source/baseline.md")
    else:
        print(f"\nStatus: {case.status}")

    if case.entry is not None:
        readme = case.entry.with_name("README.md")
        if readme.is_file():
            print(f"\nCase details: {readme.relative_to(ROOT)}")


def execute(case, profile, runs_dir, transport="grpc", client="python", *, entry=None):
    if "private_runs" in getattr(case, "capabilities", ()):
        from ..recovery.inputs import private_root

        try:
            private_root(runs_dir)
        except (EnvironmentBlocked, OSError) as exc:
            print(f"RESULT=environment_blocked ({exc})")
            return 1
    evidence = Evidence(runs_dir, case, profile)
    if profile == "local":
        evidence.report.update(client=client, transport=transport)
    print(f"RUN_ID={evidence.directory.name}\nRUN_DIR={evidence.directory}", flush=True)
    service = None
    result, reason, exit_code = "passed", None, 0
    try:
        if entry is None:
            entry = load_entry(case.entry)
        if profile == "offline":
            entry.run(evidence)
        else:
            service = LocalService(evidence)
            if callable(getattr(entry, "prepare", None)):
                entry.prepare(evidence, service)
            service.start()
            entry.run(evidence, service)
    except KeyboardInterrupt:
        result, reason, exit_code = "interrupted", "Interrupted by Ctrl-C", 130
    except EnvironmentBlocked as exc:
        result, reason, exit_code = "environment_blocked", str(exc), 1
    except RunError as exc:
        result, reason, exit_code = "failed", str(exc), 1
    except Exception as exc:
        (evidence.directory / "error.log").write_text(traceback.format_exc())
        result, reason, exit_code = "failed", f"{type(exc).__name__}; see error.log", 1
    finally:
        if service is not None:
            try:
                try:
                    service.stop()
                finally:
                    cleanup = getattr(entry, "cleanup", None)
                    if cleanup is not None:
                        cleanup(evidence, service)
            except Exception as exc:
                (evidence.directory / "cleanup-error.log").write_text(
                    traceback.format_exc()
                )
                evidence.report["cleanup_error"] = type(exc).__name__
                if exit_code == 0:
                    result, reason, exit_code = "failed", "Service cleanup failed", 1
        evidence.finish(result, reason)

    print(f"RESULT={result}" + (f" ({reason})" if reason else ""), flush=True)
    return exit_code


def _parser(description):
    devel_root = ROOT.parent.parent
    if ROOT.parent.name == "repo" and devel_root.name == "takler-devel":
        evidence_root = devel_root.parent / "workspace"
    else:
        evidence_root = Path(os.environ.get("XDG_STATE_HOME", ""))
        if not evidence_root.is_absolute():
            evidence_root = Path.home() / ".local" / "state"
    parser = argparse.ArgumentParser(description=description)
    parser.add_argument(
        "--runs-dir",
        type=Path,
        default=evidence_root / "takler-test-suite" / "runs",
        help="Private evidence directory (default: %(default)s)",
    )
    return parser


def _add_run_options(parser, profiles, *, default_profile=None):
    parser.add_argument(
        "--profile",
        choices=profiles,
        default=default_profile,
        required=default_profile is None,
    )
    parser.add_argument("--client", choices=("python", "go"))
    parser.add_argument("--transport", choices=("grpc", "http"))


def _load_cases(parser):
    try:
        return load_catalog(ROOT / "catalog.toml")
    except CatalogError as exc:
        parser.error(str(exc))


def _run_case(parser, args, case, *, entry=None):
    if args.profile not in case.profiles:
        parser.error(f"{case.id} does not support profile {args.profile}")
    if args.profile == "offline" and (args.client or args.transport):
        parser.error("offline cases do not accept client or transport")
    os.umask(0o077)
    return execute(
        case,
        args.profile,
        args.runs_dir.resolve(),
        args.transport or "grpc",
        args.client or "python",
        entry=entry,
    )


def main():
    parser = _parser("Takler scenario runner")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("validate", help="Validate catalog entries and case paths")
    commands.add_parser(
        "list", help="List catalog cases and their implementation status"
    )
    description = commands.add_parser("describe", help="Show a case and how to run it")
    description.add_argument("case_id")
    run = commands.add_parser("run", help="Run one executable case")
    run.add_argument("case_id")
    _add_run_options(run, ("local", "offline"))
    inspect = commands.add_parser("inspect", help="Read a run's recorded result")
    inspect.add_argument("run_id")
    args = parser.parse_args()

    if args.command == "inspect":
        if re.fullmatch(r"[a-z]{3}-[0-9]{3}-[a-z0-9_]+", args.run_id) is None:
            parser.error("invalid run ID")
        report = args.runs_dir.resolve() / args.run_id / "report.json"
        if report.resolve() != report or not report.is_file():
            parser.error(f"run report not found: {args.run_id}")
        print(report.read_text(), end="")
        return 0

    cases = _load_cases(parser)
    if args.command == "validate":
        print(f"Catalog valid: {len(cases)} cases")
    elif args.command == "list":
        for case in cases.values():
            print(
                f"{case.id}\t{case.status}\t{case.kind}\t{','.join(case.profiles)}\t{case.title}"
            )
    elif args.command == "describe":
        case = cases.get(args.case_id)
        if case is None:
            parser.error(f"unknown case ID: {args.case_id}")
        try:
            describe(case)
        except CatalogError as exc:
            parser.error(str(exc))
    else:
        case = cases.get(args.case_id)
        if case is None or case.status != "executable":
            parser.error(f"{args.case_id} is not an executable case")
        return _run_case(parser, args, case)
    return 0


def main_case(filename):
    """Run the case module already loaded by Python as a script."""
    path = Path(filename).resolve()
    parser = _parser("Takler scenario")
    case = next(
        (case for case in _load_cases(parser).values() if case.entry == path), None
    )
    if case is None or case.status != "executable":
        parser.error(f"{path} is not an executable case in catalog.toml")
    parser.description = f"{case.id} {case.title}"
    _add_run_options(parser, case.profiles, default_profile=case.profiles[0])
    return _run_case(parser, parser.parse_args(), case, entry=sys.modules["__main__"])
