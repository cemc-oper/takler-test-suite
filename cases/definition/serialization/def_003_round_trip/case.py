"""DEF-003：定义导出与离线重建。

导出带重复规则、触发条件和作业属性的流程定义，再从 JSON 重建。
重新导出的定义须与原导出相等。重建后的事件、meter 和资源占用须回到初始值，
原流程中为测试设置的运行时值须保持不变。
"""

from takler.core import Flow, NodeStatus, Parameter, RepeatDate
from takler.schema import parse_definition
from takler.serialization import build_definition, export_definition
from takler.tasks.shell import ShellScriptTask

from takler_test_suite.harness.runtime import require


TRIGGER = "./prepare == complete and ./prepare:ready == set"


def build_flow():
    flow = Flow("forecast")
    flow.add_parameter("MODE", "offline")
    flow.add_parameter(Parameter("OPTIONAL", None))
    flow.add_repeat(RepeatDate("DAY", "20261105", "20261109", 2))
    flow.add_limit("slots", 2)
    prepare = flow.add_task("prepare")
    prepare.set_default_node_status(NodeStatus.complete)
    prepare.add_event("ready", True)
    prepare.add_meter("progress", 5, 100)
    solve = flow.add_task(
        ShellScriptTask("solve", script_path="templates with spaces/solve.takler")
    )
    solve.add_trigger(TRIGGER)
    solve.add_in_limit("slots", "/forecast", tokens=2)
    solve.add_time("07:30")
    return flow, prepare


def run(evidence):
    flow, prepare = build_flow()
    event_set = prepare.set_event("ready", False)
    require(event_set, "Could not set in-memory event sample")
    meter_set = prepare.set_meter("progress", 73)
    require(meter_set, "Could not set in-memory meter sample")

    document = export_definition(flow)
    path = evidence.directory / "definition.json"
    path.write_text(document.model_dump_json(indent=2) + "\n")
    payload = path.read_bytes()
    check_pure_definition(payload.decode())

    parsed = parse_definition(payload)
    check_parsed_definition(parsed)
    rebuilt = build_definition(parsed)
    check_rebuilt_defaults(rebuilt, flow)
    re_exported = export_definition(rebuilt)
    require(re_exported == parsed, "Definition changed on re-export")
    require(
        prepare.find_event("ready").value is False
        and prepare.find_meter("progress").value == 73,
        "Export or rebuild modified the source runtime sample",
    )
    evidence.record_checks(
        schema_version=1,
        flow=rebuilt.node_path,
        tasks=["/forecast/prepare", "/forecast/solve"],
        source_sample={"ready": False, "progress": 73},
        rebuilt_defaults={"ready": True, "progress": 5, "begun": False, "try_no": 0},
        re_export_equal=True,
    )


def check_pure_definition(text):
    for field in (
        "runtime",
        "secrets",
        "state",
        "begun",
        "calendar",
        "attempt_id",
        "try_no",
        "task_id",
        "job_password",
        "generated_parameters",
    ):
        require(f'"{field}":' not in text, f"Pure definition includes {field}")


def check_parsed_definition(parsed):
    require(
        (parsed.kind, parsed.schema_version, parsed.root.name)
        == ("takler.definition", 1, "forecast"),
        "Wrong versioned definition header",
    )
    wire = parsed.root.model_dump(mode="json")
    require(
        wire["user_parameters"]
        == [{"name": "MODE", "value": "offline"}, {"name": "OPTIONAL", "value": None}]
        and wire["repeat"]
        == {
            "type_id": "takler.repeat.date",
            "name": "DAY",
            "start_date": "20261105",
            "end_date": "20261109",
            "step": 2,
        }
        and wire["limits"] == [{"name": "slots", "limit": 2}],
        "Wrong flow definition values",
    )
    prepare_wire, solve_wire = wire["children"]
    require(
        prepare_wire["default_node_status"] == "complete"
        and prepare_wire["events"] == [{"name": "ready", "initial_value": True}]
        and prepare_wire["meters"]
        == [{"name": "progress", "min_value": 5, "max_value": 100}],
        "Wrong event, meter or default status definition",
    )
    require(
        solve_wire["trigger"] == TRIGGER
        and solve_wire["in_limits"]
        == [{"limit_name": "slots", "node_path": "/forecast", "tokens": 2}]
        and solve_wire["times"] == [{"time": "07:30"}],
        "Wrong trigger, limit reference or time definition",
    )


def check_rebuilt_defaults(rebuilt, flow):
    new_prepare = rebuilt.find_node("/forecast/prepare")
    new_solve = rebuilt.find_node("/forecast/solve")
    require(
        type(rebuilt) is Flow
        and rebuilt is not flow
        and not rebuilt.begun
        and type(new_solve) is ShellScriptTask
        and new_solve.script_path == "templates with spaces/solve.takler"
        and new_solve.trigger_expression.expression_str == TRIGGER
        and new_solve.attempt_id is None
        and new_solve.try_no == 0,
        "Rebuilt flow differs from the expected offline structure",
    )
    require(
        new_prepare.default_node_status == NodeStatus.complete
        and new_prepare.state.node_status == NodeStatus.unknown
        and new_prepare.find_event("ready").value is True
        and new_prepare.find_meter("progress").value == 5
        and rebuilt.find_limit("slots").value == 0
        and not rebuilt.validate_limit_references(),
        "Rebuild did not restore fresh definition defaults",
    )


if __name__ == "__main__":
    from takler_test_suite.harness.runner import main_case

    raise SystemExit(main_case(__file__))
