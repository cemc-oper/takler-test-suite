"""EXE-004 双入口预报产品汇总和完整监控。

分别用 Python 和 takflow 构建并预检同一需求的 v1 定义，再选择一份交给独立服务。
Orvix local 执行真实作业，逐项核对两支重叠、汇合顺序、进程退出和产物。
右支失败时不允许汇合。短观察超时后必须由原尝试继续完成。
"""

from takler_test_suite.workflow import inputs


def prepare(evidence, service):
    inputs.prepare(evidence, service)
    from takler_test_suite.workflow.processes import enable

    enable(service)


def run(evidence, service):
    from takler_test_suite.workflow.exercise import run as execute

    execute(evidence, service)


def cleanup(evidence, service):
    if hasattr(service, "previous_subreaper"):
        from takler_test_suite.workflow.processes import cleanup as collect

        collect(evidence, service)


if __name__ == "__main__":
    from takler_test_suite.harness.runner import main_case

    raise SystemExit(main_case(__file__))
