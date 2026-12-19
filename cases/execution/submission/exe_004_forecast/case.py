"""EXE-004 本地预报产品汇总和完整监控。

分别用 Python 和 takflow 构建同一需求的 v1 定义，对照独立预期图。
成功、失败和未验证输入均不得通过预检创建文件、分配身份或触发作业。
"""

from takler_test_suite.workflow.inputs import prepare as prepare


def run(evidence, service):
    from takler_test_suite.workflow.preview import qualify

    target, checks = qualify(evidence, service)
    evidence.record_checks(definition=target.name, **checks)


if __name__ == "__main__":
    from takler_test_suite.harness.runner import main_case

    raise SystemExit(main_case(__file__))
