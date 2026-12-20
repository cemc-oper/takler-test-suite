"""EXE-005：受控取消、作业退出与跨流程名额。

在真实服务上比较外部请求、原始进程句柄和竞争者派生。命令受理不能单独结算名额。
"""

from takler_test_suite.cancellation.matrix import GROUPS, run_matrix
from takler_test_suite.cancellation.scenario import prepare as configure


def prepare(evidence, service):
    configure(evidence, service, GROUPS)


def run(evidence, service):
    run_matrix(evidence, service)


if __name__ == "__main__":
    from takler_test_suite.harness.runner import main_case

    raise SystemExit(main_case(__file__))
