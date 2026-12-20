"""RCV-006：取消中断、旧备份与新尝试。

向自己的服务注入 SIGKILL，按主备实际内容和独立受理历史核对原作业、资源与重试。
"""

from takler_test_suite.cancellation.interruptions import GROUPS, run_matrix
from takler_test_suite.cancellation.scenario import prepare as configure


def prepare(evidence, service):
    configure(evidence, service, GROUPS)


def run(evidence, service):
    run_matrix(evidence, service)


if __name__ == "__main__":
    from takler_test_suite.harness.runner import main_case

    raise SystemExit(main_case(__file__))
