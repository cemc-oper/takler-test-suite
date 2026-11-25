"""CAP-002：活跃流程混合负载。

在真实 Shell 作业和 child 回报持续发生时，并行读取摘要和完整快照。
作业轮次须达到配置规定的运行时长和推进要求，读者须持续取得结果，
并观察到周期 checkpoint 发布，最后作业和读者均正常收尾。
"""

from takler_test_suite.harness.capacity import prepare as prepare
from takler_test_suite.harness.capacity_load import mixed


def run(evidence, service):
    mixed(evidence, service)


if __name__ == "__main__":
    from takler_test_suite.harness.runner import main_case

    raise SystemExit(main_case(__file__))
