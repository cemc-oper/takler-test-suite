"""CAP-003：持续运行与资源回收。

长时间并行运行作业、查询和周期保存，包含慢查询取消和负载结束后的观察。
负载须达到配置的时长和推进要求，取消读取不得报告完成。
结束后须能继续查询，RSS、文件描述符和线程增长都须落在配置限额内。
"""

from takler_test_suite.harness.capacity import prepare as prepare
from takler_test_suite.harness.capacity_load import mixed


def run(evidence, service):
    mixed(evidence, service, endurance=True)


if __name__ == "__main__":
    from takler_test_suite.harness.runner import main_case

    raise SystemExit(main_case(__file__))
