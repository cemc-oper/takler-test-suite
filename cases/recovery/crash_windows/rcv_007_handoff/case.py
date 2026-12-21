"""RCV-007 验证 S4、S5 停机交接与回切。

核对 v3 来源、版本、外部进程及取消实际结果。拒绝的交接不得启动旧服务。
"""

from takler_test_suite.recovery.cutover import run
from takler_test_suite.recovery.transfer import prepare

__all__ = ["prepare", "run"]

if __name__ == "__main__":
    from takler_test_suite.harness.runner import main_case

    raise SystemExit(main_case(__file__))
