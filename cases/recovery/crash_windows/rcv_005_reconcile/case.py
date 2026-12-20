"""RCV-005：文件外受理与终态核对。

独立受理记录须能发现排队快照漏掉的真实作业，以及活动快照未记下的真实终态。
基线不放行旧服务。矩阵在核准后显式恢复，保存边界使用自有进程和提交屏障。
"""

import hashlib
import os

from takler_test_suite.recovery.inputs import BOUNDARIES, MATRIX, matrix, selection


def prepare(evidence, service):
    service.recovery_selection = selection(
        os.environ.get("SCENARIO_RECOVERY", "baseline"),
        service.client_kind,
        service.transport,
    )
    if service.recovery_selection != "baseline":
        from takler_test_suite.harness.security import secure

        secure(evidence, service)
    evidence.write_json(
        "recovery-plan.json",
        dict(
            selection=service.recovery_selection,
            sha256=hashlib.sha256(MATRIX.read_bytes()).hexdigest(),
            rows=matrix(),
            boundaries=BOUNDARIES,
        ),
    )


def run(evidence, service):
    if service.recovery_selection == "baseline":
        from takler_test_suite.recovery.baseline_case import run_baseline

        run_baseline(evidence, service)
    elif service.recovery_selection == "boundaries":
        from takler_test_suite.recovery.boundaries import run_boundaries

        run_boundaries(evidence, service)
    else:
        from takler_test_suite.recovery.matrix import run_matrix

        run_matrix(evidence, service)


if __name__ == "__main__":
    from takler_test_suite.harness.runner import main_case

    raise SystemExit(main_case(__file__))
