# DEP-001 顺序依赖与汇合

## 前置条件

需要通用在线环境和真实本地 Shell 作业。流程由 `prepare`、并行 `left`/`right` 和 `join` 组成，受控文件屏障保证可以观察依赖顺序，不依赖人为 sleep 猜测。

## 场景步骤

1. 确认 `prepare` 首先运行，左右分支在其完成前保持排队。
2. 放行准备作业后，确认两个分支都在其进程退出后启动，并存在真实运行重叠。
3. 分别放行左右分支，确认汇合只在两支完成后启动，最终业务计算结果为 18。

## 关键证据

- `prepare-active.json`、`branches-active.json`、`left-complete.json`、`join-active.json`、`final.json` 保存依赖推进快照。
- `process-intervals.json` 提供真实进程时间区间，用于证明分支重叠及汇合顺序。
- `job-outputs.json` 指向各任务输出，`report.json` 的 `checks.summary` 和 `ordering_verified` 汇总业务结果与顺序判据。

## 排查与限制

如果分支未放行，先检查上游完成状态和 `events.jsonl` 中的 child 回报；如果顺序判据失败，使用进程区间而不是仅按文件修改时间判断。本用例验证触发依赖，不覆盖事件、meter 或资源限制，分别见 `DEP-002`、`DEP-003` 和 `RES-001`。
