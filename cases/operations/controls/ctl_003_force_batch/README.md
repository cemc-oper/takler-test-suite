# CTL-003 force 与批量控制

## 前置条件

需要通用在线环境和真实本地 Shell 作业。Python CLI 用 `--no-recursive`，Go CLI 用 `--recursive=false`，两端均关闭递归。用例把有效目标、已处于目标状态的任务和无效目标放在同一批 force 请求中，逐项检查返回结果；部分接受、部分拒绝是预期行为。

## 场景步骤

1. 对已运行任务批量设置 `active`，确认该目标保持原状态并返回对应逐项结果。
2. 在受控进程退出后，对目标任务执行有效的 `complete` force，并混入应被拒绝的目标。
3. 确认手动完成的任务没有伪造 attempt，应归还的令牌被释放，无关在途任务保持原身份和状态。
4. 放行剩余任务，核对最终状态和资源占用。

## 关键证据

- `before-active-force.json`、`process-exited-before-force.json`、`after-terminal-force.json`、`waiting-active.json`、`final.json` 保存控制前后快照。
- `report.json` 的 `checks.active_batch`、`terminal_batch` 保存逐项批量结果。
- `checks.forced_without_attempt` 和 `limit_final` 核对手动完成身份与资源释放。
- `job-outputs.json`、`process-intervals.json` 和 `events.jsonl` 用于区分真实执行与手动状态变更。

## 排查与限制

批量命令整体或单项出现预期拒绝，不代表整个场景失败；必须查看逐项结果。若退出码为 1 却缺少逐项结果，检查私有目录中 `force-active.json` 和 `force-complete.json` 的标准输出与错误流，先排除客户端参数错误。若手动完成出现新 attempt，或无关任务被改变，应对照 force 前后快照定位。
