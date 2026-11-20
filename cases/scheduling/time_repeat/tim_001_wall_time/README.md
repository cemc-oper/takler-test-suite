# TIM-001 当前时间条件

## 前置条件

需要通用在线环境、真实本地 Shell 作业和可用的真实墙钟。用例使用 `Asia/Shanghai` 时区，把目标设为当前时间之后的未来整分钟；通常仅时间闩锁就需等待约 25–85 秒，内部等待上限为 110 秒。

不要为加速测试手工修改 `time-plan.json` 或公开快照。共享文件系统等待可按[控制超时](../../../../docs/source/control-timeouts.md)调整，但这不会改变真实目标分钟。

## 场景步骤

1. 在目标时间前暂停上游和受门控任务，确认未来时间条件尚未闩锁。
2. 等到目标分钟，确认时间条件变为可用，但节点暂停仍阻止两个任务启动。
3. 解除受门控任务暂停，确认前置依赖未完成时仍保持排队。
4. 放行上游，确认其完成后受门控任务才启动，实际开始时间不早于目标分钟。

## 关键证据

- `time-plan.json` 记录构造时刻、目标时间、时区和 `HH:MM match and calendar latch` 规则。
- `time-latched-paused.json` 证明时间已闩锁而暂停仍有效。
- `before-target.json`、`upstream-active.json`、`gated-active.json`、`final.json` 保存各阶段公开状态。
- `report.json` 的 `checks.target`、`actual_started_at`、`delay_seconds`、`node_pause_verified`、`trigger_verified` 和 `wall_clock_unmodified` 汇总判据。

## 排查与限制

等待真实分钟是预期行为。超时先确认是否仍在 `time-plan.json` 的目标之前，再检查时区、调度推进和暂停状态。不要把时间条件单独满足误解为可以绕过节点暂停或前置依赖。
