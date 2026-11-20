# DEP-003 进度阈值与组合条件

## 前置条件

需要通用在线环境和真实本地 Shell 作业。用例构造两条上游路径，分别改变 child 事件和 meter，以“事件先到”和“meter 先到”两种顺序验证同一组合触发条件。

## 场景步骤

1. 仅设置 `ready`，确认对应下游保持排队。
2. 仅将 meter 提到阈值 50，确认另一条件未满足时仍不放行。
3. 对两条路径分别补齐第二个条件，确认 `ready && meter >= 50` 后才启动下游。
4. 检查 meter 从 49 到 50 的边界、下游在上游仍活跃时放行及最终业务结果。

## 关键证据

- `upstreams-active.json`、`both-conditions-release.json`、`downstreams-complete-upstreams-active.json` 保存关键快照。
- `report.json` 的 `checks.event_only_blocked`、`meter_only_blocked`、`threshold` 和 `released_while_upstreams_active` 汇总组合条件。
- `events.jsonl` 对齐 child 事件和 meter 上报，`job-outputs.json` 与 `process-intervals.json` 核对真实作业。

## 排查与限制

只有一个条件满足时保持 `queued` 是通过判据，不是等待异常。若阈值边界不符，按事件时间线核对实际上报值和触发表达式。本用例不验证资源并发限制。
