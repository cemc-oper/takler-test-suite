# DEP-002 事件放行

## 前置条件

需要通用在线环境和真实本地 Shell 作业。上游任务通过 child 上报事件，下游只依赖指定的 `ready` 事件；无关事件和未设置状态都必须保持下游排队。

## 场景步骤

1. 上游运行时先检查事件未设置，下游保持 `queued`。
2. 上报无关事件，确认仍不放行。
3. 上报 `ready`，确认下游在上游仍为 `active` 时即可启动。
4. 先让下游完成，再让上游完成。核对最终业务结果为 21，实际作业进程并发峰值为 2。

## 关键证据

- `upstream-active.json`、`unset-event-blocks.json` 和 `unrelated-event-blocks.json` 保存上游初始运行与两个阻塞窗口的快照。
- `downstream-active.json`、`downstream-complete-upstream-active.json` 和 `final.json` 保存放行与完成阶段的快照。
- `report.json` 的 `checks.unset_blocked`、`unrelated_blocked` 和 `released_while_upstream_active` 对应三个核心判据。
- `job-outputs.json` 和 `checks.summary` 用于核对业务输出。`process-intervals.json` 记录真实进程的运行区间，`checks.process_peak_lower` 和 `checks.process_peak_upper` 均为 2。

## 排查与限制

无关事件不触发放行是预期行为。下游未启动时，先核对上报的事件名和值，再检查下游触发表达式；不要用上游是否完成替代事件条件。本用例不验证 meter 阈值，组合条件见 `DEP-003`。
