# DEP-002 事件放行

## 前置条件

需要通用在线环境和真实本地 Shell 作业。上游任务通过 child 上报事件，下游只依赖指定的 `ready` 事件；无关事件和未设置状态都必须保持下游排队。

## 场景步骤

1. 上游运行时先检查事件未设置，下游保持 `queued`。
2. 上报无关事件，确认仍不放行。
3. 上报 `ready`，确认下游在上游仍为 `active` 时即可启动。
4. 放行两个作业，核对最终业务结果为 21 和资源令牌归零。

## 关键证据

- `upstream-active.json`、`downstream-active.json`、`downstream-complete-upstreams-active.json`、`final.json` 保存事件门控各阶段。
- `report.json` 的 `checks.unset_blocked`、`unrelated_blocked` 和 `released_while_upstream_active` 对应三个核心判据。
- `job-outputs.json`、`process-intervals.json` 和 `checks.summary` 核对业务输出及真实进程。

## 排查与限制

无关事件不触发放行是预期行为。下游未启动时，先核对上报的事件名和值，再检查下游触发表达式；不要用上游是否完成替代事件条件。本用例不验证 meter 阈值，组合条件见 `DEP-003`。
