# RES-002 跨流程资源竞争

## 前置条件

需要通用在线环境和真实本地 Shell 作业。`/alpha` 与 `/beta` 共享定义在 `/alpha` 上、容量为 2 的 limit，覆盖成功、退出码 7 的失败和重排三种释放路径。Go/HTTP 在默认交付清单中有声明覆盖。

## 场景步骤

1. 启动 `/alpha/success` 与 `/beta/failure`，确认两项持有全部令牌，后续任务排队。
2. 让 success 完成，确认释放一个令牌后 `/alpha/retry` 才启动。
3. 让 failure 以状态 7 失败，确认 `/beta/advance` 取得释放的令牌，同时保留退出原因。
4. 让 retry 的旧进程退出后重排，确认旧 attempt 和占用清除，新 attempt 启动且与旧进程没有重叠。
5. 验证另一流程的 advance attempt 始终不变，最终完成所有应完成任务并释放全部令牌。

## 关键证据

- `initial.json`、`after-success.json`、`retry-active.json`、`after-failure.json`、`advance-active.json` 对齐成功和失败释放。
- `old-process-exited.json`、`after-requeue.json`、`new-retry-active.json` 和 `final.json` 对齐重排与新实例。
- `process-intervals.json` 证明旧新 retry 进程不重叠；`report.json` 的 `checks.release_paths`、`old_attempt`、`new_attempt` 和 `unrelated_attempt_preserved` 汇总身份隔离。
- `job-outputs.json` 保存各 attempt 输出，`limit_final=0` 核对最终占用。

## 排查与限制

失败和重排都是场景的一部分，不能仅凭出现 `aborted` 判定用例失败。若新 attempt 提前出现，先检查旧进程退出记录和服务暂停边界；若另一流程身份变化，对照 advance 各阶段快照。中断后必须确认全部真实作业已退出。
