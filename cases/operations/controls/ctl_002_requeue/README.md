# CTL-002 重排与旧实例隔离

## 前置条件

需要通用在线环境和真实本地 Shell 作业。用例先让旧受控进程退出，再重排任务并启动新 attempt，随后主动提交旧身份的完成回报；必须保留私有 PID 和 attempt 证据。

## 场景步骤

1. 启动目标任务和并行任务，保存旧 attempt、PID 和资源占用。
2. 让旧进程退出后执行 requeue，确认旧运行身份和令牌占用清除。
3. 重新启动，取得不同的新 attempt，并确认并行任务身份未变。
4. 使用旧 attempt 凭据上报完成，要求分类拒绝，新 attempt 和并行任务状态均不变。
5. 让新实例正常完成，核对最终输出和令牌释放。

## 关键证据

- `old-active.json`、`old-process-exited.json`、`requeued.json`、`new-active.json` 和 `final.json` 保存实例生命周期。
- `stale-complete.json` 记录旧 child 回报及拒绝结果。
- `process-intervals.json` 证明旧进程先退出；`report.json` 的 `checks.old_attempt`、`new_attempt`、`stale_child`、`peer_preserved` 和 `limit_final` 汇总隔离判据。
- `job-outputs.json` 用于区分各 attempt 的真实输出。

## 排查与限制

旧回报被拒绝是预期行为。如果它改变了新实例，应作为严重身份隔离失败处理，而不是忽略。重排前必须确认旧进程退出；中断后也要核对并行任务和目标任务的真实 PID 清理。
