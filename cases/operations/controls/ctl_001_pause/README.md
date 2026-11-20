# CTL-001 节点与服务暂停

## 前置条件

需要通用在线环境和真实本地 Shell 作业。用例分别操作任务级 `suspend`/`resume` 和服务级 `server-halt`/`server-resume`，使用受控屏障区分在途回报和新调度。

## 场景步骤

1. 暂停目标任务，确认只阻塞对应任务，不影响无关节点。
2. 恢复任务并让在途作业运行，再暂停整个服务。
3. 在服务暂停期间让在途作业完成，确认 child 回报被接受，但新调度和手动 `run` 均被阻止。
4. 执行 `server-resume`，确认下游放行、流程完成且资源令牌归零。

## 关键证据

- `node-paused.json`、`node-resumed.json`、`held-complete.json` 区分节点暂停与恢复。
- `halted-status.json`、`halted-child-completed.json` 和 `service-resumed.json` 记录服务暂停、在途回报与恢复。
- `final.json`、`job-outputs.json`、`process-intervals.json` 核对最终业务状态和进程退出。
- `report.json` 的 `checks.node_pause_verified`、`halted_child_accepted`、`halted_manual_run_rejected` 和 `limit_final` 汇总判据。

## 排查与限制

服务暂停期间接受在途完成回报、拒绝新调度是预期组合，不要仅看到完成状态变化就误判服务已恢复。手动 run 被拒绝也是通过判据；具体诊断和恢复代次可对照 `events.jsonl`。
