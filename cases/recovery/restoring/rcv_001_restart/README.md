# RCV-001 正常停机与同地址恢复

## 前置条件

需要通用在线 Linux/WSL 环境和真实本地 Shell。用例通过显式 `setsid ... &` 构造在干净服务停止后仍存活的本地外部作业，不依赖 orvix。只观察本轮拥有的 PID，并在结束时统一清理。

## 场景步骤

1. 启动 finished 和 inflight，waiting 等待 inflight；让 finished 完成，保留 inflight 在途。
2. 正常停止服务，确认 checkpoint 保存公开状态，finished 进程已退出而 inflight 外部进程仍存活。
3. 在同一地址重启，确认恢复 `recovery` 暂停，已完成任务身份不变，checkpoint 未被提前改写。
4. 让原 inflight child 回报完成，确认恢复暂停仍阻止 waiting。
5. 显式 `server-resume` 后 waiting 才提交，最终所有任务完成且令牌释放。

S5 使用独立脚本和进程见证生成收据，提前恢复必须返回 33。核准落盘后仍暂停，随后显式恢复。S4 保留原先的直接恢复分支。

## 关键证据

- `first-active.json`、`before-stop.json`、`restored.json`、`child-completed-while-halted.json`、`resumed-waiting.json`、`final.json` 保存各阶段快照。
- `shutdown.checkpoint.json` 保存停机 checkpoint 对应状态，`service-offline.external.json` 证明外部 inflight 存活。
- `still-halted.status.json` 记录恢复暂停原因；`report.json` 的 `checks.external_job_survived`、`restored_child_accepted`、`completed_task_not_rerun`、`queued_until_resume` 汇总判据。
- `server_history`、`cleanup_history`、`process-intervals.json` 用于对齐两代服务和外部进程。

## 排查与限制

恢复后保持 `recovery` 暂停、接收原 child 回报但不启动 waiting 都是预期行为。不要在观察前手工恢复服务。若 inflight 没有存活或身份变化，先查 `service-offline.external.json` 和 PID 启动刻度；中断后必须独立确认外部进程已清理。
