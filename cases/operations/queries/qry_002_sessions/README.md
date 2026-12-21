# QRY-002 查询会话续期与视图重建

## 前置条件

使用 `local` profile。默认 Python/gRPC 可直接运行；选择 Go 客户端时，必须提供与 Go CLI 同源码版本构建的查询探针，见[环境与配置参考](../../../../docs/source/configuration.md)。

用例等待首个摘要页的续页游标过期，仅这一阶段就约需 120 秒，还需执行两个受控作业和重连检查。共享文件系统较慢时，可按[控制超时](../../../../docs/source/control-timeouts.md)调整 child 和客户端等待。

## 场景步骤

1. 获取摘要和一个真实续页游标。连续增量查询先保持原 revision，再随两个受控任务执行收敛到完成状态，并保留任务运行时的 attempt。先核对下游仍在排队且没有尝试，再让生产者上报完成。服务可以在上报客户端退出前提交下游。此时由下游提交命令等待测试放行，先核实前一个作业进程已经退出，且两次查询均看到下游已提交。放行后核对 Init 沿用同一尝试，两个受控作业脚本的进程峰值仍须为一。
2. 从收到首个摘要页起，用单调时钟计满 120 秒保留期并额外等 2 秒。其间每隔约 10 秒轮询增量会话。`expires_at` 为 UTC 时间，时钟向前跳或回拨都不改变本机等待时长。旧续页必须返回 `snapshot_expired`，持续轮询的会话仍须保有两个任务的完成状态并可读取实时详情；重连同一服务后也应读到已收敛节点。
3. 暂停服务并替换流程。旧视图须收到 `reset_required` 或对应范围失效标记，重新读取摘要时只应看到流程根和替换后的任务。

## 关键证据

- `events.jsonl` 的 `session_expiry` 在判定前记录发出续页请求时的单调计时与返回类别、错误码。`session-contract.json` 汇总各阶段，`lease_polls` 保留每次轮询的 `elapsed_since_receipt_s`。`elapsed_since_original_sample_s` 用 UTC 差值计算，仅供排查时钟变化。`expired_page`、`reconnected`、`rebuilt` 分别对应续页过期、重连和视图重建。
- `producer-active.json`、`downstream-submitted.json`、`downstream-active.json`、`jobs-complete.json` 保存公开任务快照。
- `job-outputs.json` 和 `process-intervals.json` 核对受控作业输出及进程退出。
- `report.json` 的 `checks` 汇总不变水位、稀疏变化、租约延续和替换失效判据。

## 排查与限制

如果用例在生成 `session-contract.json` 前失败，先查看 `report.json` 的 `reason`，再用 `events.jsonl` 确认最后一次查询或会话轮询。旧续页过期和替换后的失效响应是预期行为，不应单独视为测试失败。

本用例验证查询会话契约，不代替真实终端中的 TUI 观察；人工操作见[CLI/TUI 操作演练](../../../../docs/source/operator-exercise.md)。
