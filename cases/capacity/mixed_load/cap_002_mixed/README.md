# CAP-002 活跃流程混合负载

## 前置条件

强制 Python/gRPC，需要 Linux 本地 Shell 和足够主机资源。默认负载包含 1,000 个背景任务、4 个并发真实作业、两位独立读者，持续 120 秒，另需准备和收尾时间。

配置通过 `SCENARIO_CAPACITY_CONFIG` 整份选择，实际阈值和推进门槛以 `capacity-config.json` 为准。不要与 CAP-003、CAP-004 或其他重负载并行。

## 场景步骤

1. 建立背景树和有界真实作业波次，同时启动摘要与完整快照读者。
2. 在配置时长内持续执行 child 回报、meter 更新、作业轮次和周期 checkpoint。
3. 检查每轮 attempt 唯一、作业推进达到门槛、两类读者持续取得结果，并观察外部 checkpoint 发布。
4. 停止负载后让作业和读者正常收尾，汇总查询延迟、RPC 字节数和保存重叠样本。

作业波次、并行读者和查询判据见[共享负载实现 `capacity_load.py`](../../../../src/takler_test_suite/harness/capacity_load.py)。

## 关键证据

- `rounds.jsonl` 记录各作业轮次、attempt 和 checkpoint 推进。
- `reader*-connection*.queries.jsonl`、`reader*-connection*.rpc.jsonl` 保存两位读者在各连接中的测量。
- `query-statistics.json` 汇总 summary/full/slow 的延迟、失败和可能保存重叠。
- `resources.jsonl`、`resource-summary.json`、`checkpoint-events.jsonl`、`job-outputs.json`、`process-intervals.json` 核对资源与真实作业。
- `report.json` 的 `checks.duration_seconds`、`rounds`、`concurrent_readers`、`real_meter_reports`、`periodic_checkpoint_publications` 汇总判据。

## 排查与限制

先检查是否达到时长和推进门槛，再分析延迟；共享主机负载会影响响应时间，不能只凭单个 p95 样本推断回归。可能的 checkpoint 重叠包含观测不确定性。本用例是 120 秒级混合基线，不证明长时资源稳定，长时趋势见 CAP-003。
