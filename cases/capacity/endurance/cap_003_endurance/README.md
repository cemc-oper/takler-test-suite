# CAP-003 持续运行与资源回收

## 前置条件

强制 Python/gRPC，需要 Linux 本地 Shell、稳定主机和充足证据盘。默认连续混合负载至少 7,200 秒，结束后另观察 135 秒，总运行超过两小时；应使用私有持久运行目录并避免同机干扰。

时长、预热、资源增长阈值和采样周期由完整容量配置冻结。开始前核对 `assets/capacity.toml` 和[容量指南](../../../../docs/source/capacity.md)，不要为了快速试跑而放宽资源门槛后仍沿用默认结论。

## 场景步骤

1. 运行真实作业、摘要/完整读取、慢读者取消和周期保存，达到配置的持续时长与推进要求。
2. 确认取消的慢读取不能报告完成，各轮 attempt 唯一，作业和读者持续推进。
3. 在稳态首尾窗口对 RSS、文件描述符和线程取中位数，计算增长及每小时 RSS 斜率。
4. 负载结束后进入 settle 观察，再次查询摘要，确认服务仍可读取且资源增长不超过冻结门槛。

慢读取消、收尾后再查询和资源趋势判据见[共享负载实现 `capacity_load.py`](../../../../src/takler_test_suite/harness/capacity_load.py)。

## 关键证据

- `capacity-config.json`、`rounds.jsonl`、`resources.jsonl`、`resource-summary.json` 保存输入、推进和资源序列。
- `query-statistics.json` 及各 `*.queries.jsonl`、`*.rpc.jsonl` 记录读取与取消；`after-settle` 证据对应结束后的可用性检查。
- `endurance-trend.json` 记录稳态窗口、样本数、实际时长、settle 时长及 RSS/FD/thread 趋势。
- `checkpoint-events.jsonl`、`job-outputs.json`、`process-intervals.json` 和报告 `checks.trend` 用于交叉核对。

## 排查与限制

区分负载推进失败、查询取消契约和资源趋势失败。RSS 汇总可能重复计算共享页，首尾窗口中位数也不能证明不存在更长时间尺度的泄漏；结论只适用于本轮配置和观测窗口。中断后仍需检查所有真实作业、读者和服务清理。
