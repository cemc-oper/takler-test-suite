# CAP-001 大树与宽字段查询

## 前置条件

强制 Python/gRPC，并需要 Linux 本地服务和足够内存、磁盘。默认逐级加载 1,000、10,000、100,000 个叶任务，构建和完整读取耗时明显长于普通用例；资源预算、查询时限和大树尺寸以冻结的 `capacity-config.json` 为准。

可用 `SCENARIO_CAPACITY_CONFIG` 选择完整配置。运行前阅读[容量与多窗口监控](../../../../docs/source/capacity.md)，不要与其他高负载体测并行。

## 场景步骤

1. 将服务保持暂停，按配置逐级构造多流程、多组的大树，节点携带宽参数和可独立核对的字段。
2. 每个规模读取摘要、五组完整字段和宽字段分块，核对路径、节点数、字段值和字节完整性。
3. 观察周期 checkpoint 发布及读取与保存的外部时间区间。
4. 确认所有读取在配置时限内结束、资源未越界，并且没有提交任何真实业务作业。

## 关键证据

- `capacity-config.json` 保存配置、SHA256、CPU affinity 和测量口径。
- `large-tree-results.json` 汇总各规模读取结果；`large.queries.jsonl`、`large.rpc.jsonl` 保存端到端查询和各 RPC 样本。
- `resources.jsonl`、`resource-summary.json`、`checkpoint-events.jsonl` 用于分析资源与保存重叠。
- `report.json` 的 `checks.tasks`、`samples_per_mode`、`full_field_groups`、`wide_field_bytes`、`nodes_and_parameters_verified` 和 `real_jobs=0` 汇总判据。

## 排查与限制

先按规模定位失败，再区分构建、查询、宽字段组装和资源门槛。checkpoint 重叠是由外部文件事件界定的观测区间，不等于服务内部精确保存耗时。服务暂停且 `real_jobs=0` 是预期设计；本用例不测试活跃作业混合负载。
