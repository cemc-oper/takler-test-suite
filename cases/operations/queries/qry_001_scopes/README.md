# QRY-001 范围摘要与实时详情

## 前置条件

需要通用在线环境，不依赖长时真实时钟。默认 Python/gRPC 可直接运行；Go 客户端需要 `SCENARIO_GO_CLIENT` 和 `SCENARIO_GO_PROBE`。探针构建见[环境与配置参考](../../../../docs/source/configuration.md)。

## 场景步骤

1. 分页读取摘要，核对节点集合和续页行为。
2. 使用子树范围及深度筛选，并通过 CLI 检查深度参数。
3. 取得固定摘要样本后执行公开控制，确认旧摘要保持采样时状态，实时详情反映新变化。
4. 重复只读详情查询，确认读取本身不改变流程树。

## 关键证据

- `query-contract.json` 汇总分页、范围、固定摘要和实时详情结果。
- `cli-depth.json` 保存 CLI 深度筛选输出。
- `report.json` 的 `checks.expected_nodes`、`paged_summary`、`subtree_and_depth`、`summary_fixed_sample`、`detail_live_sample` 和 `detail_read_only` 对应各判据。
- `events.jsonl` 用于对齐公开控制与采样时刻。

## 排查与限制

旧摘要不随后续控制变化是固定采样的预期语义，不是查询过期错误。若详情和摘要看似矛盾，先对照采样 revision 与控制时间线。本用例不覆盖长会话租约和重连，见 `QRY-002`。
