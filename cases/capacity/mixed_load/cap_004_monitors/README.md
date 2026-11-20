# CAP-004 独立监控窗口、任务上报与周期保存

## 前置条件

强制 Python/gRPC，需要 Takler TUI extra、真实 Textual 终端驱动和提供 pidfd API 的 `/usr/bin/python3`。默认是 34 节点小树、1 个真实 Shell 作业、1 个真实 TUI 和 3 个无界面读者；启动前至少准备 4 GiB 可用内存和 20 GiB 证据盘余量。

`SCENARIO_MONITOR_CONFIG` 选择整份配置，默认 `assets/monitoring.toml`。窗口数、作业并发、线程/进程读者和专项检查见[容量与多窗口监控](../../../../docs/source/capacity.md#cap-004-独立监控窗口)。

## 场景步骤

1. 为每个窗口建立独立连接和凭据，启动真实 TUI 与无界面读者，核对首开完整节点和冷启动清点。
2. 在真实 child 上报和周期保存期间执行同步、错峰刷新、详情读取和预期越权拒绝。
3. 从旧水位重连，确认各窗口读到对应标记并恢复视图。
4. 按配置执行保存期间首开、同步波次、慢读或 scope rebuild 专项检查。
5. 保存逐窗结果和资源样本，清理凭据、读者、辅助进程、真实作业和服务端口。

## 关键证据

- `monitor-config.json` 保存冻结配置和 SHA256；`cold-inventory.json` 记录首开节点、读者 PID 和连接归属。
- `windows.jsonl`、`monitor-summary.json` 汇总逐窗首开、计划/就绪时刻、TUI 首屏、刷新和重连。
- `child-receipts.jsonl`、`checkpoint-events.jsonl` 对齐真实上报和保存外部事件。
- 专项检查分别查看 `checkpoint-cold-open.json`、`checkpoint-sync.json`、`slow-reader.json` 和 `scope-rebuild/`。
- `resources.jsonl`、`host-resources.jsonl`、`process-intervals.json` 与报告 `checks.windows`、`cleanup` 用于资源和收尾核对。

## 排查与限制

先按窗口定位，再区分摘要可用、详情可用和真实 TUI 首屏，不能用一个时刻替代全部体验。慢读和 scope rebuild 要求线程读者，进程模式不能随意组合。专项检查是否启用以冻结配置为准。

CAP-004 自动驱动真实 TUI，但不代替人工终端观察；手动操作使用[独立 TUI 演练](../../../../docs/source/operator-exercise.md#独立-tui-演练)。共享运行目录前检查独立凭据和私有安全文件。
