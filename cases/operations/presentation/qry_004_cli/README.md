# QRY-004 CLI 展示与独立 TUI 观察

## 前置条件

自动用例只需通用在线环境，构造包含 `queued`、`active`、`aborted` 和 `complete` 四类状态的真实流程并执行 CLI `show`。它不自动启动或操作 TUI，通常很快完成。

## 关键证据

- `cli-presentation.json` 保存实际 CLI 输出及四种状态和任务名的检查结果。
- `report.json` 的 `checks.cli_four_states` 汇总自动展示判据。
- `checks.tui` 明确标识人工 TUI 部分的状态，不应被当作自动通过。
- `server.log`、`events.jsonl` 和报告清理字段用于核对流程准备和服务收尾。

## 排查与限制

CLI 缺少状态或任务名时直接对照 `cli-presentation.json`。真实终端中的展开、详情、断线 stale 和恢复观察必须通过[独立 TUI 演练](../../../../docs/source/operator-exercise.md#独立-tui-演练)单独执行并记录结果，不能由本用例的 `passed` 推断。
