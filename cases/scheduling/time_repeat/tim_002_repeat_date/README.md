# TIM-002 当前循环与轮次身份

## 前置条件

需要通用在线环境和真实本地 Shell 作业。用例使用固定日期 `20260101`–`20260103` 的 `RepeatDate`，通过受控作业逐轮放行，不依赖等待真实日期变化。

## 关键证据

- `round-20260101-active.json`、`round-20260102-active.json`、`round-20260103-active.json` 分别保存三轮运行状态。
- 本轮私有数据目录中的 `<attempt>.date` 文件记录每个作业实际收到的 `RUN_DATE`。
- `final.json` 确认容器和流程完成，终值保持 `20260103`，观察窗口内没有第四轮。
- `report.json` 的 `checks.values`、`attempts`、`try_numbers` 和 `no_extra_round` 汇总日期顺序、实例身份和终止判据；`job-outputs.json`、`process-intervals.json` 核对真实作业。

## 排查与限制

日期值正确但 attempt 重用仍是失败。排查时按每轮 active 快照对照对应 `<attempt>.date`，不要只检查最终 repeat 值。本用例不验证墙钟时间条件，墙钟行为见 `TIM-001`。
