# DEF-001 离线流程树构建

## 前置条件

只需通用离线环境：Python 3.11+、uv 和相邻的 Takler 源码。无需 `ss`、Go、orvix 或服务端口，通常数秒内完成。

## 关键证据

- `report.json` 的 `checks.nodes` 列出根、两个流程、嵌套容器和 Shell 任务的公开类型。
- `checks.event_ready`、`checks.limit` 分别记录事件初值及资源容量、占用和令牌。
- `checks.flows_begun=false` 与 `attempt` 相关断言确认构建没有启动流程或执行作业。
- `events.jsonl` 中的 `case_checks` 保存同一组判据。

## 排查与限制

本用例只验证内存中的公开定义 API，不验证 JSON 往返、部署或调度；这些分别由 `DEF-003`、`DPL-001` 和执行用例覆盖。路径或类型不符时直接对照 `checks.nodes` 与用例定义。
