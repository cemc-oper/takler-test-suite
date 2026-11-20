# DEF-003 定义导出与离线重建

## 前置条件

只需通用离线环境。用例构造包含重复规则、时间、触发条件、Shell 属性和资源引用的流程，不启动服务或作业，通常数秒内完成。

## 关键证据

- `report.json` 的 `checks.source_sample` 保存原流程中为测试设置的运行时事件和 meter 值。
- `checks.rebuilt_defaults` 记录重建后的事件、meter、`begun` 和重试计数初值。
- `checks.re_export_equal=true` 表示重建后再次导出的定义与原导出完全相等。
- `checks.tasks`、`checks.flow` 和 `schema_version` 用于定位结构或版本差异。

## 排查与限制

往返相等不仅要求节点存在，还要求定义属性、触发条件和资源引用保持一致。若重新导出不相等，应先区分是结构丢失还是运行时值被意外序列化。本用例不执行重建后的流程，运行身份和调度行为由在线用例覆盖。
