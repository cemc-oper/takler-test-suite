# DPL-001 流程加载与部署核对

## 前置条件

需要通用在线环境，不启动真实作业。默认 Python/gRPC 可直接运行；其他客户端和传输按组合矩阵显式选择。用例只执行 `load`，不会执行 `begin`。

## 关键证据

- `definition.json` 是实际提交的流程定义，`loaded.json` 是加载后的公开快照。
- `report.json` 的 `checks.paths` 列出流程、容器和两个任务的节点路径。
- `checks.begun=false`、`task_attempts=0` 确认加载没有启动流程或创建 attempt。
- `checks.attributes_match=true` 对应节点类型、父子关系和初始状态，也涵盖流程参数与 limit，以及上游任务的事件初值和 meter 范围。

## 排查与限制

节点缺失或属性不符时，对照 `definition.json` 与 `loaded.json` 的对应节点，而不是只看任务状态。本用例不验证替换和非法加载保护，分别见 `DPL-003` 和 `DPL-002`。
