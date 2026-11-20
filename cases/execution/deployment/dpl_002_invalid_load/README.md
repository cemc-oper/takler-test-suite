# DPL-002 非法与重复部署

## 前置条件

需要通用在线环境，不执行真实作业。用例先加载稳定的 `/stable/keep`，再依次提交重复流程、运行时字段、未知类型、未知 schema 版本和破损 JSON；所有加载拒绝均为预期行为。

## 关键证据

- `before-invalid.json` 是原始公开快照，后续 `after-*.json` 必须在每个拒绝后与其完全一致。
- `duplicate_flow.json`、`runtime_field.json`、`unknown_type.json`、`unknown_version.json` 和 `broken_json.json` 是实际输入样本。
- `final-root.json` 确认根树没有部分加载的节点。
- `report.json` 的 `checks.rejected` 记录每类客户端错误，`definition_generation` 和 `original_tree_unchanged` 核对代次及原树保护。

## 排查与限制

不要只检查加载命令失败；还必须确认原流程、定义代次和根树均未改变。错误类别不符时对照对应输入和 `checks.rejected`。离线解析诊断见 `DEF-002`，合法流程更新见 `DPL-003`。
