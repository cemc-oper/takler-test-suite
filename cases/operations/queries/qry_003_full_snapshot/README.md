# QRY-003 同版本完整详细读取

## 前置条件

需要通用在线环境和一个真实受控作业，用于在完整读取期间制造并行状态变化。默认 Python/gRPC 可直接运行；Go 需要 Go CLI 和查询探针。完整读取固定返回 303 个节点，不是容量大树测试。

## 场景步骤

1. 在任务活跃时冻结查询版本，开始读取包含五组字段的完整快照，同时推进任务状态。
2. 确认完整读取始终返回原版本和原状态，后续查询才看到新版本。
3. 对宽字段分块逐字节拼接并计算 SHA256，核对续页和分块失败路径。
4. 主动取消读取，确认不能报告完成；另测超预算详情请求和 CLI 原生流式读取。

## 关键证据

- `frozen-snapshot.json` 和 `after-freeze.json` 对照冻结版本与后续公开状态。
- `cancelled-read.json`、`continuation-failures.json`、`budget-rejection.json` 记录取消、续页/分块失败和预算拒绝。
- `cli-stream.json` 保存原生流式读取结果。
- `report.json` 的 `checks.full_nodes=303`、`wide_field_bytes`、`wide_field_sha256`、`fixed_state_version`、`later_state_version` 和各完成/失败判据用于精确定位。
- `active-before-freeze.json`、`job-outputs.json`、`process-intervals.json` 核对并行作业。

## 排查与限制

取消、超预算和续页失败都是预期测试路径，不能把任何非空错误输出直接视为场景失败。若快照内状态不一致，先检查所有页面是否使用同一冻结版本；宽字段问题则比较字节数和 SHA256，而不是格式化后的文本。
