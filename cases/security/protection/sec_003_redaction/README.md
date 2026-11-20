# SEC-003 敏感信息与非法访问

## 前置条件

需要通用在线环境和查询探针。Python 使用套件内置探针；Go 还需要 `SCENARIO_GO_PROBE`。准备阶段生成随机 `API_KEY` 测试秘密，并配置公开查询脱敏。

`private-secrets.json` 和 `private-definition.json` 可能包含原始秘密，只能保留在私有运行目录；公开证据必须确认不含该值。

## 关键证据

- `before.json` 与 `after.json` 必须一致，证明查询和非法请求没有改变应用状态。
- `redacted-detail.json` 应显示 `API_KEY` 已脱敏且没有 value，同时 `PUBLIC_VALUE=visible-sample` 仍可见。
- `invalid-field.json` 保存未知字段的 `invalid_request` 响应。
- `query-denials.json` 汇总客户端范围限制、未知字段和服务端越界 scope 拒绝。
- `report.json` 的 `checks.parameter_redacted`、`public_parameter_visible`、`scope_escape_rejected` 和 `query_read_only` 汇总判据；审计及服务日志也须通过无秘密检查。

## 排查与限制

排错时不要把原始秘密贴入问题报告，即使它只是本轮测试值。普通参数可见而敏感参数无 value 是预期结果。若脱敏失败，应停止共享该轮目录并保留最小私有证据定位泄露路径。
