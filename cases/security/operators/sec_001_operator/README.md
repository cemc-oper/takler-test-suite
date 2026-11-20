# SEC-001 操作凭据与授权

## 前置条件

需要通用在线环境。准备阶段会在本轮 `security/` 和 `private-secrets.json` 中生成 operator、错误 operator 及白名单测试凭据，并启用授权和审计；不得把这些文件公开分享。

## 场景步骤

1. 加载受保护流程，确认匿名 ping 仍可用。
2. 分别使用缺失和错误凭据执行查询、控制，要求分类拒绝。
3. 临时把白名单改为未列出的用户，确认即使持有 operator 文件也不能控制节点，随后恢复白名单。
4. 对照拒绝前后快照，确认树未变化；最后使用有效凭据查询并暂停节点。
5. 检查审计和服务日志不包含原始测试凭据。

## 关键证据

- `before.json`、`after-denials.json` 必须一致，`valid-control.json` 记录有效暂停后的状态。
- `missing-query.json`、`missing-control.json`、`wrong-query.json`、`wrong-control.json`、`unlisted-user.json` 保存分类拒绝结果。
- `audit.jsonl` 用于核对授权审计和脱敏。
- `report.json` 的 `checks.public_ping`、`denials`、`valid_operator_control` 和 `denied_tree_unchanged` 汇总判据。

## 排查与限制

匿名 ping 成功而受保护查询被拒绝是预期契约。不要在排错输出中复制 `private-secrets.json` 或 `security/*.secret`；共享证据前按[清理与归档](../../../../docs/source/troubleshooting.md#清理与归档)筛选文件。本用例不覆盖 TLS 和 child 身份。
