# SEC-002 TLS 与证书验证

## 前置条件

需要通用在线环境和系统 `openssl`，用于在私有运行目录生成短期 CA、服务证书和不受信任 CA。Go 客户端需要 `SCENARIO_GO_CLIENT`；Go/HTTP 在默认交付清单中有声明覆盖。

`security/` 包含本轮私钥和证书，必须保持私有。Python/HTTP 使用 URL host 做证书名称检查，其他组合使用显式 TLS server name，生成页和报告会标明本轮口径。

## 场景步骤

1. 使用正确信任链和名称连接，确认 ping 与服务状态查询成功。
2. 分别使用不受信任 CA、错误证书名称和明文连接，要求有界连接失败。
3. 检查失败输出不泄露测试凭据。
4. 再次使用有效配置连接，确认失败探测没有破坏正常客户端或服务。

## 关键证据

- `wrong-ca.json`、`wrong-name.json`、`plaintext.json` 保存三类预期连接失败。
- `report.json` 的 `checks.trusted_ca_and_name`、`failures`、`recovered_valid_connection`、`certificate_checks_enabled` 和 `name_check` 汇总本轮 TLS 契约。
- `server.log` 和 `events.jsonl` 用于定位服务 TLS 配置及连接时间线；原始私钥不作为共享排错材料。

## 排查与限制

三种失败都是预期行为，重点检查是否分类为有界连接错误且没有泄密。不要在失败时直接关闭证书校验来“修复”用例。证书生成失败先检查 `openssl`，连接问题再核对本轮 `connect.yaml` 和 `security/` 配置。
