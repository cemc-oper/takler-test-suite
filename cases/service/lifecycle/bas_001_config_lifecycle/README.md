# BAS-001 服务配置、启动与停止

## 前置条件

需要通用在线 Linux/WSL 环境、`ss` 和待测 Python 环境中的服务及 Python CLI。可按 CLI 选择 gRPC 或 HTTP；HTTP 会同时使用内部 gRPC 端口。用例只加载初始空树，不提交业务作业，通常很快完成。

## 关键证据

- `connect.yaml` 保存本轮实际服务配置，`report.json` 的 `server` 记录公开端口、配置和日志位置。
- `checks.configured_ports`、`startup_status`、`listener_owned` 核对地址发布、初始状态和监听归属。
- `takler.check` 是停止时保存的 v3 空树 checkpoint，`checks.checkpoint_mode` 应记录 `0600` 权限。
- `checks.stopped_cleanly` 与 `cleanup` 核对退出码和端口释放。

## 排查与限制

启动失败先看 `server.log` 和 `readiness-error.log`，停止或端口问题看 `cleanup`。本用例验证单个隔离服务的生命周期，不覆盖 checkpoint 恢复；恢复行为见 `RCV-001`–`004`。
