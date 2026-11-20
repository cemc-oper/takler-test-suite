# BAS-003 客户端配置与环境隔离

## 前置条件

需要通用在线环境；运行器会启动主服务和名为 `peer` 的第二个独立服务，分别加载 `/address_a` 与 `/address_b`。Go 客户端需要 `SCENARIO_GO_CLIENT`，HTTP 需要 Takler `http` extra。

## 场景步骤

1. 仅提供地址环境变量，确认客户端到达 B。
2. 同时提供指向 A 的连接文件和冲突的地址、传输环境变量，确认连接文件优先。
3. 再提供指向 B 的 CLI 地址，确认命令行覆盖连接文件。
4. 指定不存在的连接文件，检查客户端分类诊断；随后恢复原环境，确认默认调用仍到达 A 且每次调用的环境修改没有泄漏。

## 关键证据

- `address_a.json`、`address_b.json` 是加载到两个服务的定义。
- `missing-config.json` 保存缺失连接文件的分类、退出码和客户端诊断；Python 与 Go 的对外错误形式分别断言。
- `report.json` 的 `checks.environment_target`、`config_over_environment`、`cli_over_config` 和 `subsequent_default_target` 记录优先级链。
- `report.json` 的 `server`、`peers.peer` 及对应清理字段区分两个服务的端口和生命周期。

## 排查与限制

如果到达了意外流程树，用例立即失败。先核对 `checks` 中 A/B 目标，再检查两份 `connect.yaml` 和端口。不要用外部全局 `TAKLER_*` 环境替代 CLI 参数作为套件配置入口；变量边界见[环境与配置参考](../../../../docs/source/configuration.md)。
