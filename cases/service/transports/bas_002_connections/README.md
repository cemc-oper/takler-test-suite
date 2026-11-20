# BAS-002 传输选择与连接失败

## 前置条件

需要通用在线环境和所选客户端。Python 为默认客户端；Go 需要 `SCENARIO_GO_CLIENT`。gRPC/HTTP 都可作为显式测试入口，但默认交付清单中的声明覆盖以[组合矩阵](../../../../docs/source/cli.md#客户端与传输组合)为准。

## 关键证据

- `report.json` 的 `checks.transport` 和 `checks.reachable` 记录本轮组合及启动后的可达状态。
- `checks.wrong_port` 保存访问无人监听端口时的错误类别、退出码和重试窗口。
- `checks.after_stop` 保存服务停止后的连接失败结果；两种失败均要求 `ClientConnectionError` 和退出码 `4`。
- `events.jsonl` 与 `server.log` 用于对齐停止操作和失败探测。

## 排查与限制

连接失败是本用例的预期判据，不能仅凭客户端非零退出认定测试失败。若错误类别或退出码不符，再对照 `checks` 和 `client-error.log`。本用例不测试 TLS 信任失败，TLS 见 `SEC-002`。
