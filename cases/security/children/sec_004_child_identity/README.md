# SEC-004 child 身份与实例凭据

## 前置条件

需要通用在线环境和两个真实本地 Shell 作业。准备阶段启用授权并生成 operator 凭据，作业运行时再使用每个 attempt 的 child 凭据。Go 客户端和 Go/HTTP 默认交付覆盖均按组合矩阵准备。

所有凭据只用于本轮私有目录。拒绝响应会检查不泄露秘密，但 `private-secrets.json`、连接配置和含身份信息的运行证据仍不应公开分享。

## 场景步骤

1. 同时启动 worker 和 peer，分别使用缺失、错误及其他任务凭据完成 child 请求，要求拒绝且两个任务状态不变。
2. 暂停服务、重排 worker 并恢复，确认新 attempt 和新凭据与旧值、peer 凭据均不同。
3. 交叉使用旧/新 attempt 与旧/新凭据，要求全部拒绝且不改变当前或并行实例。
4. 使用当前凭据上报 `ready` 事件和 meter 50，确认接受，再正常完成两个作业并释放令牌。

## 关键证据

- `first-active.json`、`after-current-denials.json`、`second-active.json`、`after-stale-denials.json`、`valid-current-attributes.json`、`final.json` 保存身份阶段。
- `missing-pass.json`、`wrong-pass.json`、`peer-pass.json`、`old-attempt-old-pass.json`、`old-attempt-new-pass.json`、`new-attempt-old-pass.json` 保存预期拒绝。
- `report.json` 的 `checks.denials`、`old_attempt`、`new_attempt`、`current_child_accepted`、`peer_preserved` 汇总判据。
- `process-intervals.json` 和 `job-outputs.json` 核对真实实例及清理。

## 排查与限制

拒绝旧身份是核心通过判据，不能为让场景继续而补发有效旧凭据。若并行 peer 状态改变，优先按 attempt 和阶段快照定位身份串用。中断后同时核对两个作业进程和凭据文件的私有保留。
