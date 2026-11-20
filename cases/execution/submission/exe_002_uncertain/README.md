# EXE-002 提交失败与结果未知

## 前置条件

准备支持 `local` 后端的真实 orvix，并将 `SCENARIO_ORVIX_BIN` 设为绝对可执行路径。用例会在私有运行目录创建提交包装器，分别模拟“确定失败”和“真实提交已成功、包装器随后报错”两种结果；不是使用伪造的 orvix 状态代替真实作业。

在线系统要求和组件路径见[环境准备](../../../../docs/source/baseline.md)与[环境与配置参考](../../../../docs/source/configuration.md)。运行会启动真实本地进程，须保留 `process-intervals.json` 供清理核对。

## 场景步骤

| 阶段 | 通过判据 |
| --- | --- |
| 确定失败 | 本地提交命令在启动业务进程前退出。任务进入 `aborted`，没有启动时间，资源令牌归还 |
| 结果未知 | 真实 orvix 已提交并启动作业，包装器随后返回错误。child 暂未上报，任务保持 `submitted` 并占有令牌，竞争作业仍排队；重排、强制运行及服务暂停恢复均不得重复提交 |
| child 确认 | 放行原作业的 child init 后，同一 attempt 进入 `active` 并清除提交不确定状态；原作业完成后，竞争作业才取得令牌并完成 |

## 关键证据

- `definite-failure.json` 保存确定失败阶段的公开状态。
- `data/submit-receipt.json` 区分真实 orvix 返回码和测试包装器注入的返回码。
- `external-status.json`、`submission-unknown.json` 对照真实外部进程与 Takler 中的 attempt、令牌和不确定原因。
- `child-confirms-submission.json`、`waiting-active.json`、`job-outputs.json` 核对 child 确认、竞争作业放行和业务输出。
- `orvix-version.json`、`orvix-sidecar.json` 记录组件版本和相关产物。
- `process-intervals.json` 与报告中的 `cleanup` 用于确认原作业和服务均已收尾。

## 排查与限制

卡在结果未知阶段时，先用提交回执的 `real_returncode` 和 `external-status.json` 中的 `RUNNING` 检查真实作业是否已启动，再对照 Takler 快照中的 attempt 和 `submission_unknown_reason`。

结果未知期间保持 `submitted` 是预期行为，不要仅因等待较长就强制重排；这可能制造重复作业。中断后必须先核对真实外部 PID 和运行器清理记录，再处理运行目录。
