# RCV-004 周期保存写失败与手动暂停

## 前置条件

必须以普通用户运行，且运行目录所在文件系统实施 Unix 目录权限；不能以 root 运行来模拟写失败。用例把 checkpoint 周期设为 20 秒，并临时撤掉本轮 `checkpoint/` 子目录的写权限，需经历多轮真实保存，建议预留数分钟。

只修改本轮私有证据目录的权限，入口会尝试恢复原权限并清理服务。系统要求见[环境准备](../../../../docs/source/baseline.md)，控制等待配置见[控制超时](../../../../docs/source/control-timeouts.md)。

## 场景步骤

1. 等待两次周期保存建立有效主备，再撤掉 checkpoint 目录写权限。服务须以 `checkpoint_failure` 暂停，保留原主备，拒绝恢复调度，同时继续接收在途作业完成回报。
2. 恢复写权限。下一次成功保存须轮转主备并解除 `checkpoint_failure`，下游作业提交时间不得早于成功保存时间。
3. 带着独立的 `manual` 暂停重复写入故障。故障期间执行 `server-resume` 会清除 `manual`，但因 `checkpoint_failure` 仍拒绝恢复调度；重新设置 `manual` 后修复权限，下一次保存只解除写入故障，新的排队作业等待显式恢复。

## 关键证据

- `first-write-failure.status.json` 和 `periodic-recovered-running.status.json` 对应第一轮故障与自动恢复。
- `combined-resume-side-effect.status.json`、`failure-cleared-manual-remains.status.json` 区分第二轮中手动暂停和写入故障的清除时机。
- `checkpoint/` 下的主备文件及各阶段 `*.status.json`、`*.checkpoint.json` 用于核对保存代次和公开状态。
- `report.json` 的 `checks` 汇总主备保留、在途回报、拒绝恢复、自动恢复和手动暂停判据；`process-intervals.json` 核对作业退出。

## 排查与限制

`server-resume` 即使被 `checkpoint_failure` 拒绝，也会清除 `manual` 和 `recovery`，这是本用例明确验证的副作用，不能仅凭恢复命令非零退出判断测试失败。

若写权限故障没有生效，先确认当前用户和文件系统权限语义。失败后必须检查 checkpoint 目录权限是否恢复；手工处理前只操作报告中明确记录的本轮目录，不要对系统其他 checkpoint 目录执行权限变更。
