# RCV-004 周期保存写失败与手动暂停

以普通用户在支持 Unix 目录权限的文件系统上运行。用例会临时撤掉本轮证据目录下的 checkpoint 子目录写权限。 [环境准备](../../../../docs/source/baseline.md)

```bash
uv run run.py run RCV-004 --profile local
```

1. 等待两次周期保存建立有效的主备文件，再撤掉 checkpoint 目录的写权限。服务须以 `checkpoint_failure` 暂停，保留原主备，拒绝恢复调度，同时继续接收在途作业的完成回报。
2. 恢复写权限。下一次成功的周期保存须轮转主备并解除 `checkpoint_failure`。下游作业的提交时间须不早于成功保存的时间。
3. 带着独立的 `manual` 暂停重复写入故障。故障期间执行 `server-resume` 会清除 `manual`，但因 `checkpoint_failure` 仍拒绝恢复调度。用例重新设置 `manual` 后修复写权限。下一次保存须只解除写入故障，新的排队作业要等显式恢复才能启动。

在 `RUN_DIR` 中对照 `first-write-failure.status.json` 和 `periodic-recovered-running.status.json` 查看第一轮恢复。第二轮可查看 `combined-resume-side-effect.status.json` 和 `failure-cleared-manual-remains.status.json`，核对每一步实际保留的暂停原因。
