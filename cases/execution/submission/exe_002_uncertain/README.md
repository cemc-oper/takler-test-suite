# EXE-002 提交失败与结果未知

准备支持 `local` 后端的真实 orvix，并在套件仓库根目录运行。 [环境准备](../../../../docs/source/baseline.md)

```bash
SCENARIO_ORVIX_BIN=/absolute/path/to/orvix uv run run.py run EXE-002 --profile local
```

| 阶段 | 通过判据 | 在 `RUN_DIR` 中查看 |
| --- | --- | --- |
| 确定失败 | 本地提交命令在启动业务进程前退出。任务进入 `aborted`，没有启动时间，令牌归还。 | `definite-failure.json` |
| 结果未知 | 真实 orvix 已成功提交并启动作业，测试包装器随后返回错误。child 暂未上报，任务保持 `submitted` 并占有令牌，竞争作业仍排队。重排和强制运行均被拒绝，服务暂停再恢复也不会重复提交。 | `data/submit-receipt.json`、`external-status.json`、`submission-unknown.json` |
| child 确认 | 放行原作业的 child init 后，同一 attempt 进入 `active`，清除提交不确定状态。原作业完成后，竞争作业才取得令牌并完成。 | `child-confirms-submission.json`、`waiting-active.json`、`job-outputs.json` |

卡在结果未知阶段时，用提交回执的 `real_returncode` 和 `external-status.json` 中的 `RUNNING` 检查真实作业是否已启动，再对照 Takler 快照中的 attempt 和 `submission_unknown_reason`。
