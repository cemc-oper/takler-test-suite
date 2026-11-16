# RCV-003 周期保存后的崩溃窗口

从套件仓库根目录运行。用例需要提供 Linux pidfd API 的 `/usr/bin/python3`，用于清理测试服务的辅助进程。 [环境准备](../../../../docs/source/baseline.md)

```bash
uv run run.py run RCV-003 --profile local
```

| 观察阶段 | `saved` | `late_complete` | `late_submit` |
| --- | --- | --- | --- |
| 首次周期 checkpoint | `complete` | `active` | `queued` |
| 保存后、崩溃前 | `complete` | `complete` | `active` |
| 同地址重启后，服务内状态 | `complete` | `active` | `queued` |

用例在第二次保存前终止测试服务。通过时，checkpoint 字节保持一致，恢复后的服务处于 `recovery` 暂停，并且没有生成额外作业。独立观察进程时，`late_complete` 已退出，`late_submit` 的原进程仍存活。用例随后让原进程退出，无需用 child 回报改变已恢复的状态。

从 `RUN_DIR/crash-timeline.json` 核对保存、完成、提交和终止请求的顺序。对照 `crash-reference.checkpoint.json`、`restored.json` 和 `after-restart.external.json`，分别查看保存时的状态、恢复后的公开状态和实际进程身份。
