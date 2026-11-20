# RCV-003 周期保存后的崩溃窗口

## 前置条件

以普通 Linux/WSL 用户运行，并要求 `/usr/bin/python3` 提供 Linux pidfd API，用于观察和清理测试服务的辅助进程。服务 checkpoint 周期设为 35 秒，首次周期保存等待上限为 45 秒，建议预留 1–2 分钟。

用例只对本轮拥有的服务发送 `SIGKILL`，并在私有运行目录观察真实外部作业。不要共享本轮目录或手工修改其中的控制文件；相关系统能力见[环境准备](../../../../docs/source/baseline.md)。

## 场景步骤

| 观察阶段 | `saved` | `late_complete` | `late_submit` |
| --- | --- | --- | --- |
| 首次周期 checkpoint | `complete` | `active` | `queued` |
| 保存后、崩溃前 | `complete` | `complete` | `active` |
| 同地址重启后，服务内状态 | `complete` | `active` | `queued` |

1. 等待首次周期保存并冻结参考 checkpoint，随后让 `late_complete` 完成、`late_submit` 启动。
2. 在下一次保存前终止测试服务。checkpoint 字节必须保持不变，恢复服务须处于 `recovery` 暂停，且不得生成额外作业。
3. 独立观察外部进程：`late_complete` 已退出，`late_submit` 原进程仍存活。随后让原进程退出，不通过 child 回报改写已恢复状态。

## 关键证据

- `crash-timeline.json` 对齐保存、完成、提交和终止请求的顺序。
- `crash-reference.checkpoint.json` 保存 checkpoint 对应的公开状态；`restored.json` 和 `after-restart.external.json` 分别记录恢复后的服务状态与实际进程身份。
- `initial-active.json`、`before-checkpoint.json`、`after-checkpoint.json` 保存各阶段快照。
- `process-intervals.json` 和 `report.json` 的 `checks`、`cleanup_history` 用于确认无自动补提交、外部进程已核对且辅助进程已清理。

## 排查与限制

恢复后服务处于 `halted`/`recovery` 是预期保护，不代表恢复失败。先核对 `restore_summary`、外部进程和暂停原因，不要提前执行 `server-resume` 或补发 child 完成回报。

如果无法证明保存与崩溃的先后关系，用例应失败而不是根据最终状态猜测。共享主机调度会拉长观测时间，解释 `capture_to_kill_request_s` 等字段时应结合时间线和主机负载。
