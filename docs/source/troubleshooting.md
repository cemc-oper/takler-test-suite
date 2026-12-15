# 排错与清理

## 从运行报告定位问题

打开 `RUN_DIR` 中的 `report.json`，查看 `result`、`reason` 和清理字段。也可以用 `run.py inspect` 读取同一报告。字段与证据文件说明见[运行报告与证据](reports.md)。

建议按以下顺序排查，避免一开始就陷入容量或客户端原始日志：

1. **记录入口结果。** 保存控制台中的退出码、`RUN_ID`、`RUN_DIR` 和 `RESULT`；如果命令在参数校验阶段退出，可能没有生成 `RUN_DIR`。
2. **区分环境和行为失败。** 查看 `report.json` 的 `result` 与 `reason`。`environment_blocked` 先补环境，`failed` 再查断言或异常。
3. **建立时间线。** 用 `events.jsonl` 找到最后成功操作、故障注入和首个失败事件，再对照相关阶段 JSON。
4. **查看对应日志。** 服务启动或行为问题看 `server*.log`，客户端非零退出看 `client-error.log`，未预期 Python 异常看 `error.log`，收尾异常看 `cleanup-error.log`。
5. **独立核对清理。** 即使业务判据已经通过，也要检查 `cleanup`、`cleanup_history` 和端口状态；清理失败会使整个用例失败。

带注释的目录示例见[证据目录](reports.md#证据目录)。

| `result` | 处理方法 |
| --- | --- |
| `environment_blocked` | 按 `reason` 补齐所选用例需要的组件或系统能力 |
| `failed` | 查看首个失败判据、异常和清理结果 |
| `interrupted` | 检查中断后的进程、监听端口和清理记录 |
| `passed` | 用例判据与清理均通过，可按需复查证据 |

| 文件或字段 | 用途 |
| --- | --- |
| `events.jsonl` | 按运行编号跟踪服务启停、客户端操作及判据 |
| 阶段 JSON、`job-outputs.json` | 核对阶段状态、attempt 和业务输出 |
| `process-intervals.json` | 按 PID、内核启动刻度和观察区间核对作业进程 |
| `server_history`、`cleanup_history` | 对齐恢复用例中的服务重启和清理代次 |
| `server*.log`、`client-error.log`、`error.log` | 定位服务或客户端错误及 Python 异常 |

## 批量排错

1. 在批量根目录打开 `summary.json`，比较 `expected_runs` 和 `passed_runs`，从 `results` 中筛出非零 `exit_code`、非 `passed` 的 `result`，或 `not_run`、`missing_report`。
2. 根据该项的 `group` 和 `case_id` 打开 `<group>/<case-id>.log`，确认控制台是否打印了 `RUN_ID`，以及失败发生在参数校验、服务准备还是用例阶段。
3. 按 `run_id` 进入 `<group>/<run-id>/`，沿用上文单次运行路径检查报告、时间线、日志和清理。
4. `not_run` 通常与批量中断有关；`missing_report` 表示子进程没有留下可定位的有效报告。两者都不能当作通过。
5. 只有确认所有已启动子运行均已收尾后，才归档或删除整个批量目录。重新运行必须使用一个新的批量根目录。

Selection 字段和并发行为见[批量运行与 Selection](batch.md)，汇总字段见[批量结果](reports.md#批量结果)。

## 常见问题

| 现象 | 核对与处理 |
| --- | --- |
| 找不到 `takler-server` 或 `takler-client-py` | 将 `TAKLER_PYTHON` 指向实际安装了 Takler 的解释器，确认两个入口位于它的 `bin` 目录 |
| Go、orvix 或查询探针缺失 | 按[外部组件路径](configuration.md#外部组件路径)设置所需的绝对可执行路径 |
| 控制超时被判定为无效 | 三项 `SCENARIO_*_TIMEOUT_SECONDS` 都只接受正整数秒；见[环境与配置参考](configuration.md#控制超时) |
| 批量入口拒绝已存在的输出目录 | 这是防止覆盖历史证据的保护行为；换用一个尚不存在的 `--runs-dir` |
| Selection 被拒绝 | 检查 `schema_version = 1`、组名、用例状态和 profile，并移除同一组内重复用例；见[Selection 格式](batch.md#selection-格式) |
| HTTP 连接失败 | 检查 `http` extra 及本次 `connect.yaml` 中记录的 HTTP 端口。HTTP 运行同时使用一个内部 gRPC 端口 |
| 作业退出等待超时或出现 `Process observer` 错误 | 对照[进程区间](reports.md#真实作业的进程区间)与 `data/*.pid` 中的实例名和 PID，再用启动刻度确认仍存活的进程。`.pid.tmp` 是尚未发布的临时文件。文件数相同也可能对应不同实例 |
| 查询过期、定时或恢复场景等待较长 | 查看该阶段是否正在等待真实时钟、租约过期或周期保存。共享盘上的 child CLI 和控制文件等待可按[控制超时](control-timeouts.md)配置 |
| checkpoint 恢复后服务处于 `halted` | 核对 `restore_summary`、外部作业和暂停原因，按用例要求处理后再执行 `server-resume` |
| checkpoint 写入失败后服务拒绝 `server-resume` | 恢复写权限，等待周期保存成功，再核对暂停原因。`server-resume` 即使被 `checkpoint_failure` 拒绝，也会清除 `manual` 和 `recovery` |
| orvix 生成的文件多于作业数 | `.job<UUID>` 是作业脚本，`.submit`、`.submit.log`、`.info.yaml` 是相关产物 |
| TUI 按键或截图无响应 | 检查终端焦点和尺寸。可在启动 TUI 前执行 `stty -ixon`。退出前先关闭命令面板 |
| TUI 恢复后仍显示旧错误 | 查看最新刷新时间及 stale 是否撤除，通知区域可能仍保留之前的错误 |

## 清理与归档

- 自动用例在正常结束和 Ctrl+C 时清理本次启动的服务、受控作业和查询探针。交互入口按[操作演练](operator-exercise.md)结束。
- 中断或失败后，查看 `cleanup_error` 和服务代次，确认本次监听已释放。用 `process-intervals.json` 中的 PID 和内核启动刻度确认原作业身份。
- 运行目录默认保留。确认进程和端口已清理、所需证据已归档后，再删除明确选定的 `RUN_DIR`。
- 原始 checkpoint、`private-*`、`security/`、生成的作业脚本及 `.submit` 文件可能含测试凭据。将这些文件保留在权限为 `0700` 的私有运行目录中。共享报告前，检查选中的文件是否包含本轮生成的 operator、API 或 child 凭据。
