# EXE-005 受控取消、作业退出与跨流程名额

## 前置条件

使用 Linux、pidfd、可设置子进程收养的普通用户和 0700 私有目录。只在隔离的本地执行器和回环服务上操作。设置 `SCENARIO_S4_PY_CLIENT` 和 `SCENARIO_S4_GO_CLIENT` 为冻结的 S4 可执行文件绝对路径。`SCENARIO_GO_CLIENT` 和 `SCENARIO_GO_MONITOR` 分别指向候选 Go 客户端和同版 monitorprobe。使用已安装候选服务和匹配原生库的套件环境。

```bash
export SCENARIO_CANCEL=all
uv run --locked python -B run.py --runs-dir "$RUNS" run EXE-005 --profile local --client python --transport grpc
uv run --locked python -B run.py --runs-dir "$RUNS" run EXE-005 --profile local --client go --transport http
```

## 场景步骤

1. C01–C03 分别阻塞排队任务、填满真实的 16 个提交槽、卡住进程创建前后并注入一次创建失败。检查是否真正派生、提交回调和本地槽的归还。
2. C04–C09 使用与服务进程分离的作业。延后公布受理，分别在 Init 前后发起取消，控制执行器的受理、拒绝、丢回复与进程退出。C06 故意让子进程继续存活。C08 另让客户端真实超时，按原编号查询。C09 在取消前分别关监控、停等待、断开读请求、等待读取超时和向等待进程发送 SIGINT，再验证重复和冲突请求。
3. C10–C12 带入先完成、受理后同步上报、上报与产物矛盾、错误代次或尝试、进程出生信息不符、非受控包装命令。使用旧客户端取得上报响应后才允许原作业退出。
4. 两个 Flow 竞争同一个容量为 1 的 Limit。检查每次写入后的占用、跨流程竞争者的首次提交与真实产物。无可信终态或证据矛盾时，竞争者始终不能启动。

## 关键证据

`cancel-plan.json` 固定矩阵与客户端摘要。`matrix.json` 将 20 个分支映射到独立编号和服务代次。`events.jsonl` 保留 CLI 响应和退出码。每个分支的 `server.jsonl`、`observations.jsonl`、`journal` 与 `executor/` 分别记录服务提交、外部观测、连续受理历史和受控执行器收发。`kernel-birth.json`、`kernel-exit.json`、`reports.jsonl`、`product` 和 `reaped.json` 区分真实结果、同步上报及清理。

用 `python -B -m takler_test_suite.cancellation.verify "$PY_RUN" "$GO_RUN"` 离线复核两个完整运行目录。核对器还会对 C06 记录的内存副本分别注入重复调用、错对象回执和提前释放，确认三种错误都能检出。

## 排查与限制

可将 `SCENARIO_CANCEL` 设为行号或分支名，例如 `C03`、`C08-timeout`。只认可完整双端运行。出生信息冲突采用同一 PID 与错误启动时刻组合，不等待内核重用 PID。停等和 SIGINT 由 Python 结果等待器连接相应端口，监控和断开请求使用所选客户端。执行器只管理原进程句柄及其进程组，非受控后端的命令退出不能证明作业终止。SIGKILL 清理不算取消成功。受限文件包含授权信息，禁止公开。
