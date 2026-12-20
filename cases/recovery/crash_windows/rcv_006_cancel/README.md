# RCV-006 取消中断、旧备份与新尝试

## 前置条件

仅在 Linux、回环端口、pidfd 和 0700 私有目录下运行。要求具备终止本轮自有进程的权限。安装配套候选服务与原生库，以 `SCENARIO_GO_CLIENT` 指向配套 Go 可执行文件。`SCENARIO_S4_PY_CLIENT` 和 `SCENARIO_S4_GO_CLIENT` 分别指向冻结 S4 客户端。所有路径使用绝对路径。

```bash
export SCENARIO_CANCEL=all
uv run --locked python -B run.py --runs-dir "$RUNS" run RCV-006 --profile local --client python --transport grpc
uv run --locked python -B run.py --runs-dir "$RUNS" run RCV-006 --profile local --client go --transport http
```

## 场景步骤

1. 在全局暂停期间把两个均可调度的任务保存为同代旧版。启动源作业并同步 Init，再保存带身份与占用的当前版。把原作业托管给独立于服务的执行器。
2. C13 分别在登记意图、取得发送许可、外部调用完成但结果未写回时中断。C14 在受理后中断，另测仅丢处置文件、同时丢文件和本地摘要、独立校验记录损坏、收据前缀回退。
3. C15 在核实终止后结算前、发布后记账前及已落盘回复前中断。C16 让原作业在回复丢失时真实终止，重启后用全新身份重试。旧 Complete、Abort 和延迟回执不能影响新尝试。在新尝试存活时再次中断服务并复核。
4. 每个分支分别选择当前主文件或较旧备份。每次重启都由旧端与新端提前请求放行，再尝试强制运行。只在外部事实、所选版本和处置记录一致后核准并显式恢复。最终跨流程竞争者最多派生一次。

## 关键证据

`cancel-plan.json` 和 `matrix.json` 包含冻结输入、客户端摘要、分支编号和服务代次。`queued.check`、`active.check`、`interrupted.check` 与 `interrupted.ops` 保留实际文件。`server.jsonl` 记录各次写入、调用与屏障，`observations.jsonl` 记录进程、中断、所选版本和结果。`journal`、`executor/`、各作业的 `kernel-exit.json` 或 `reaped.json` 提供独立证据。`events.jsonl` 与 `service-*-lifecycle.json` 提供 SIGKILL、编码进程退出、端口回收与旧端拒绝记录。

完整运行后执行 `python -B -m takler_test_suite.cancellation.verify_interruptions "$PY_RUN" "$GO_RUN"`。复核器对每个运行重计 24 个分支、26 次中断和每次重启的外部调用总数。

## 排查与限制

`SCENARIO_CANCEL` 可选 `C13` 至 `C16` 或精确分支名，例如 `C15-published-backup`。所有中断只作用于测试目录内启动的服务。旧会话的请求只能查询历史，重发旧会话命令应被拒绝。处置记录缺损时保留暂停，清理杀掉的进程没有终止证明。不得将作业口令或原始私有文件发布到报告。
