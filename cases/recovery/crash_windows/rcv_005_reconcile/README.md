# RCV-005 文件外受理与终态核对

## 前置条件

使用 Linux、pidfd、回环端口与独占的 0700 运行目录。只接受 Python/gRPC 和 Go/HTTP 两种组合。不要使用生产目录或外部队列。矩阵需要普通用户身份，以便通过收回目录写权限制造真实写入故障。

默认 `SCENARIO_RECOVERY=baseline` 只读取隔离副本，可在 S4 和候选安装上分别执行。候选版本另跑 `matrix` 和 `boundaries`。矩阵需要把 `SCENARIO_S4_PY_CLIENT` 和 `SCENARIO_S4_GO_CLIENT` 分别设为冻结 S4 可执行文件的绝对路径，`SCENARIO_GO_CLIENT` 指向本轮 Go 客户端。单行排查可把 `matrix` 换成 `R01` 至 `R18`。

```bash
for selection in matrix boundaries; do
    export SCENARIO_RECOVERY="$selection"
    uv run --locked python -B run.py --runs-dir "$RUNS" run RCV-005 --profile local --client python --transport grpc
    uv run --locked python -B run.py --runs-dir "$RUNS" run RCV-005 --profile local --client go --transport http
done
```

## 场景步骤

1. 在基线中先保存排队的 A、同流程的 B 和跨流程竞争者。三者共用容量 1。对照独立作业与较早文件，随后对照真实退出与过时的活动快照。
2. `matrix` 逐行重建主备和私有收据。受保护重启后用旧端提前恢复，再用新端尝试强制和批量写入。对比原身份、作业号、子进程退出、产物与占用。R03 和 R13 在保存失败后修复，R10 单独阻塞真实读取线程，R14 和 R15 再次重启。
3. 对核清的样本先落盘并核准，复查服务仍暂停，再显式放行。确认原作业完成后恰有一个受控竞争者启动。R09 证明未启动，再检查下一尝试的身份。R16 和 R17 必须拒绝监听，R18 明确全新启动。
4. `boundaries` 在进程屏障中固定异步保存顺序。受理、丢失响应、Init 和终态各测固定前、固定后发布前、发布后。每次在下一次保存前向自有服务发送 SIGKILL，检查工作进程退出，读回并重启。另在批量 Run 的首项目标改变后中断，逐项核对已生效的前缀。

## 关键证据

`recovery-plan.json` 保存输入摘要与执行选择。`matrix.json` 列出每行服务代次和结论，`boundaries.json` 与各子目录的 `order.jsonl` 提供固定、发布及服务提交顺序。`receipts.json`、`birth`、`kernel-exit.json`、`product` 和 `reaped.json` 分开记录受理、真实退出、产物与清理。`events.jsonl`、`service-*-lifecycle.json` 和 `report.json` 记录每次查询、请求及服务清理。

## 排查与限制

基线不执行恢复放行。检查点与绑定文件含私密凭据，不可随报告发布。受控提交方只证明这些隔离任务。缺证时保留暂停，清理时杀掉作业不计为作业完成。启动最多等待 20 秒，停机预留 15 秒。收到过期修订或来源超时后重新取完整清单，禁止无证补造 Init。

双端各有一次完整矩阵和一次边界运行后，在同一安装上执行 `python -B -m takler_test_suite.recovery.verify "$MATRIX_PY" "$MATRIX_GO" "$BOUNDARY_PY" "$BOUNDARY_GO"`。四个参数是私有的单次运行目录。复核按行重计进程、产物、退出方式和服务代次，并将固定点的任务身份与实际文件比较。

对比 S5、S6 安装时，每版单独保留四个目录。`recovery/runs` 放 RCV-001 至 004，`guard/matrix` 和 `guard/boundaries` 放 RCV-005，`cancellation/cases` 放 EXE-005，`interruptions/cases` 放 RCV-006。各场景均跑 Python/gRPC 和 Go/HTTP。首轮失败和重试分目录保留。`BUILDS` 取两套实际安装的 `package_matrix` 构建记录，`CONTROL` 为对应的 S5 冻结清单。`PREVIOUS` 为预先核对过的两个 S4 命令的 SHA-256 映射，键为 `python` 和 `go`。使用安装版解释器执行下列复核。

```bash
"$PYTHON" -IB -m takler_test_suite.recovery.package_review \
    --builds "$BUILDS" --control "$CONTROL" --previous "$PREVIOUS" \
    --old "$S5"/{recovery,guard,cancellation,interruptions} \
    --new "$S6"/{recovery,guard,cancellation,interruptions} > "$PRIVATE/review.json"
```

复核器逐代比对启动入口、实际加载的库、旧客户端拒绝和清理。故障注入脚本使用配套解释器。预期在就绪前拒绝的实例按端口、退出码和拒绝记录复核。分支和尝试身份只在本次运行内关联，跨版本比较占用、外部请求、重试与终态。这里的双版本回归不能代替双向交接。
