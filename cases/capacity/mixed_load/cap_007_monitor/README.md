# CAP-007 完整监控与同版本核对

## 前置条件

使用 Linux、配套的 Takler 原生绑定、Python 和回环 gRPC。默认 small 使用 12 叶树。显式设置 `SCENARIO_FULL_MONITOR=large` 选用 106,300 叶树，需要数 GiB 内存和仓库外私有运行目录。

另有两个并发选项，`burst` 为自然传输，`held` 在第二页后只阻塞读者，等待旧摘要跨过 1,024 批。二者都在大树上开启真实调度。以下命令按顺序预览、执行和离线复核，每种模式各 1 次预热、3 次正式。执行目录必须是仓库外的新目录，预留至少 20 GiB 磁盘和 4 GiB 可用内存，另加运行开销。

```bash
umask 077
root=$(mktemp -d)
uv run --locked python -B -m takler_test_suite.full_monitor.admission
uv run --locked python -B -m takler_test_suite.full_monitor.admission --execute --runs-dir "$root/admission"
uv run --locked python -B -m takler_test_suite.full_monitor.admission --verify --runs-dir "$root/admission"
uv run --locked python -B -m takler_test_suite.full_monitor.boundaries
```

## 场景步骤

1. 启动独立服务和最小协议读者，选择根路径的全部深度和六组公开字段。服务在打开时记录不可变的版本 V 和检查依据。
2. 读者依次验证页号、字节、摘要、父子顺序及身份。确认 V 后单独上报一次背景 Meter，固定 W，安装增量并确认。再次拉取应无变化。
3. 关闭读者与服务。在计时外按固定的 V、W 分别遍历完整快照，逐项核对两份实际安装内容。核对不复用读者增量合并。

并发组选用 CAP-006 的 512 快组，首个有效页到达后才触发两个 Event。保留 3 个小 Flow 的 Shell 和 1 个普通任务，由独立受理端生成 516 份收据和 1,032 条上报。背景 Meter 不参与任何就绪条件，以首次 Event 的计划时刻为零点，每 100 ms 上报一次不同值，共 600 次。读者在写入持续时安装 V、W、X，并在末次写入后确认排空版本。关闭读者后再停服，停机状态不属于测量范围。

边界组独立核对单路径写 1,024、1,025 批以及单个事务修改 2,048、2,049 条路径。单独降低停滞读者的键数、字节或剩余租期，检查资源释放、正常重建和另一位读者继续接收新值。

## 关键证据

`reader.json`、`wire-samples.json` 保存读者进程、时刻、响应大小和批次证明。`reference.json`、`installed.json` 对应两侧逐行文件。差异报告指向路径和字段组，不输出字段值。检查 `meters.json` 和 `replay-cleanup.json` 可核实写入和清理。

并发组额外保留 `history.json`、`published.json`、`matched.json` 及 CAP-006 收据、命令、时间线。批次私有根目录保留 `plan.json` 和逐轮 `summary.json`。每轮 `resources.jsonl` 每秒采集进程和主机余量。离线复核会重新读取实际安装与参考文件、回放投放和受理记录、核对退出、边界和资源限制。

## 排查与限制

运行目录含会话标识和逐项公开值，只用于本机复核。进程退出时检查同目录的 `reader.log`、`replay-server.log`。小树和静态大树只验证协议与同版本比较。并发组选用最小协议读者，不能代表产品客户端的时延。受控屏障的耗时单列。

复核并只导出计数、版本号、资源用量及相对耗时可执行 `uv run --locked python -B -m takler_test_suite.harness.monitoring.admission_report --runs-dir "$root/admission" --output "$root/admission.csv"`。输出文件应尚不存在。该命令另核对原生生效记录，避免把 RPC 结束时刻当作写入时刻。

## 产品客户端和终端故障

[独立故障矩阵](../../../../docs/source/monitor-faults.md)使用 Python、Go 和 tmux 真实终端。包含 46 个本地窗口和单独的离线复核命令。CAP-004 仍使用 v1 判断，两个结果分别记录。

## 监控开关对照

单窗调试可用冻结清单中的编号。以下命令在仓库外建立新的私有子目录，由独立进程监视资源。不要把单次试跑混入正式批次。

```bash
umask 077
export trial_root=$(mktemp -d)
uv run --locked python -B - <<'PY'
import os
from pathlib import Path
from takler_test_suite.full_monitor.guard import launch

raise SystemExit(launch(Path(os.environ["trial_root"]) / "M04", {"SCENARIO_FULL_MONITOR": "M04"}))
PY
```

M01–M14 在同一版服务上复用 CAP-006 的短链、混合输入与快慢突发，以及 CAP-005 的 EPS 读写。奇数编号保留服务发布时钟和参考抽样，关闭监控会话。偶数编号增加独立的 Python gRPC 读者。稳定读者先建立完整视图，冷读者按首项计划时间提前 1 秒开始，投放不等待首读。只有监控走新端点的身份校验，原有回环写入通道按原方式运行。

`matrix.json` 与 `plan.json` 记录配置和原始计划。核对 `monitor-driver.json` 中的开始、抽样、结束和补充标记，结合 `monitor-service.json` 中的公开变化、请求、批次和资源记录，对照各独立读者的 `events.jsonl`。60 秒窗口在第 20、40 秒取样，突发窗口保留基线后的第一个增量。工作负载结束后单独改变无关叶的暂停状态，核实下一批仍可应用。完整参考文件在计量结束后从保留的相同版本生成，所有文件仅供本地核查。

M15–M21 分别启动 Python、Go、TUI 单读者和四个并发读者，监控走 gRPC 或 HTTP，投放通道保持不变。Go 组需要指向本机配套探针的 `SCENARIO_GO_MONITOR`，可在客户端仓库根目录用 `go build -trimpath -o "$SCENARIO_GO_MONITOR" ./internal/monitorprobe` 构建。TUI 需要 tmux。启动私有终端后先等待应用挂载，四读者共用两个测试身份，每个身份各有两个独立会话。每位读者有单独的目录和进程号。终端另外保存真实屏幕、首屏和选中行绘制时刻以及 UI 观察记录。首个有效画面必须包括大树统计和实际树行。

M22 在第二个 Python 读者验证第一页后才阻塞下一响应。驱动通过独立通道确认请求持续在途至少 2 秒，关闭该读者，核实服务撤销请求并回收名额。余下三位读者仍须通过中间、末态和下一批核对。

M23 和 M24 复用 CAP-006 的故障调度及独立收据。重排、替换、停机前后分别留样。中间状态可能已合并，服务侧先记录操作完成时的树版本和观察序号下界，读者返回覆盖这两个值的实际安装，另按同版本只读句柄做完整比较。检查点恢复由新进程负责，不能放行新作业。恢复时的独立监听端口、暂停状态和参考保存在 `recovered-monitor/`，M24 在此另开完整基线。故障组的恢复开销和正常窗口分开统计。

Linux 上的 Python 与 TUI 读者分别保留本次执行映像的 `VmHWM`（`peak_kib`）和 `getrusage`（`rusage_kib`）。后者在恢复进程启动读者时可能包含执行新程序前的父进程常驻内存。按本次执行映像峰值与外部独立采样中的较大值核对单读者预算，恢复服务进程另记。

## 逐轮离线核对

使用独立监视进程生成的单窗目录，路径指向 `resources.jsonl` 所在层级。新目录还含有采样编号、进程退出码和资源文件摘要。没有采样摘要的早期开发结果仅供诊断。

```bash
uv run --locked python -B -m takler_test_suite.harness.monitoring.matrix_audit M04 --runs-dir "$trial_root/M04"
```

复算从冻结投放表和原始收据开始，逐批核对页序、完成证明、确认、公开位置和实际安装，再逐读者验证基线、中间点、末态及下一批。安装 V 时已有的全部变化归首次积压，期间新发布的变化计入稳态，每次发布取第一个覆盖它的安装时间。无稳态样本时为 `null`。取消读者单独核对在途页、未安装提示、释放和退出。终端额外核对真实文本帧及选中尝试。恢复从新实例重新计量。以原始记录重算计数、最近秩分位和最慢项，`worst` 在本通道内从 0 起算，时延单位为毫秒。

退出码 0 表示本窗行为、证据和门限均通过，1 表示证据完整但有性能超标，2 表示原始证据不足或相互矛盾。复算不会启动服务，也不会把失败项改成零延迟。单窗结果不代替完整批次中的同轮配对。

[完整批次与导出](../../../../docs/source/monitor-matrix.md)使用同一份清单串行执行 24 个预热和 72 个正式窗口，单独保留失败和同轮复测。
