# EXE-004 双入口预报产品汇总和完整监控

## 前置条件

需要 Python 3.11 及以上、Takler 配套原生服务（S5 使用 0.1.5 / API 10，复核 S4 存档使用 0.1.4 / API 9）、带 `workflow` 依赖组的 takflow、Linux 本地进程观测和真实 Orvix local。将 `SCENARIO_ORVIX_BIN` 设为名为 `orvix` 的绝对可执行路径。证据目录须位于检出外并仅本人可读。

`SCENARIO_FORECAST` 选择 `assets/full_monitor/workflow-matrix.csv` 中的一行。W01 至 W06 使用默认 Python/gRPC，W07 至 W12 使用 `--client go --transport http` 并设置 `SCENARIO_GO_CLIENT`。不指定行时分别使用 W01 和 W07。组件缺失或组合不匹配会在服务启动前返回 `environment_blocked`。

## 场景步骤

1. 由 Python 的 Flow 和 takflow 的 WorkflowEngine 分别创建 prepare、两支及 merge。检查导出的 v1 文档与 `assets/forecast/requirements.toml`，逐项比对嵌套路径、依赖、顺序、脚本、继承、事件、进度和共享令牌。
2. 在只读模板目录对两份定义和原生 Flow 预检。对每个入口注入 11 组反例，检查错误所属节点、字段及类别。不可执行的扩展与动态包含必须单列为未验证。
3. 比对独立监控的服务会话、两个版本号、公开内容摘要、文件清单、身份与钩子调用。预检期间禁止写入和外部动作。

4. 只装载矩阵指定的那份定义。启动真实服务及 Orvix local。监控确认 ready 事件及 20、80 两个进度值后才依次放行 prepare。
5. 两支都 active 且各持一枚 workers 令牌时，对照 Orvix sidecar、运行中状态、Init、脚本发布的 PID 和内核启动时刻。确认存活区间重叠、分支值为 10 和 31 后放开左支。
6. 左支完成时右支仍须 active 并持有令牌。受控等待行先用 2 秒观察同一目标，核对超时后原尝试仍在。全部行都在解除右支屏障前启动正常观察，正常观察上限为 120 秒，单流程总预算 300 秒。
7. 失败行核对右支内核退出码 7 和 Abort，merge 保持 queued，无授权、脚本或产物。其他行只允许两支完成后授权一次 merge，结果必须逐字节符合预期，包含末尾换行。
8. 关闭读者和服务，检查读者数、端口、提交槽、令牌、子进程和关机检查点。离线复核实际命令与调度记录，再给出本行结论。

## 运行示例

在套件根目录运行。每条命令使用单独的 Linux 进程。运行器需能读取 `/proc` 并通过 `PR_SET_CHILD_SUBREAPER` 收集这次执行的内核退出状态。设置 `SCENARIO_ORVIX_BIN` 和 Go 路径后执行下列命令。

```bash
umask 077
SCENARIO_FORECAST=W04 uv run --locked --group workflow python -B run.py run EXE-004 --profile local
SCENARIO_FORECAST=W11 uv run --locked --group workflow python -B run.py run EXE-004 --profile local --client go --transport http
```

## 关键证据

- `components.json` 记录版本、原生包、child 程序、Orvix 及输入摘要。
- `python.json`、`takflow.json` 为独立导出的定义。`definitions.json` 给出各自摘要、模板摘要及消除本轮工作路径后的定义摘要。
- `preflight.json` 包含每项反例的定位、运行期占位假设、只读目录清单及预检前后版本。保留在私有运行目录中。
- `phase-*.json`、`short.json`（仅受控等待）、`progress.json` 和 `normal.json` 记录有序屏障、最后可信版本及目标尝试。
- `receipts.json`、`process-intervals.json`、`kernel-exits.json` 和 `scheduler-evidence.json` 分别保存原始受理与状态、进程区间、内核回收和服务进程采样。服务入口使用安装的 TaklerServer 和内置 ScheduleTiming，另记录命令到达及返回时间。
- `verified.json` 记录离线复算结果。最终仍须检查 `report.json` 的运行及清理状态。预期的业务失败或观察超时在所有保护条件均满足后才算用例通过。

## 排查与限制

参数、路径和脚本不对外发布。预检使用示意身份，无法确认任何真实作业已被受理。目录差异或短暂的创建后删除都判为失败。切换到匹配的依赖和配套二进制后再重跑。

Orvix local 的结束标签无法区分实际脚本成功或退出 7。必须同时核对内核退出码、真实 child 上报与业务产物。调试时保留同一个私有目录，避免移动后破坏绝对路径关联。只读预检与进程控制均使用本机受信任样例，不代表业务集群的提交及恢复语义。

## 等待原因和身份专项

以下命令单独使用新的私有运行目录。先按前置条件配置真实 Orvix local 和 Go 客户端。每种传输分别检查 39 个受控观察点和 13 个与受理、失败和恢复相关的观察点。它们都不计入 W01 至 W12。

```bash
umask 077
dir="$HOME/.local/state/takler/wait-controls"
uv run --locked --group workflow python -B -m takler_test_suite.workflow.waits --runs-dir "$dir"
uv run --locked --group workflow python -B -m takler_test_suite.workflow.waits --runs-dir "$dir" --verify
```

- 原生检查用内置调度器控制执行边界，读者经启用认证的本地端口获取视图。逐节点比对实际检查时刻、来源树版本和身份。时间未到不推断其他原因，完成条件为假也可能允许普通运行。
- 保持全部待提交名额和进程槽，分别核对等待、缓存溢出、撤销、派生前取消和真实提交命令返回。命令返回零仍缺少可验证的作业号。暂停、重试、强制完成、同路径替换、旧上报、断线、查询服务停止和凭据撤销各有独立样本。
- 外部作业使用 EXE-002 的真实受理故障夹具。包装器在 Orvix 成功后返回 73。保持原始工作进程，重启服务，从关机检查点暂停恢复。既要对照启动时刻、脚本和独立受理收据，也要核对服务中的原代次、尝试、占用和 Init。仅在确认唯一提交方和外部状态后放开测试服务。
- S5 额外核对新服务拒绝提前恢复、受理凭据与原尝试相符、核准后仍暂停、显式恢复后原作业完成的顺序。离线复核会把 `receipts.json`、`recovery-approval.json` 和 `events.jsonl` 与服务清单、脚本摘要、进程启动刻度关联。这些核查不增加观察点。S4 留用旧版恢复步骤，无法用于证明新版核准。
- `index.json`、检查点、配置、控制脚本和逐条观察留在私有目录。复核会校验原始记录摘要并重算 `waiting.csv`。表中 `attempt` 和 `rid` 为身份是否存在，空白表示该项未提供。来源树与观察版本仅能在同一会话内比较。时间为证据采样时刻，经过时间取自单调时钟。

本地工作流无需提前作业号。业务环境的提前查询、可信关联来源、时区与跨日、迟到规则、重复周期、标签及交付时限均需独立确认。恢复到较旧备份时还要先核对备份后才派生的作业，不能因为恢复树没有记录就重复提交。

## 六对定义的批量核对

不带参数只打印计划。显式使用 `--execute` 后按 W01 到 W12 串行执行，每行启动一个全新进程。然后依次用 Python/gRPC、Go/HTTP 各跑一次 EXE-002 和 EXE-003。只有 EXE-004 的 44 个作业计入本组。所有运行都需要前置条件中列出的环境。

```bash
umask 077
base=$(mktemp -d "${TMPDIR:-/tmp}/takler-forecast-XXXXXXXX")
args=(--runs-dir "$base/runs" --compat-dir "$base/legacy" --output "$base/review")
uv run --locked --group workflow python -B -m takler_test_suite.workflow.matrix
uv run --locked --group workflow python -B -m takler_test_suite.workflow.matrix --execute "${args[@]}"
uv run --locked --group workflow python -B -m takler_test_suite.workflow.matrix --verify "${args[@]}"
```

已有按相同顺序单独完成的两个原始目录时，可在新导出目录使用 `--export`。执行、导出、复算三种模式互斥。单轮异常立即停止，保留原始记录，另起目录完整执行。不能混入旧试跑或复用其他路径的通过结果。

| 文件 | 内容 |
| --- | --- |
| `workflows.csv` | 每行的构建入口、首次及最终结果、右支退出、汇合次数、产物长度、进程重叠、观察耗时、服务资源与两个摘要 |
| `workflow-jobs.csv` | 每个真实作业的授权、进程区间、独立受理、终态上报、内核回收和退出码。时刻按相对本轮 prepare 授权的毫秒表示 |
| `workflow-legacy.csv` | 两个旧案例的四条独立兼容结果 |
| `private-index.json` | 私有原始证据清单与摘要。含真实作业路径，禁止公开 |

复算时保持原运行路径及配套软件。按文件复查定义与模板、重新只读预检两份 v1 定义，逐项复核进程、收据和屏障。归一化图摘要只替换本轮工作目录，按同一 child 组合比较。业务摘要比较四步状态、观察结果、令牌、事件、进度、退出码、上报次数和产物，不要求不同服务分配相同身份和版本。只发布上述三份 CSV。
