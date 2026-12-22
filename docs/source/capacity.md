# 容量与多窗口监控

容量用例使用真实 Takler 服务、Python 客户端、gRPC 和 Linux 本地 Shell。先按[环境准备](baseline.md)放置两个仓库，再在套件仓库根目录执行以下命令。容量用例不在[默认批量清单](batch.md#默认交付清单)中，应单独运行并控制同机负载。

```bash
runs_dir="$HOME/.local/state/takler-test-suite/runs/capacity"
uv run run.py --runs-dir "$runs_dir" run CAP-001 --profile local
uv run run.py --runs-dir "$runs_dir" run CAP-002 --profile local
uv run run.py --runs-dir "$runs_dir" run CAP-003 --profile local
```

## CAP-001 至 CAP-003

| 用例 | 默认负载与判定 |
| --- | --- |
| CAP-001 | 逐级加载 1,000、10,000 和 100,000 个叶任务。检查摘要、五组完整字段及宽字段分块的完整性。服务保持暂停，业务作业数为零 |
| CAP-002 | 1,000 个背景任务，4 个本地 Shell 作业并发，两位独立读者持续查询摘要和完整视图。默认负载为 120 秒 |
| CAP-003 | 连续混合负载至少 7,200 秒，包含慢读者取消。负载结束后观察 135 秒，检查内存、文件描述符、线程和资源回收 |

默认参数见 [`assets/capacity.toml`](../../assets/capacity.toml)。用 `SCENARIO_CAPACITY_CONFIG` 指向另一份完整 TOML，可调整负载或运行时间；变量口径见[环境与配置参考](configuration.md#容量与监控配置)。运行器保存所用配置和 SHA256。修改负载后按实际配置解读结果。

默认 checkpoint 每 20 秒保存，资源每秒采样一次。单次查询 RPC 上限为 60 秒，完整读取的总上限为 300 秒。自有进程 RSS 或证据超过 8 GiB、可用内存低于 2 GiB，或自有进程超过 128 个时，运行器报告失败并收尾。精确阈值以本轮配置为准。

## CAP-004 独立监控窗口

CAP-004 需要 Takler 的 TUI extra 和提供 pidfd API 的 `/usr/bin/python3`。默认使用 34 节点小树、1 个真实 Shell 作业、1 个真实 Textual TUI 和 3 个无界面读者。每个窗口有独立连接和凭据。用例检查首开、同步与错峰刷新、详情、预期的越权拒绝以及从旧水位重连，并在周期保存后验证恢复。需要在真实终端手动操作和观察 TUI 时，使用独立的[CLI/TUI 操作演练](operator-exercise.md)，不要把人工观察当作 CAP-004 的自动判据。

```bash
SCENARIO_MONITOR_CONFIG="$PWD/assets/monitoring.toml" \
    uv run run.py --runs-dir "$HOME/.local/state/takler-test-suite/runs/monitor" \
    run CAP-004 --profile local
```

`SCENARIO_MONITOR_CONFIG` 选择整份 TOML。复制相近配置后可用 `windows` 设置读者数，用 `job_concurrency` 设置实际作业并发。`headless_mode = "thread"`（默认）在运行器的不同线程中执行无界面读者，`"process"` 为每个读者创建独立进程。第一窗始终运行真实 TUI。

| 配置 | 默认场景 |
| --- | --- |
| [`monitoring.toml`](../../assets/monitoring.toml) | 34 节点，4 窗，1 个作业 |
| [`monitoring-small-ten-thread.toml`](../../assets/monitoring-small-ten-thread.toml) | 34 节点，10 窗，9 个无界面读者采用线程 |
| [`monitoring-small-ten-process.toml`](../../assets/monitoring-small-ten-process.toml) | 34 节点，10 窗，各读者使用独立进程 |
| [`monitoring-operations.toml`](../../assets/monitoring-operations.toml) | 模拟四个业务时次，9,959 节点，4 窗，4 个作业 |
| [`monitoring-100k.toml`](../../assets/monitoring-100k.toml) | 100,000 个叶任务、104,728 节点，4 窗，4 个作业 |

启动前至少需要 4 GiB 可用内存和 20 GiB 证据盘余量。运行中检查可用内存、磁盘余量、swap 增量和自有进程 RSS。共享文件系统上的 child CLI 和控制文件等待可按[控制超时](control-timeouts.md)设置。

### 专项测量

- **保存期间首开。** 设置 `checkpoint_cold_open = true` 和 `headless_mode = "process"`。运行器在周期保存临时文件出现后放行新窗口，并在 `checkpoint-cold-open.json` 中记录每窗是否完整落入保存区间及是否在 5 秒内读完摘要。
- **保存期间同步刷新。** 设置 `poll_cycles = 0` 和 `checkpoint_sync_waves = 3`。每个同步波次使用独立的保存周期，记录在 `checkpoint-sync.json`。成功要求每个窗口读到新标记，并且该次增量读取的所有 RPC 都落在观测到的写入区间内。该配置可以与保存期间首开一起运行。
- **慢读与租约过期。** 在业务树配置中使用 `headless_mode = "thread"`、`poll_cycles = 0` 和 `checkpoint_sync_waves = 0`，按需启用 `slow_reader` 和 `scope_rebuild`。慢读观察其他窗口在一窗等待下一页时能否继续推进。范围重建需要根和每个业务时次各有一个读者，默认四个时次至少需要 5 窗。结果见 `slow-reader.json` 和 `scope-rebuild/`。

## 查看容量证据

| 证据 | 用途 |
| --- | --- |
| `*.queries.jsonl`、`*.rpc.jsonl` | 用户读取耗时与各次 RPC 的耗时、状态及回复 JSON 字节数 |
| `windows.jsonl`、`monitor-summary.json` | CAP-004 的逐窗结果、计划时刻、数据就绪时刻、TUI 首屏和波次汇总 |
| `cold-inventory.json`、`events.jsonl` | CAP-004 首开后的节点清点、读者 PID 及连接归属 |
| `child-receipts.jsonl`、`checkpoint-events.jsonl` | 实际上报与周期保存的外部文件事件 |
| `resources.jsonl`、`host-resources.jsonl` | 运行进程和主机的资源样本 |
| `report.json`、`process-intervals.json` | 用例结果、作业退出和服务清理 |

checkpoint 的文件创建和重命名事件给出从外部观测到的写入区间。测量时区分摘要可用、根详情可用和 TUI 首屏。共享主机上的响应时间受同机负载影响，RSS 汇总也可能重复计算共享页。通用报告字段见[运行报告与证据](reports.md)，归档前按[排错与清理](troubleshooting.md)检查本轮运行证据。

## 安装版测量

CAP-005 至 CAP-008 也可使用配套主包和统一 Core 的隔离安装。先独立核实整套制品及目标 ABI，再将 `SCENARIO_TAKLER_MANIFEST` 设为对应的 `manifest.json` 绝对路径，将 `SCENARIO_TAKLER_MANIFEST_SHA256` 设为预先固定的摘要。两个变量须同时设置。用该安装的解释器直接运行套件，避免环境同步改变被测包。套件先校验清单及实装文件，再记录提交、清单摘要、库摘要与进程证据。包内多余文件、错误版本、路径遮蔽或残留独立扩展都会使检查失败。两项均未设置时沿用源码仓库的检查。

普通摘要计量独立于容量窗口。用 `takler_test_suite.harness.benchmark_install` 核对 9 个环境。`PATHS` 是角色到独立 Python 可执行文件绝对路径的 JSON 映射。S5 使用 `s5-pure`、`s5-standalone`、`s5-core` 和 `s5-full`。S6 使用 `s6-pure`、`s6-combined` 和 `s6-standalone`，最后一组使用旧接收器。`s5-server` 和 `s6-server` 均为带套件、主包与配套 Core 的服务环境。`OLD` 和 `NEW` 分别为可信清单的路径，`TOOLS` 是服务仓库下的 `native/tools/reference`。保留独立运行目录及失败记录。

```bash
"$PYTHON" -IB -m takler_test_suite.harness.benchmark_install \
    "$PATHS" "$OLD" "$NEW" "$TOOLS/summary.py" > "$PRIVATE/installs.json"
"$PYTHON" -IB -m takler_test_suite.harness.process_comparison \
    "$PRIVATE/jobs" grpc "$TOOLS/process_cost.py"
```

短作业分别用两套服务解释器和两种传输运行。记录启动至可用、首次状态查询、三个成功上报以及一个错误尝试的拒绝，按进程号、作业身份、独立退出观察和实际状态变化复核。私有产物包含路径和凭据，只导出汇总。

### 离线复算安装版测量

`benchmark_review` 读取 S6 固定的两种树形、两种传输、首次与复用记录，不启动服务。归档后从套件仓库根目录执行。`PRIVATE` 指向私有批次的根目录，`TABLES` 指向脱敏 CSV，`PIN` 来自独立保管的复核清单摘要。

```bash
"$PYTHON" -IB -m takler_test_suite.harness.benchmark_review \
    --reference "$PRIVATE/records/656/reference.json" --digest "$PIN" \
    --bounds "$PRIVATE/records/653c-wave.json" \
    --runs-dir "$PRIVATE/runs" --tables "$TABLES"
```

复核清单的 `control`、`candidate`、`go`、`bounds` 分别固定两份发行清单、Go 程序和同版界限的 SHA-256。对九组安装记录逐一去掉 `probe.pid`，用 `json.dumps(records, sort_keys=True).encode()` 计算 SHA-256，写入 `installed`。`batches` 的键为 `query-control`、`process-control`、`query-measure`、`process-measure` 和 `query-repeat`。每项保留 `name` 子目录及原始 `frozen.json` 的 `sha256`。这些值必须与批前保存的安装记录、计划和归档清单核对。先验证原始文件清单，不用待核对的结果表生成可信摘要。

复核器检查实际加载、页字节与顺序、会话和构建、命令输出、就绪、作业收据、采样及清理。第零轮只作预热。四轮同版差值的绝对值最大值是本机波动界限。正式差值中位数须越过界限，且至少三对同向才能确认增减。主批中开销升高的查询另取反向补测，保留原判。本次补测选择只适用于这批已固定的查询组合。中断批、诊断计时、完整监控均单列。命令成功表示证据和已公布统计可以复算，仍须按每个指标的判定解读收益与风险。

## CAP-005 合成窗口回放

默认使用 12 叶小树，具体选项见[场景参考](_generated/cases/cap-005.md)。以下命令依次校验输入、执行小树回放和预览基线计划。

```bash
PYTHONPATH=src python3 -B -m takler_test_suite.replay.samples
SCENARIO_REPLAY_WINDOW=smoke uv run --locked python -B run.py run CAP-005 --profile local
uv run --locked python -B -m takler_test_suite.replay.baseline
```

**下列命令只在确认可运行十万树和长测后使用。** 每个日志级别按固定顺序串行运行 7 个配置，先预热，再测 3 轮，共 28 个原速窗口。每轮新起进程，根目录必须是源码外的新私有目录。用 `--window post-flash` 限定重排对照，或用 `--window post-busy` 限定保存对照。

先测默认的标准库日志。另测 Loguru 时使用独立的虚拟环境。`uv run` 可以保留先前安装的可选包，只切换 `--level` 无法确定实际日志后端。下面四个批次合计 64 个窗口，最后两批只重复单目标 Force 专项。按本机实际共载情况设置 `SCENARIO_REPLAY_BACKGROUND`。

```bash
umask 077
root="$(mktemp -d)"
export UV_PROJECT_ENVIRONMENT="$root/stdlib-venv"
uv run --locked python -B -m takler_test_suite.replay.baseline --level INFO --execute --runs-dir "$root/info"
uv run --locked python -B -m takler_test_suite.replay.baseline --level WARNING --execute --runs-dir "$root/warning"
export UV_PROJECT_ENVIRONMENT="$root/loguru-venv"
uv run --locked --group replay-log python -B -m takler_test_suite.replay.baseline --window eps-force --level INFO --execute --runs-dir "$root/loguru-force-info"
uv run --locked --group replay-log python -B -m takler_test_suite.replay.baseline --window eps-force --level WARNING --execute --runs-dir "$root/loguru-force-warning"
unset UV_PROJECT_ENVIRONMENT
```

逐批检查 `plan.json` 和 `summary.json`。对照试验先比对机器、版本、锁文件、原生绑定、样本校验值及日志后端。核对预热和计量的次序、`complete` 与每轮清理结果。配对仅统计同轮实测结果，保存组至少需要三个有实际交集的计量窗口。

任何一轮业务失败、性能无法验证或实际保存交集不足都会使批次返回非零。业务失败的批次仍可能跑完计划。清理失败或环境漂移会中止批次。行为正确但响应超标的轮次保留 `missed`，需要单独检查[报告中的性能判据](reports.md#cap-005-回放报告)。


### 分离单任务处理耗时与原速响应

出现单目标停顿时，可以用配套 Takler 源码中的 `scripts/control_scope.py` 复核命令处理器。下面从套件根目录使用与回放相同的解释器。`root` 指向已建好两个环境的私有目录。每次启动独立进程，记录日志并将 JSON 单独保存。先用小树验证计数。

```bash
umask 077
out="$(mktemp -d "$root/controls-XXXXXXXX")"
for backend in stdlib loguru
do
    for level in INFO WARNING
    do
        prefix="$out/$backend-$level"
        "$root/$backend-venv/bin/python" -B ../takler/scripts/control_scope.py --leaves 1000 --level "$level" > "$prefix.json" 2> "$prefix.log"
    done
done
```

- 先核对 `backend`、`level`、`clock` 和实际日志。`counts` 来自独立的一轮调用统计。观察器在计时前撤销，`samples` 的第 0 轮预热，后续各轮保留原值。`elapsed_ms` 计至处理完成，`ready_ms` 计至事先就绪的回调获得执行。两者均不含网络往返。
- `--layout fixed` 只扩展背景分支。`first` 与 `last` 保持相同树宽，将目标组移到首尾。对照 `snapshots`、`binding_calls`、`captures`、`paths`、`index_reused` 和 `copied_shards`，区分同级查找、版本发布和整树复制。已有参数同值写入也可能发布新版本。
- `--fallback` 安装会改动非目标分组的 Python 钩子。目标值重复时仍应看到分组修改和 `applied`，此时完整快照属于兼容行为。此选项仅供诊断。
- 确认可用资源后，才将 `--leaves` 依次改为 10000 和 100000 串行放大。大树上完整快照可能每次耗时数秒，带调用统计的首轮更久。测量结束后，另起干净进程按上文运行 CAP-005。服务响应依据每轮从计划时刻到回执的总耗时判定。

## CAP-006 真实调度

[场景参考](_generated/cases/cap-006.md)列出全部窗口及故障清单。CAP-006 从可运行条件生效计到服务真正授权。CAP-005 的直接投放继续独立测服务处理能力。两组分别验收。[本机调度实测](schedule-results.md)记录了十万叶矩阵、服务负载、溢出与极限保护的结果。

使用 Linux、回环 gRPC、标准库 INFO 和配套的原生绑定。在套件根目录运行。以下命令运行一次 12 叶 smoke，再打印矩阵，不启动大树。

```bash
umask 077
root="$(mktemp -d)"
SCENARIO_SCHEDULE_WINDOW=smoke uv run --locked python -B run.py --runs-dir "$root/small" run CAP-006 --profile local
uv run --locked python -B -m takler_test_suite.schedule.batch
```

下面的批次各窗口使用 106,300 个叶、6,342 个祖先和 1 个虚拟根，另需数 GiB 内存及私有磁盘。填写实际共载说明，保留每轮原始记录。整批先对 16 个配置分别预热，再依次测 3 轮。每轮使用独立的驱动、服务和证据目录，串行运行。混合组另起独立 Ping 客户端进程。故障组退出后另起进程，从原私有检查点恢复并验证暂停。

```bash
export SCENARIO_REPLAY_BACKGROUND="shared workstation, other activity unknown"
uv run --locked python -B -m takler_test_suite.schedule.batch --execute --runs-dir "$root/candidate"
uv run --locked python -B -m takler_test_suite.schedule.export --runs-dir "$root/candidate" --output "$root/tables"
```

可加 `--window chain` 只测该配置的预热和三轮。单独指定 `--window smoke`、`--window burst-16-overflow` 或 `--window burst-14040-slow` 时只运行一次。极限组在 14,040 个任务同时就绪时使用相同的模拟执行器和生产命令上限。这些单独批次均不能代替完整矩阵。

每次选择新的目录。版本、后端或输入发生变化时停止，无法核实清理时先排查进程。非零退出保留实际记录和首项差异。重跑使用独立目录，注明原因。详见[逐轮核对与脱敏导出](reports.md#cap-006-逐轮核对)。

### 故障窗口的主备复验

先核查上面的完整批次。以下命令从第 0 至第 3 轮各选一个实际故障窗口。原始窗口只写了一份私有检查点。`rotate` 只在隔离副本上做下一次保存，将原文件变成备份。再由三个独立进程分别恢复新主文件、仅原备份和坏主文件加原备份。候选目录保持只读，导出结果不含作业凭据。相同的 17 个身份在每种来源下分别核对，不能相加当成不同作业。

```bash
set -eu
umask 077
py="$PWD/.venv/bin/python"
module=takler_test_suite.recovery.capacity
mkdir "$root/pairs"
for round in 0 1 2 3
do
    index=$((16 * round + 15))
    set -- "$root/candidate/$index-faults"/cap-006-*
    test "$#" -eq 1 && test -d "$1" || exit 1
    for action in rotate primary backup corrupt
    do
        "$py" -B -m "$module" "$action" "$1" "$root/pairs/$round"
    done
done
"$py" -B -m "$module" review "$root/candidate" "$root/pairs" --output "$root/holders.csv"
```

复核拒绝受理凭据、尝试或定义代次不符的样本。保留一份受理未知和另外 16 份在途记录，核对原报告、冒用身份和重复完成的结果。最后才处理受理未知的作业，验证它持有的名额只归还一次。在检查中一直保持恢复暂停。

### 复核安装版的两组完整矩阵

保留 CAP-005 的四个批次，按 `full-info`、`full-warning`、`full-loguru-info`、`full-loguru-warning` 存到同一私有目录。前两项使用标准库全矩阵，后两项分别用 Loguru 运行 `eps-force`。CAP-006 使用完整的 `candidate` 目录和独立的 `pairs` 读回结果。运行以下命令只读本次的原始记录与已核验的 wheel。使用包含复核器的套件解释器。`SUITE_COMMIT` 和 `SUITE_LOCK_SHA256` 取测量前记录的干净套件提交号及其 `uv.lock` 摘要，不能从待检批次自行推定。

```bash
umask 077
"$REVIEW_PYTHON" -IB -m takler_test_suite.harness.installed_windows \
    --manifest "$SCENARIO_TAKLER_MANIFEST" --checksum "$SCENARIO_TAKLER_MANIFEST_SHA256" \
    --suite "$SUITE_COMMIT" --lock "$SUITE_LOCK_SHA256" \
    --replay "$root/replay" --schedule "$root/candidate" --pairs "$root/pairs" \
    > "$root/installed-windows.json"
```

复核器重算原始通道、独立 Ping、保存重叠、调度和在途身份，核对每窗实际监听进程、加载的库、启动次序和退出信号。每组各保留 16 个预热和 48 个正式结果。命令仅在两组均达标时退出 0。若证据不完整，保留错误和原始目录，停止汇总。就绪前崩溃、补测与不完整批次单列，不能从其他批次补足分母。

### 控制期间的回报与查询

正常矩阵按固定顺序在控制返回后再上报。以下附加实验独立启动同一十万叶故障图，模拟外部提交方，使用真实回环 gRPC，和完整监控的读者可见时间分开报告。每轮需数 GiB 内存。只在资源充足时串行运行，每次指定新目录。命令不带 `--execute` 时仅读取记录。

```bash
umask 077
py="$PWD/.venv/bin/python"
for round in 0 1 2 3
do
    "$py" -B -m takler_test_suite.recovery.control_window "$root/control-$round" --execute
    "$py" -B -m takler_test_suite.recovery.control_window "$root/control-$round"
done
```

- 令 16 个 Shell 提交命令保持运行，另两个排队。重排排队任务时，为已受理的另一项作业发 Init。替换另一 Flow 时为原作业发 Complete。两次都在控制发出约 250 ms 后并发发送回报和点查询，逐次检查发出时刻确实早于控制回复。
- `control_ms`、`report_ms`、`read_ms` 分别从发出计至收到回复。`read_phase` 区分交叠查询读到控制前、重排已清空旧尝试且尚未再次提交、控制后这三种完整状态。重排后等待第 19 项进入提交队列，再对照新尝试和实际受理身份。操作前后分别读目标和回报作业。`report_visible_ms` 和 `target_visible_ms` 从各自请求发出计至再次读到相应状态，提供可见时间上界。单位均为毫秒，按 `CLOCK_MONOTONIC_RAW` 计时。
- 核查旧尝试拒绝、实际替代尝试、任务终态及提交方清理。预热与正式轮分开，附加窗口不补进原矩阵，普通叶重排沿用 CAP-005 单独统计。

### 核对投放时间与构建

CAP-005 至 CAP-008 按 `CLOCK_MONOTONIC_RAW` 指定绝对投放时刻。事件循环的时钟可能走快或走慢。剩余时间超过 5 ms 时先睡剩余时间的 80%，醒后重新读取原始时钟。最后一段仍检查是否提前醒来，过期请求让出事件循环后立即继续。原时间表和门限保持不变。记录实际发出及回复时间，投放未落入指定突发区间仍按证据不足处理。按本地分钟触发的用例另按墙钟复核。

CAP-007 的 `takler_test_suite.full_monitor.batch` 和 CAP-008 的 `takler_test_suite.checkpoints.batch` 默认要求干净的服务与套件检出。若需在套件提交前固定测试版本，先暂存完整改动并单独保存 `git write-tree` 输出。在创建批次或配对复测的 `--execute` 命令中附加 `--suite-tree "$tree"`，其中 `tree` 为保存的 40 位 Git 树标识。未暂存改动、未跟踪文件或树标识变化都会中止执行。服务仍须干净。清单保留套件父提交、实际修改状态和树标识，每窗前后复核。续跑使用原清单，离线核对不接受新树标识。提交后用 `git rev-parse 'HEAD^{tree}'` 核对。

## CAP-007 完整监控

[场景参考](_generated/cases/cap-007.md)说明独立读者和同版本核对。默认小树验证一次 Meter 更新。大树必须显式选择。运行目录应在仓库外且仅本人可读。

```bash
umask 077
root=$(mktemp -d)
uv run --locked python -B run.py --runs-dir "$root/small" run CAP-007 --profile local
SCENARIO_FULL_MONITOR=large uv run --locked python -B run.py --runs-dir "$root/large" run CAP-007 --profile local
```

[并发试验记录](monitor-admission.md)给出旧历史失效时首读、确认、受理与继续追赶的逐轮结果。

[正式监控矩阵](monitor-matrix.md)说明产品客户端的 96 窗预览、执行、独立复算、配对复测和脱敏导出。

### 安装版完整监控与默认检查点复核

在 Linux 上为 CAP-007 和 [CAP-008](checkpoint-results.md) 使用同一套已核验的主包、Core 和 Go 监控程序。首读、追赶和稳态均来自完整 Monitor 会话，不能当作普通摘要的解码调用。按前面的方法设置制品清单和摘要。在干净的测量环境用下列命令冻结输入。`RUNS` 是存放活跃测量的现有父目录，`PRIVATE` 是独立的私有记录目录。把输出的 SHA-256 另存为可信的 `REFERENCE_SHA256`。

```bash
umask 077
"$PYTHON" -IB -c 'import json,sys
from pathlib import Path
from takler_test_suite.harness.installed_monitor import reference
print(json.dumps(reference(Path(sys.argv[1])),sort_keys=True))' "$RUNS" > "$PRIVATE/reference.json"
sha256sum "$PRIVATE/reference.json"
```

为每个新批次选择新目录 `BATCH`。在独立终端先启动外部采样，记录文件必须建在批次外。采样只跟踪该批资源日志中出现的 PID 和启动时刻。原始参数和环境变量不会写入记录。

```bash
"$REVIEW_PYTHON" -IB -m takler_test_suite.harness.installed_readers \
    --runs-dir "$BATCH" --go "$SCENARIO_GO_MONITOR" \
    --output "$PRIVATE/$NAME-clients.jsonl" --stop "$PRIVATE/$NAME.exit"
```

测量终端按原计划串行执行。分别用 `takler_test_suite.full_monitor.batch` 和 `takler_test_suite.checkpoints.batch` 的 `--execute --runs-dir "$BATCH"`，将进程退出码写入对应的 `$PRIVATE/$NAME.exit` 供采样结束。复核时使用包含复核器的解释器。以下以 CAP-007 为例。

```bash
"$REVIEW_PYTHON" -IB -m takler_test_suite.harness.installed_monitor \
    --manifest "$SCENARIO_TAKLER_MANIFEST" --reference "$PRIVATE/reference.json" \
    --digest "$REFERENCE_SHA256" --monitor "$BATCH" --clients "$PRIVATE/$NAME-clients.jsonl" \
    > "$PRIVATE/$NAME-review.json"
```

CAP-008 将 `--monitor` 改为 `--checkpoints`。若正式投放期 `[0, 60000)` 毫秒内有墙钟以外的压力标记，按原轮次复测整个受影响区块一次。稳定组和冷启动组分别选 `--repeat ROUND P04` 与 `--repeat ROUND P08`，都要带 `--repeat-from "$BATCH"`。每个复测也独立采样。离线复核命令逐个附加 `--repeat 重测目录 重测客户端记录`。复核器验证主批指纹和复测归属，另列复测结果。

复核器沿用原门限和原始视图对账，交叉检查每个客户端的程序、进程、时间和资源。一次进程观察只能说明该时刻的加载情况。另行核对默认完整校验、窗内保存形成的备份和停机主文件，逐份确认独立恢复仍暂停。先在原文件系统复算，再按文件摘要核对归档。跨文件系统后 inode 会变化，归档副本无法替代写入时的 inode 证据。输出中的 `passed` 仅反映主批性能是否全部达标。证据缺失或行为失败时命令报错，不给出通过结论。
