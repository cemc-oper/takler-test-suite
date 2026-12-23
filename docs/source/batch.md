# 批量运行与 Selection

`reproduce.py` 按 TOML selection 展开一组自动用例，为每项保留独立报告，并在批量根目录写入 `summary.json`。它适合重复执行一组明确声明的交付场景；CLI/TUI 人工观察仍使用[操作演练](operator-exercise.md)中的独立入口。

## 先运行最小批量

仓库提供的 [`selections/local-smoke.toml`](../../selections/local-smoke.toml) 包含一次离线 `DEF-001` 和一次 Python/gRPC 的 `EXE-001`。先按[环境准备](baseline.md)满足这两个用例的要求，再从套件根目录执行：

```bash
batch_root="$HOME/.local/state/takler-test-suite/runs/local-smoke-01"
uv run --locked python -B reproduce.py \
    --selection selections/local-smoke.toml \
    --runs-dir "$batch_root" --workers 2
```

批量根目录必须尚不存在；再次运行时，把 `local-smoke-01` 换成新的目录名。不要用单用例的全局 `--runs-dir` 默认值推断批量输出位置，批量入口要求显式指定它。

完成后查看 `$batch_root/summary.json`。目录结构和字段见[运行报告与证据](reports.md#批量结果)，失败时按[批量排错](troubleshooting.md#批量排错)定位子运行。

## 命令参数

```text
reproduce.py --selection SELECTION --runs-dir NEW_DIRECTORY [--workers {1,2,3,4}]
```

| 参数 | 说明 |
| --- | --- |
| `--selection` | selection TOML 路径；省略时使用 `selections/wsl-delivery.toml` |
| `--runs-dir` | 必填；新的批量根目录，已存在时拒绝执行，绝不覆盖历史结果 |
| `--workers` | 并发子运行数，默认 `1`，可选 `1` 至 `4` |

子运行继承 `reproduce.py` 所用的 Python 解释器。使用 `uv run` 时会使用套件环境；测试另一份 Takler 构建时，应按[选择待测版本](baseline.md#选择待测版本)直接调用该环境的解释器：

```bash
"$TAKLER_PYTHON" -B reproduce.py \
    --selection selections/local-smoke.toml \
    --runs-dir /absolute/path/to/new-batch --workers 1
```

并行运行使用独立端口和证据目录，但仍共享主机 CPU、内存、磁盘和文件系统。先用 `--workers 1` 建立基线，再按机器容量增加并发；不要把容量或长时用例简单加入高并发批量。

## Selection 格式

最小结构如下：

```toml
schema_version = 1
name = "Local smoke"

[[groups]]
name = "offline"
profile = "offline"
cases = ["DEF-001"]

[[groups]]
name = "python-grpc"
profile = "local"
client = "python"
transport = "grpc"
cases = ["EXE-001", "BAS-001"]
```

| 字段 | 规则 |
| --- | --- |
| `schema_version` | 必须为 `1` |
| `name` | selection 名称，原样记入 `summary.json` 的 `selection` |
| `groups` | 一个或多个运行组，每组展开为一组子运行 |
| `groups[].name` | 组名和输出子目录名；使用字母、数字和连字符，例如 `python-grpc` |
| `groups[].profile` | `offline` 或 `local`，必须与每个用例的 catalog profile 一致 |
| `groups[].client` | `local` 可选 `python` 或 `go`；省略时由单用例入口默认使用 `python` |
| `groups[].transport` | `local` 可选 `grpc` 或 `http`；省略时默认 `grpc` |
| `groups[].cases` | catalog 中的 `executable` 用例编号数组；整个 selection 至少要展开一项 |

`offline` 组不能设置 `client` 或 `transport`。同一 `(group, case_id)` 不能重复；同一用例可以放入不同组，以不同客户端或传输执行。具体组合是否已有声明覆盖，应查看[客户端与传输组合](cli.md#客户端与传输组合)，不要仅凭参数可以解析就认定用例组合已验证。

## 默认交付清单

[`selections/wsl-delivery.toml`](../../selections/wsl-delivery.toml) 展开 46 次自动运行：

| 组 | 组合 | 运行数 | 范围 |
| --- | --- | ---: | --- |
| `offline` | 公开定义 API | 5 | `DEF-001`–`003`、`PAR-001`–`002` |
| `python-grpc` | Python/gRPC | 32 | 服务、部署、执行、调度、控制、查询、安全和恢复用例 |
| `go-http` | Go/HTTP | 9 | `BAS-003`、`DPL-003`、`DEP-001`、`RES-002`、`QRY-003`、`SEC-002`、`SEC-004`、`RCV-001`、`EXE-003` |

默认清单不包含 `CAP-001`–`004`，也不代替人工 TUI 观察。容量用例按[容量与多窗口监控](capacity.md)单独执行。

运行完整默认清单前，需要准备 Go 客户端和查询探针、真实 orvix、takflow，以及各安全和恢复用例的系统能力：

```bash
uv sync --locked --group workflow
export TAKLER_PYTHON="$PWD/.venv/bin/python"
```

随后在 Takler 客户端检出中构建 Go 工具，并设置[外部组件路径](configuration.md#外部组件路径)。准备完成后执行：

```bash
batch_root="$HOME/.local/state/takler-test-suite/runs/wsl-delivery-01"
"$TAKLER_PYTHON" -B reproduce.py \
    --selection selections/wsl-delivery.toml \
    --runs-dir "$batch_root" --workers 1
```

这里选择 `--workers 1` 是为了先降低共享主机负载，并不改变执行计划。

## 中断与退出码

Ctrl+C 会将中断通知给本批仍在执行的子进程，让它们进入各自收尾；尚未启动的项记录为 `not_run`。入口等待已经启动的子运行结束后写出汇总，因此中断后仍应检查每项清理状态。

| 退出码 | 含义 |
| ---: | --- |
| `0` | 所有计划项都存在报告，`result` 均为 `passed`，且子进程退出码均为 `0` |
| `1` | 至少一项失败、环境阻塞、缺少报告或未完成；部分未捕获的输入读取异常也会以非零状态结束 |
| `2` | 命令参数、catalog 或 selection 的显式校验失败，或批量根目录已存在 |
| `130` | 用户中断批量入口；总体结果为 `interrupted` |

即使命令非零退出，也应先读取 `summary.json` 和各项报告，不要直接删除批量目录。

## S5 交付复查

S6 沿用这两组选择和双重判定。使用同一套已安装入口和同一工作目录。准备上面的 Go、查询探针、orvix 和 takflow 后，先固定程序和输入摘要。预检覆盖 EXE-003、DEP-001、TIM-001、TIM-002、RCV-004 五项的 Python/gRPC，另用 Go/HTTP 复查前两项。完整批次保持原 5、32、9 分组。按顺序运行，等每一步退出后再运行下一步。

```bash
umask 077
proof=$(mktemp -d)
py="$PWD/.venv/bin/python"
"$py" -B -m takler_test_suite.recovery.delivery freeze "$proof/release.json"
"$py" -B reproduce.py --workers 1 --runs-dir "$proof/pre" \
    --selection selections/s5-delivery-precheck.toml
"$py" -B reproduce.py --workers 1 --runs-dir "$proof/wsl" \
    --selection selections/wsl-delivery.toml
"$py" -B -m takler_test_suite.recovery.delivery review \
    "$proof/pre" "$proof/wsl" "$proof/release.json" "$proof/tables"
```

- 查看 `runs.csv` 的 `verdict` 列和 `exit` 列了解实际子进程结果。`legacy` 保留旧版轮询并发上界的独立判断。`polling_upper` 取启动时间刻度至轮询观测退出的区间。`kernel_upper` 还使用相同 PID 与启动刻度的 pidfd 退出证明。如果旧判不通过，即使第二组证据表明前序已退出，复核命令仍返回 1。
- `handoffs.csv` 逐项列出串行交接关系，两批各 28 条。间隔为后一个脚本的启动下界减去前一个脚本的退出上界，单位纳秒。负数表示两个保守区间交叠，不能据此认定实际并发。脚本身份、前后关系和服务退出必须分别有证据。
- 进程顺序按 `CLOCK_BOOTTIME` 复核。`utc_timing` 标为 `inconclusive` 时，不能用 UTC 时间差推断耗时。`clock_flags` 记录时钟跳变、倒退和采样缺口。无受控作业的运行不填这组字段。
- RCV-002 的备份应与核准后发布的快照一致。复核还要比对私有备份的摘要和保存时间、回退来源及场景汇总时间。
- 复核拒绝混批、目录替换、程序或输入改变、清理或退出证据不全。若发现原始失败，保留整批、原始命令和两种判据，另行调查。只有同一批 46 次均通过且证据完整时才能声称该选择通过。程序路径、凭据和进程原件只在私有目录保留。

整批转移到其他磁盘时保留 `pre`、`wsl` 目录名和所有子目录，先按外部文件清单核实完整性。用原安装和原套件复核。`--original-parent` 指向执行时两个批次共用的绝对父目录，只用于比对历史命令参数。检查器仍从归档读取所有证据，并核对原选择、批次名、分组、运行编号与实际程序。

```bash
"$py" -B -m takler_test_suite.recovery.delivery review \
    "$archive/pre" "$archive/wsl" "$archive/release.json" "$archive/recheck" \
    --original-parent "$proof"
```

## S6 安装与场景证据复核

从套件根目录执行 `review_release.py`。该入口复核已有场景记录，并启动独立的安装核查进程。需要使用运行时的两个安装环境、同一份套件源码及原安装路径，按 RCV-007 的 S5/S6 组合配置 `SCENARIO_S5_DIR`、`SCENARIO_S6_MEDIA`、`SCENARIO_S6_CHECKOUT` 和 `SCENARIO_GO_CLIENT`、`SCENARIO_GO_PROBE`、`SCENARIO_GO_MONITOR`。`SCENARIO_ORVIX_BIN` 指向实测的本地执行器。核查使用独立信任的服务仓库，执行程序只由当前操作环境选择。

`PRIVATE` 指向私有归档根，包含 `runs/` 及存放独立记录的目录。`INDEX` 指向该批次的私有 JSON 索引。`EXPECTED_INDEX_SHA256` 取自另行保留的交付记录。先用独立摘要核实索引，避免拿到错误批次后再从该批次生成信任依据。

```bash
umask 077
py="$S6_DIR/env/bin/python"
"$py" -IB review_release.py "$PRIVATE" "$INDEX" --sha256 "$EXPECTED_INDEX_SHA256"
```

| 索引字段 | 格式 1 的内容 |
| --- | --- |
| `versions`、`suite` | 服务提交 `commit`、成本候选 `measured`、对照 `rollback`、`go`、`takflow` 与 `suite_base`。`suite` 记录本次复验的套件提交及带有 Git 提交标识的 tar 源码归档 |
| `targets` | 每个解释器次版本对应 `measured` 候选清单、`S5` 三包退回安装记录及 `S6` 两包交付安装记录 |
| `inventories` | 各个归档清单的文件记录。每份清单按批次名和相对文件名列出 SHA-256。符号链接记录 `link ` 加原目标文本 |
| `monitoring`、`handoffs`、`workflows` | QRY-002、QRY-003、WIRE 各自的批次路径，两个独立的 RCV-007 目录，工作流 `forecast` 与等待记录 `waits` 的目录 |
| `previous`、`recovery` | 旧端命令摘要的文件记录。两轮 `a`、`b` 各有 `old`、`new` 两套目录，含 `recovery`、`guard`、`cancellation` 和 `interruptions` |
| `wsl` | 两轮分别给出 `pre`、`formal`、命令中的 `original_parent`、冻结文件记录 `inputs` 及原联合复核退出码 `exit` |

文件记录含 `file` 和 `sha256`，文件路径相对于 `PRIVATE`。场景目录相对于 `PRIVATE/runs`。归档只读核查会比对所有文件、已安装程序、真实客户端、动态库与原始运行编号。EXE-004 还核对安装版 takflow、两项原生接口、子命令和服务就绪前实际加载的库。作业收据另含原始绝对路径，逐任务复核需临时还原到原运行位置。性能和短窗仍使用各自的独立复核器。

- 退出 0 表示索引中的这些比较均满足判据。仍需单独查验性能、平台适用性及目标环境条件。
- 退出 1 同时输出 JSON，表示证据可读取且至少有一轮比较未通过。检查 `recovery` 和 `wsl` 的分轮结果。旧轮询失败继续保留，后一轮不能抵消前一轮。
- 退出 2 表示输入、构建或独立证据未通过核查。任何异常退出或缺少完整结果都不能作为通过依据。
