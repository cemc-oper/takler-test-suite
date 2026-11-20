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
