# 命令行与退出码

`run.py` 支持用例目录查询和按编号运行。在套件的 uv 环境中也可以直接执行 `case.py`。除特别说明外，本页命令都从套件仓库根目录执行。`validate` 和 `list` 可直接使用系统 Python。要在[另一待测环境](baseline.md#选择待测版本)中运行用例，可以用该环境的 Python 调用 `run.py`。

## 全局参数

```text
run.py [--runs-dir RUNS_DIR] COMMAND ...
```

`--runs-dir` 指定私有证据根目录，必须放在子命令之前。单次运行会在该目录下创建以用例编号小写开头的独立 `RUN_DIR`，不会覆盖其他运行。

省略时，在 `takler-devel/repo/` 工作区布局中，默认根目录是 `takler-devel` 同级的 `workspace/takler-test-suite/runs`。其他布局依次使用：

1. 绝对路径形式的 `$XDG_STATE_HOME/takler-test-suite/runs`；
2. 未设置 `XDG_STATE_HOME` 或它为相对路径时，使用 `~/.local/state/takler-test-suite/runs`。

`run` 和 `inspect` 要使用相同的运行根目录：

```bash
uv run run.py --runs-dir "$HOME/.local/state/takler-test-suite/runs" run EXE-001 --profile local
```

```bash
python3 -B run.py --runs-dir "$HOME/.local/state/takler-test-suite/runs" inspect exe-001-abcd1234
```

## 校验和查找用例

### `validate`

```bash
python3 -B run.py validate
```

检查 `catalog.toml` 的字段、分类、用例编号、profile、实现状态和入口路径。成功时输出用例总数；目录无效时命令报错并以状态 `2` 退出。

### `list`

```bash
python3 -B run.py list
```

按 catalog 顺序输出制表符分隔的用例编号、实现状态、形态、可用 profile 和名称。该命令用于了解当前检出的覆盖范围，不读取历史运行结果。

### `describe`

```bash
uv run run.py describe DEF-001
```

读取用例模块 docstring，显示验证目标、通过判据和可用运行命令；有同目录 README 时还会显示其路径。查看说明不会启动服务。不可执行用例会显示其实现状态。

## 运行单个用例

```text
run.py run CASE_ID --profile {offline,local} [--client {python,go}] [--transport {grpc,http}]
```

例如：

```bash
uv run run.py run EXE-001 --profile local
```

| 参数 | 说明 |
| --- | --- |
| `CASE_ID` | catalog 中的用例编号，例如 `DEF-001`；必须支持所选 profile 且状态为 `executable` |
| `--profile offline` | 直接调用公开定义 API，不启动服务；不能同时指定 `--client` 或 `--transport` |
| `--profile local` | 创建隔离环境并启动本地服务，执行用例后清理 |
| `--client` | 选择 `python` 或 `go`，默认 `python`；仅用于 `local` |
| `--transport` | 选择 `grpc` 或 `http`，默认 `grpc`；仅用于 `local` |

Python/HTTP 示例：

```bash
uv run run.py run BAS-003 --profile local --client python --transport http
```

Go/HTTP 示例需要先设置 `SCENARIO_GO_CLIENT`；某些查询和安全用例还需要 `SCENARIO_GO_PROBE`：

```bash
uv run run.py run BAS-003 --profile local --client go --transport http
```

运行器接受上述选项并不意味着所有用例都适用于每一种组合。具体依赖见[环境准备](baseline.md)和[环境与配置参考](configuration.md)。

### 直接运行用例文件

```bash
uv run --locked python cases/definition/structure/def_001_flow_tree/case.py
uv run --locked python cases/execution/submission/exe_001_local_shell/case.py
```

直接运行会使用 catalog 中登记的 profile，生成同样的 `RUN_ID`、`RUN_DIR` 和报告。可在文件路径后传入 `--runs-dir` 或 `--help`，在线用例也支持 `--client` 和 `--transport`。需要额外依赖组或外部程序的用例仍须满足其[环境要求](baseline.md#在线用例的系统要求)。

在 IDE 中，先执行 `uv sync --locked`，再选用套件的 `.venv/bin/python` 运行当前 `case.py`。

## 客户端与传输组合

下表同时区分 CLI 行为和默认交付清单的**声明覆盖**。“未列入”表示该组合不在 `selections/wsl-delivery.toml` 中，不表示参数无效，也不表示组合已经通过或失败。

| Profile / 客户端 / 传输 | 行为与附加要求 | 默认交付清单的声明覆盖 |
| --- | --- | --- |
| `offline` / 不适用 | 直接调用公开定义 API；不启动服务，不接受客户端或传输参数 | 5 个定义和参数用例 |
| `local` / Python / gRPC | 默认本地组合；需要一个动态 gRPC 端口 | 32 个普通本地用例；`CAP-001`–`004` 也强制要求此组合，但需单独运行 |
| `local` / Python / HTTP | 需要 Takler `http` extra；同时分配内部 gRPC 端口和 HTTP 端口 | 未列入；可用单用例命令显式验证，例如 `BAS-003` |
| `local` / Go / gRPC | 需要 `SCENARIO_GO_CLIENT`；查询探针用例另需 `SCENARIO_GO_PROBE` | 未列入；运行前应明确选择用例并检查其依赖 |
| `local` / Go / HTTP | 需要 HTTP extra、Go 客户端及按需的查询探针；同时分配内部 gRPC 和 HTTP 端口 | 9 个明确列出的用例，详见[默认交付清单](batch.md#默认交付清单) |

Go 下的 `QRY-001`–`003` 和 `SEC-003` 需要查询探针。`EXE-002` 至 `EXE-004` 都需要真实 orvix，后两项还需要 takflow。`EXE-004` 的流程编号和 child 路由必须匹配，见[配置](configuration.md)。容量和监控实现直接使用 Python/gRPC 客户端，其他组合会在准备阶段记为 `environment_blocked`。

组合表描述执行范围和依赖，不是测试结果。单轮判定以 `report.json` 为准，批量判定以 `summary.json` 为准。

## 查询单次报告

```bash
python3 -B run.py inspect exe-001-abcd1234
```

`inspect` 原样输出指定 `RUN_ID` 下的 `report.json`，不会重新执行用例。编号无效、报告不存在或运行根目录不一致时以状态 `2` 退出。字段解释见[运行报告与证据](reports.md)。

## `run` 退出码

| 退出码 | 含义 | 下一步 |
| ---: | --- | --- |
| `0` | 用例断言和清理均通过 | 查看 `RESULT=passed`，按需归档报告和证据 |
| `1` | 用例失败、清理失败或缺少运行条件 | 查看报告中的 `result`、`reason`、判据和清理字段 |
| `2` | catalog、参数、用例编号或运行组合无效 | 修正命令或目录后重试；此时通常没有本轮用例报告 |
| `130` | 用户按 Ctrl+C 中断 | 查看 `interrupted` 结果及中断后的清理记录 |

场景中的预期拒绝、崩溃或异常退出由用例单独断言，不会仅因客户端返回业务错误就把整个用例判为失败。批量入口的聚合结果和退出行为见[批量运行与 Selection](batch.md#中断与退出码)。

## 双入口预报工作流

`EXE-004` 单行参数见[配置](configuration.md)。使用真实 Orvix local、配套 Go 客户端及 workflow 依赖组。无参数批次命令只预览，不启动作业。Bash 下可在套件根运行以下命令。

```bash
umask 077
base=$(mktemp -d "${TMPDIR:-/tmp}/takler-forecast-XXXXXXXX")
args=(--runs-dir "$base/runs" --compat-dir "$base/legacy" --output "$base/review")
uv run --locked --group workflow python -B -m takler_test_suite.workflow.matrix
uv run --locked --group workflow python -B -m takler_test_suite.workflow.matrix --execute "${args[@]}"
uv run --locked --group workflow python -B -m takler_test_suite.workflow.matrix --verify "${args[@]}"
```

批次按六对定义运行 12 行，独立核对每个作业的授权、外部受理、子进程和产物。两种路由的 EXE-002 与 EXE-003 另计。已有两组原始目录时，用 `--export` 指定新的导出目录。仅分享复算通过的三份 CSV，原始证据与索引留在私有目录。作业编号、身份变化和恢复暂停专项单独使用 `python -B -m takler_test_suite.workflow.waits --runs-dir "$base/waits"`，加 `--verify` 可以复核。
