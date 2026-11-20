# 命令行与退出码

`run.py` 是用例目录和单次运行的统一入口。除特别说明外，本页命令都从套件仓库根目录执行。`validate` 和 `list` 可直接使用系统 Python；运行用例时使用 `uv run`，或直接调用[所选待测环境](baseline.md#选择待测版本)的 Python。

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

运行器接受上述选项并不意味着所有用例都适用于每一种组合。具体依赖见[环境准备](baseline.md)和用例说明；已声明的批量组合可参考 `selections/wsl-delivery.toml`。容量用例要求 Python/gRPC。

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

场景中的预期拒绝、崩溃或异常退出由用例单独断言，不会仅因客户端返回业务错误就把整个用例判为失败。批量入口的聚合结果和退出行为见[快速开始](quickstart.md#批量运行)。
