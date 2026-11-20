# 快速开始

本页提供两条完整路径：先运行不启动服务的离线用例 `DEF-001`，再运行使用本地服务和真实 Shell 作业的 `EXE-001`。所有命令都从 `takler-test-suite` 仓库根目录执行。

## 准备环境

按[环境准备](baseline.md)安装 Python 3.11 或更新版本和 uv，并将 `takler` 与 `takler-test-suite` 两个仓库放在同一父目录下。首次执行 `uv run` 会自动创建套件的 `.venv`，安装默认的 `scenarios` 依赖组，并以可编辑方式安装相邻的 Takler 源码。

在线路径还需要隔离的 Linux 或 WSL 环境、`ss` 命令，以及所选 Python 环境中的 `takler-server` 和 `takler-client-py`。详细检查方法见[在线用例的系统要求](baseline.md#在线用例的系统要求)。

先校验用例目录：

```bash
python3 -B run.py validate
```

成功时输出 `Catalog valid: 41 cases`。如果用例数量随检出版本变化，以实际输出为准。

## 路径一：运行离线用例 DEF-001

`DEF-001` 直接调用 Takler 的公开定义 API，构建两个包含嵌套容器、任务、事件和资源限制的流程。它不启动服务，也不执行 Shell 作业。

先阅读验证目标和通过判据：

```bash
uv run run.py describe DEF-001
```

再运行用例：

```bash
uv run run.py run DEF-001 --profile offline
```

成功时输出类似：

```text
RUN_ID=def-001-abcd1234
RUN_DIR=/absolute/path/to/runs/def-001-abcd1234
RESULT=passed
```

实际后缀和目录由本轮运行生成。三个字段的含义是：

- `RUN_ID`：本轮运行的唯一编号，也是运行目录的名称。
- `RUN_DIR`：保存报告、日志和用例证据的绝对路径。
- `RESULT`：最终判定；`passed` 表示用例断言和需要的清理均通过。

将下面示例编号替换为实际 `RUN_ID`，查看完整 JSON 报告：

```bash
python3 -B run.py inspect def-001-abcd1234
```

`DEF-001` 的 `checks` 记录节点路径与类型、事件、资源限制和流程尚未开始等判据。字段说明见[运行报告与证据](reports.md)。

## 路径二：运行在线用例 EXE-001

确认上述在线系统要求后执行：

```bash
uv run run.py run EXE-001 --profile local
```

运行器会创建独立的 `HOME` 和 `connect.yaml`，选择动态端口并启动本地 Takler 服务。用例部署并开始 `/test/t1`，执行一次真实 Shell 作业，核对公开快照、child 回报、作业输出和最终 checkpoint，最后停止本次启动的服务。

成功时同样打印 `RUN_ID`、`RUN_DIR` 和 `RESULT=passed`。将示例编号替换为实际编号查看报告：

```bash
python3 -B run.py inspect exe-001-abcd1234
```

除通用字段外，可以重点查看：

| 文件或字段 | 核对内容 |
| --- | --- |
| `report.json` 的 `checks` | 流程和任务完成、attempt、child 回报、作业输出、进程退出及 checkpoint 判据 |
| `complete.json` | 完成时的公开节点快照 |
| `test/` | 实际作业脚本和输出；`checks.output` 给出输出文件的相对路径 |
| `takler.check` | 服务停止后保存的最终 checkpoint |
| `report.json` 的 `cleanup` | 服务退出码、端口释放和监听清理 |

如果结果为 `failed` 或 `environment_blocked`，先读报告中的 `reason`，再按[排错与清理](troubleshooting.md)检查 `server.log`、`client-error.log` 或 `error.log`。不要只凭场景中的预期业务错误判断测试失败；这些错误本身也可能是通过判据的一部分。

## 继续运行其他用例

```bash
python3 -B run.py list
```

按功能选择用例时可参考[用例目录](coverage.md)。定义和参数用例使用 `--profile offline`，其他自动用例使用 `--profile local`。`local` 默认使用 Python 客户端和 gRPC；其他客户端、传输组合及全局 `--runs-dir` 参数见[命令行与退出码](cli.md)。

默认运行根目录、报告字段和证据保留规则见[运行报告与证据](reports.md)。需要调整共享文件系统上的等待时间时，使用[控制超时](control-timeouts.md)中的配置。

## 批量运行

`reproduce.py` 按 TOML 清单运行一组自动用例。默认清单为 [`selections/wsl-delivery.toml`](../../selections/wsl-delivery.toml)，包含离线、Python/gRPC 和 Go/HTTP 组合。使用套件的 uv 环境时，先执行 `uv sync --locked --group workflow` 安装包括 takflow 在内的 Python 依赖，再按[环境准备](baseline.md)设置 `TAKLER_PYTHON`、Go 客户端、查询探针和 orvix 的路径。

```bash
runs_dir="$HOME/.local/state/takler-test-suite/runs"
"$TAKLER_PYTHON" -B reproduce.py --selection selections/wsl-delivery.toml \
    --runs-dir "$runs_dir/batch-01" --workers 4
```

`--runs-dir` 必须指向尚未创建的目录。`--workers` 默认为 `1`，支持 `1` 至 `4`。入口保存输入清单、执行计划、每项运行的报告和 `summary.json`。任何一项失败、阻塞或未完成时，批量命令以非零状态退出。Ctrl+C 会通知本批正在执行的用例自行收尾。人工观察使用[操作演练](operator-exercise.md)中的单独入口。
