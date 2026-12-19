# 环境与配置参考

本页汇总面向使用者的环境变量。单次运行的客户端和传输参数见[命令行与退出码](cli.md)，批量清单见[批量运行与 Selection](batch.md)。

## 变量总表

| 变量 | 使用位置 | 默认值与要求 |
| --- | --- | --- |
| `TAKLER_PYTHON` | 文档中直接调用待测解释器的 shell 示例 | 无自动默认值；应设为解释器绝对路径。运行器不会读取这个变量，必须用 `"$TAKLER_PYTHON" -B ...` 显式调用 |
| `XDG_STATE_HOME` | 非 `takler-devel/repo/` 布局下的默认单次运行根目录 | 必须为绝对路径才生效；未设或为相对路径时使用 `~/.local/state` |
| `SCENARIO_GO_CLIENT` | 所有 `--client go` 的本地用例 | Go 时必填；`takler_client` 的绝对可执行路径 |
| `SCENARIO_GO_PROBE` | Go 下的 `QRY-001`–`003`、`SEC-003` | 这些组合必填；与 Go CLI 同源码版本构建的 `query_probe` 绝对路径 |
| `SCENARIO_ORVIX_BIN` | `EXE-002` 至 `EXE-004` | 必填，真实 orvix 的绝对可执行路径。后两个用例要求文件名恰好为 `orvix` |
| `SCENARIO_FORECAST` | `EXE-004` | W01 至 W06 配 Python/gRPC，W07 至 W12 配 Go/HTTP，默认各组第一行 |
| `SCENARIO_CAPACITY_CONFIG` | `CAP-001`–`003` | 默认 `assets/capacity.toml`；可指向另一份完整 TOML |
| `SCENARIO_MONITOR_CONFIG` | `CAP-004` | 默认 `assets/monitoring.toml`；可指向另一份完整 TOML |
| `SCENARIO_FULL_MONITOR` | `CAP-007` | 默认 `small`，可选 `large`、`burst`、`held` 或 M01–M24，见[监控矩阵](monitor-matrix.md) |
| `SCENARIO_GO_MONITOR` | `CAP-007`、独立监控故障矩阵 | 配套 Go 监控探针的绝对可执行路径，正式批次核对构建提交与摘要 |
| `SCENARIO_CHILD_TIMEOUT_SECONDS` | 共享作业模板的单次 child CLI 外部时限 | 默认 `6` 秒，正整数 |
| `SCENARIO_JOB_TIMEOUT_SECONDS` | 共享 `Jobs` 设施的属性确认和作业退出等待 | 默认 `10` 秒，正整数 |
| `SCENARIO_CLIENT_TIMEOUT_SECONDS` | 普通客户端子进程、就绪检查和收尾查询 | 默认 `8` 秒，正整数 |

配置缺失或无效通常在服务启动前形成 `environment_blocked`。但查询预算、checkpoint 周期、服务停止时限和场景阶段等待还受各用例配置控制，并不都由这三个超时变量决定。

## 外部组件路径

Go 客户端和探针应在同一个、与待测 Takler 版本配套的 `takler-client` 检出中构建：

```bash
suite=/absolute/path/to/takler-test-suite
cd /absolute/path/to/takler-client
make
export SCENARIO_GO_CLIENT="$PWD/bin/takler_client"
go build -mod=readonly -o "$PWD/bin/query_probe" "$suite/assets/query_probe.go"
export SCENARIO_GO_PROBE="$PWD/bin/query_probe"
```

orvix 使用 `local` 后端：

```bash
export SCENARIO_ORVIX_BIN=/absolute/path/to/bin/orvix
```

`EXE-003` 和 `EXE-004` 还需要在待测 Python 环境安装兼容的 takflow；套件环境可用 `uv sync --locked --group workflow` 安装。完整系统依赖见[环境准备](baseline.md)。

## 控制超时

以下示例只在当前命令中把三项控制等待都调整为 30 秒：

```bash
SCENARIO_CHILD_TIMEOUT_SECONDS=30 \
SCENARIO_JOB_TIMEOUT_SECONDS=30 \
SCENARIO_CLIENT_TIMEOUT_SECONDS=30 \
    uv run run.py run EXE-001 --profile local
```

有效值记录在 `report.json` 的 `control_timeouts_seconds` 下。共享文件系统上的调优边界和完整示例见[控制超时](control-timeouts.md)。

## 容量与监控配置

`SCENARIO_CAPACITY_CONFIG` 和 `SCENARIO_MONITOR_CONFIG` 都选择**整份配置**，不是在默认 TOML 上应用局部补丁。建议复制最接近的现有配置后修改，并保留原始文件。

```bash
export SCENARIO_CAPACITY_CONFIG="$PWD/assets/capacity.toml"
export SCENARIO_MONITOR_CONFIG="$PWD/assets/monitoring.toml"
```

运行器会保存所用配置及 SHA256：容量配置见 `capacity-config.json`，监控配置见 `monitor-config.json`。修改负载后必须按本轮保存的配置解释结果。字段、资源下限和专项测量见[容量与多窗口监控](capacity.md)。

## 输出目录

单次运行的 `--runs-dir` 是全局参数，写在 `run` 之前；批量运行的 `--runs-dir` 是 `reproduce.py` 的必填参数，而且指向一个必须尚不存在的批量根目录。两者不能混用：

```bash
uv run run.py --runs-dir /absolute/path/to/private/runs run EXE-001 --profile local
```

```bash
uv run --locked python -B reproduce.py \
    --selection selections/local-smoke.toml \
    --runs-dir /absolute/path/to/new/private/batch
```

私有目录可能包含凭据和本地路径。保留和共享规则见[运行报告与证据](reports.md#保留共享与清理)。

## 不作为用户配置入口的变量

运行器会为服务、作业模板和节点参数生成另一组变量。它们用于隔离和内部展开，不应作为全局环境输入依赖：

| 名称 | 内部用途 |
| --- | --- |
| `HOME`、`PATH`、`TAKLER_TRANSPORT`、`TAKLER_TIMEOUT`、`TAKLER_CONNECT_FILE`、`TZ` | `LocalService` 为服务和客户端子进程构造的隔离环境 |
| `SCENARIO_CHILD`、`SCENARIO_DATA_SHELL` | `Jobs` 等共享设施注入作业模板的客户端路径和私有数据目录 |
| `SCENARIO_DATA` | 具体场景注入节点模板的数据目录 |

例如，外部设置 `TAKLER_TRANSPORT` 不能替代 `run.py run --transport`；应选择明确的 CLI 参数，让运行器生成一致的配置和证据。
