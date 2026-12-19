# EXE-004 双入口预报产品汇总和完整监控

## 前置条件

需要 Python 3.11 及以上、Takler 配套原生服务 API 9、带 `workflow` 依赖组的 takflow、Linux 本地进程观测和真实 Orvix local。将 `SCENARIO_ORVIX_BIN` 设为名为 `orvix` 的绝对可执行路径。证据目录须位于检出外并仅本人可读。

`SCENARIO_FORECAST` 选择 `assets/full_monitor/workflow-matrix.csv` 中的一行。W01 至 W06 使用默认 Python/gRPC，W07 至 W12 使用 `--client go --transport http` 并设置 `SCENARIO_GO_CLIENT`。不指定行时分别使用 W01 和 W07。组件缺失或组合不匹配会在服务启动前返回 `environment_blocked`。

## 场景步骤

1. 由 Python 的 Flow 和 takflow 的 WorkflowEngine 分别创建 prepare、两支及 merge。检查导出的 v1 文档与 `assets/forecast/requirements.toml`，逐项比对嵌套路径、依赖、顺序、脚本、继承、事件、进度和共享令牌。
2. 在只读模板目录对两份定义和原生 Flow 预检。对每个入口注入 11 组反例，检查错误所属节点、字段及类别。不可执行的扩展与动态包含必须单列为未验证。
3. 比对独立监控的服务会话、两个版本号、公开内容摘要、文件清单、身份与钩子调用。预检期间禁止写入和外部动作。

## 关键证据

- `components.json` 记录版本、原生包、child 程序、Orvix 及输入摘要。
- `python.json`、`takflow.json` 为独立导出的定义。`definitions.json` 给出各自摘要、模板摘要及消除本轮工作路径后的定义摘要。
- `preflight.json` 包含每项反例的定位、运行期占位假设、只读目录清单及预检前后版本。保留在私有运行目录中。

## 排查与限制

参数、路径和脚本不对外发布。预检使用示意身份，无法确认任何真实作业已被受理。目录差异或短暂的创建后删除都判为失败。切换到匹配的依赖和配套二进制后再重跑。
