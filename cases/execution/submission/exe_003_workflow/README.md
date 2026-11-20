# EXE-003 takflow、Takler 与 orvix 业务链路

## 前置条件

需要真实 orvix `local` 后端、兼容的 takflow 和通用在线环境。`SCENARIO_ORVIX_BIN` 必须是文件名恰好为 `orvix` 的绝对可执行路径，takflow 必须安装在与 Takler 相同的待测 Python 环境。自动生成的运行命令包含 `--group workflow`。

用例提交多条真实本地作业并核对并行时间，建议预留数分钟。组件版本和 SHA256 会在准备阶段记录，缺失组件记为 `environment_blocked`。

## 场景步骤

1. 使用 takflow 的 TaklerBackend 导出成功和失败两条流程，每条包含 `prepare`、并行 `left`/`right` 和汇合 `merge`，由 orvix local 提交。
2. 成功路径确认两个分支实际重叠执行，二者完成后才启动汇合，最终输出逐字节为 `left=10`、`right=31`、`total=41`。
3. 失败路径让 `right` 以状态 7 退出，确认 `merge` 保持 `queued`、没有 attempt 或结果文件，强制完成也不能绕过保护。
4. 汇总业务时间线、组件版本、作业输出和清理状态。

## 关键证据

- `components.json` 记录 takflow、Takler、orvix、jobspec 版本及 orvix 二进制 SHA256。
- `parallel-evidence.json` 证明分支时间重叠，`business-timeline.json` 对齐成功和失败路径。
- `business-failure.json`、`merge-started.json`、`workflow-complete.json` 保存关键公开状态。
- `job-outputs.json`、`process-intervals.json` 和运行目录中的 orvix sidecar 文件核对真实产物与进程。
- `report.json` 的 `checks` 汇总导出、并行、业务字节、失败退出码和汇合保护。

## 排查与限制

orvix 生成的文件多于作业数是正常现象：`.job<UUID>` 是脚本，`.submit`、`.submit.log`、`.info.yaml` 是相关产物。并行判据失败时结合时间线和同机负载分析，不要只按任务最终完成判断。

本自动用例不代替人工 TUI 观察。需要保留服务、加载 `/showcase` 并操作终端时，使用[跨组件流程演练](../../../../docs/source/operator-exercise.md#跨组件流程演练)。
