# EXE-001 单任务真实执行

## 前置条件

需要通用在线 Linux/WSL 环境和本地 Shell，无需 Go、orvix 或 takflow。默认 Python/gRPC 通常十余秒完成。运行器使用动态端口、隔离 HOME 和本轮私有作业目录。

## 场景步骤

1. 导出并加载 `/test/t1`，确认 begin 前流程未开始且节点为 `unknown`。
2. begin 后执行一次真实 Shell 作业，等待流程和任务完成。
3. 核对唯一 attempt、两次成功 child 回报、业务标记 `SCN01_OK` 和作业进程退出。
4. 正常停止服务，检查最终 checkpoint 保存同一 attempt 和完成状态。

## 关键证据

- `definition.json`、`loaded.json`、`complete.json` 分别记录输入定义、begin 前和完成后的公开状态。
- `test/t1.job<attempt>` 是实际脚本，`test/t1.<attempt>` 是标准输出和错误输出。
- `report.json` 的 `checks` 记录 attempt、PID、child 成功次数、业务标记、输出路径、进程退出和 checkpoint 版本。
- `takler.check`、`events.jsonl`、`server.log` 与 `cleanup` 用于核对最终保存和服务收尾。

## 排查与限制

任务失败时先看 `complete.json` 是否生成，再查看 `server.log` 和实际作业输出。该用例不生成共享 `Jobs` 设施的 `process-intervals.json`，进程退出结论记录在 `report.json` 的 `checks.task_exited` 中。
