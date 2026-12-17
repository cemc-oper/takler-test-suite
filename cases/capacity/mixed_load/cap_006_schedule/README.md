# CAP-006 真实调度与外部受理核对

## 前置条件

使用 Linux、Python、回环 gRPC 和配套的 Takler 服务及原生绑定。默认 smoke 只建 12 个叶任务，巡检间隔 150 ms。显式指定 `SCENARIO_SCHEDULE_WINDOW=idle` 或 `chain` 才会构建 106,300 叶树，使用 10 秒巡检，需数 GiB 内存及至少 60 秒。

## 场景步骤

1. 依据固定种子和合成树的遍历位置选取前置及目标，暂停背景叶。准备期建立上游有效尝试。
2. 启动独立服务的真实调度循环，驱动按绝对时刻通过 gRPC 发送前置变化。选择配套的周期版或候选版服务复用同一输入。
3. 服务将实际进入 submitted 的身份转交给进程外的模拟执行器。执行器保存收据并发出 Init 和 Complete。读取固定公开版本的末态，退出并核对端口。

## 关键证据

`plan.json`、`ready.json`、`operations.json`、`service.json`、`receipts.json` 和 `reports.json` 分别保留计划、初态、前置投放、服务端计时与末态、受理和回报。原始材料仅保存在私有运行目录。

## 排查与限制

使用 `SCENARIO_SCHEDULE_TIMING=off` 单独估计计时开销，该轮不能用于延迟验收。查看 `replay-server.log`、`replay-resources.jsonl` 和 `replay-cleanup.json` 排查服务问题。普通 Task 的模拟受理含本机提交观察及进程间传递时间。
