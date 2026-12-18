# 本地预报产品汇总

[需求清单](requirements.toml)独立于两份定义，沿用 [EXE-003](../../cases/execution/submission/exe_003_workflow/README.md) 的整数输入和逐字节输出。定义入口 Python、takflow 分别配 Python gRPC 和 Go HTTP 上报。两支继承根参数 PRODUCT，共用根上的 workers，各占一个名额。根下依次为 prepare、branches、merge，branches 下依次为 left、right。启动顺序允许左右互换。

使用 [controlled.takler](../controlled.takler) 的独立屏障和 [workflow_body.sh](../workflow_body.sh) 的本地计算。控制器只读取公开事实和进程证据，在相应控制点给本轮对应尝试发出下一步信号。先确认 ready、step=20 和 step=80 再放行 prepare。确认两支均 active、并行运行、各持一个令牌且中间值为 10 和 31 后，放行左支。左支完成时汇合仍无尝试。此时超时组观察 2 秒后才放行原右支。失败组右支退出 7，其余组正常退出。只有两支都完成才能启动汇合。禁止用强制完成、直接改状态或等待固定时间代替检查。

本机用 UTC 记录时间，时长用单调时钟。正常观察上限 120 秒，单流程 300 秒。仅使用 Orvix local，Init 前无可信外部作业号，且该样例无需提前显示。Init 的 task_id 与独立 sidecar、进程相互核实，attempt_id 只标识调度尝试。冲突时保留双方证据，禁止自动认领或再提交。投产前仍需业务确认时区、关键时次、观测与提交时限、Init 前回执的授权绑定及其需求。F1 的 Label、late 和 repeat_day 没有本流程的依赖或双端验收依据。跨日与生产队列另验。
