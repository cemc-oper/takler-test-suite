# CAP-005 合成高峰回放与跨窗核对

## 前置条件

使用匹配的 Takler 和本机回环服务。默认只做几秒的小树检查，使用内置任务，无作业脚本。离线校验可在套件根目录执行 `PYTHONPATH=src python3 -B -m takler_test_suite.replay.samples`。

## 场景步骤

1. 启动前核对两个 POST 窗口、树形分布和 SHA-256。
2. 加载未开始的 12 叶流程，读取一次公开快照，核对路径、变量、事件和零次尝试。
3. 由运行器停止服务，核对退出和端口释放。

## 关键证据

`inputs.json` 保存样本版本和摘要，`loaded.json` 保存公开快照，`report.json` 的 checks 和 cleanup 分别记录检查与清理结果。

## 排查与限制

输入错误先按文件和零基下标定位。小树通过只证明加载和查询正常，不能推断十万任务性能。合成树未保留业务依赖、脚本或原始路径。

默认还会在独立服务上回放 0.12 秒小样本。设置 `SCENARIO_REPLAY_WINDOW=post-busy` 或 `SCENARIO_REPLAY_WINDOW=post-flash` 将另建 106,300 叶任务的树，原速回放 60 秒，需要数 GiB 内存。仅在安排好的本地测试时段显式启用。使用 Python 和 gRPC，服务不启动调度扫描。提交和预声明变量更新经私有通道在服务进程中执行，单独统计。每次运行的 `preparation.json`、`operations.json`、`reconciliation.json` 和 `replay-cleanup.json` 分别记录准备、逐项计时、差异和独立服务清理。

小树允许单独设置 `SCENARIO_REPLAY_FAULT` 为 `omit`、`duplicate`、`wrong_value`、`wrong_target` 或 `stale`。这些负向对照应使场景失败。按差异中的操作编号检查漏发、关联的再次发送、值、目标或已重排的旧尝试。公开末态保存在 `observed.json`，观察中断单列，不能判为业务成功。

POST 的 news 用根节点深度 0 的摘要版本，sync 使用预热的独立增量游标，同秒的第二个 sync 使用第二个游标。叶范围失效计入 `invalidated_scopes`，不把这些旧范围作为末态证据。sync_full 独立流式重建摘要、运行时和参数，核对固定版本、节点数、结束标志和摘要。最终对账另取公开快照。每次读保留逻辑时刻及实际 RPC 的时刻、返回 QueryDocument 字节数和游标重置，预热与末态读取不计入窗口。

`SCENARIO_REPLAY_WINDOW=smoke-force` 用三个具名目标验证 Force Set 与作业 Event 分账。原速 `eps-force` 包含 620 个独立目标和 8 个写入时刻。INFO 下单目标控制可能阻塞全树，超时、未发与未通过结果应原样保留。

`smoke-progress` 和 `smoke-reads` 分别验证进度更新和进度点读。对应的 `eps-progress`、`eps-reads` 是独立的十万叶 60 秒专项。它们仅保留各自的目标操作和变量时序，进度更新的 30 个合成任务与查询窗的单个合成热点互相独立。点读使用任务范围的运行时详情。

`post-flash` 的 `SCENARIO_REPLAY_VARIANT=base` 与 `requeue` 分两轮执行。独立进程预热后从窗口起点每 100 ms 发送一次 Ping，分别在 `ping.json` 保留 600 条计划与回执，对比两轮 `reconciliation.json` 中的 ping 和 peak 分布。重排组只在偏移 14.950 秒增加一次空闲叶重排。小树 `smoke` 也支持该对照，模拟峰值在 60 ms。

`post-busy` 的 `checkpoint` 组在偏移 34.950 秒安排一次保存，`base` 不保存。小树的保存偏移为 15 ms。保存使用服务内检查点管理器。记录调用、实际固定版本、临时文件准备完成、发布完成和调用结束的本机单调时刻。按实际发送到结束区间与保存调用交集分组，估计区间只列可能重叠。窗口结束并关闭服务后才通过公开恢复接口核对已固定的提交和变量。原始 `replay.check` 仅留在私有目录，禁止分享。

`SCENARIO_REPLAY_LEVEL` 默认 INFO，可单独改用 WARNING。`SCENARIO_REPLAY_BACKGROUND` 可标注已知共载，缺省为 unknown。私有的 `environment.json` 保存输入来源、版本和主机条件，`replay-resources.jsonl` 约每秒采集驱动及其子进程的 RSS、CPU 时钟刻度、线程数和打开文件数。共享页可能重复计数，未覆盖 Windows 宿主机。
