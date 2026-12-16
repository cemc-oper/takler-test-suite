# CAP-005 合成高峰回放与跨窗核对

## 前置条件

使用匹配的 Takler、Linux、Python 和回环 gRPC。默认 `smoke` 只跑几秒的 12 叶小树，不执行作业脚本。离线校验可在套件根目录执行 `PYTHONPATH=src python3 -B -m takler_test_suite.replay.samples`。

通过 `SCENARIO_REPLAY_WINDOW` 选择一个窗口。**原速窗口会构建 106,300 叶合成树，需要数 GiB 内存和至少 60 秒，另有构树、查询、清理及可选的检查点开销。** 仅在安排好的本机测试时段显式启用。

| 小树 | 原速窗口 | 对应负载 |
| --- | --- | --- |
| smoke | post-busy | 持续高峰，支持 checkpoint 对照 |
| smoke | post-flash | 单秒突发，支持 requeue 对照 |
| smoke-force | eps-force | 620 个具名目标各一次 Force Set |
| smoke-progress | eps-progress | 30 个合成任务的 315 次 Meter |
| smoke-reads | eps-reads | 2,556 次读取，含 2,509 次单点进度查询 |

## 场景步骤

1. 核对样本 SHA-256、分布、时序和边界状态。通过 CLI 加载未开始的小树，检查公开快照，再关闭该服务。
2. 另起独立服务，构树并预置跨入尝试。任务内按序发送，跨任务独立。子命令携带实际执行标识。提交和预声明变量在服务内执行，分别记账。默认同秒集中到达。驱动、服务、查询和独立 Ping 使用同一台 Linux 主机的原始单调时钟，报告另列系统校时造成的跨度差。
3. news 读取根摘要版本，sync 按游标增量读取，同秒重叠的读者使用独立游标。sync_full 流式重建摘要、运行时和参数，检查固定版本、节点数、结束标志和摘要。进度查询只读取指定任务的运行时详情。
4. `SCENARIO_REPLAY_VARIANT` 默认为 base。post-flash 的 requeue 组仅在偏移 14.950 秒增加一次空闲叶重排。两组均有独立进程每 100 ms 发 Ping。post-busy 的 checkpoint 组在 34.950 秒安排一次异步保存。smoke 也可选择这两项对照，分别在 10 ms 和 15 ms 触发。
5. 读取新的公开快照，逐项比较执行标识、尝试次数、状态、事件、进度和变量。核对跨窗平衡，保留未完成任务。关闭服务并检查退出和端口。保存组通过公开恢复接口核对已固定的提交与变量。

## 关键证据

- `inputs.json` 和 `environment.json` 记录输入、版本、主机和配置。`loaded.json`、`preparation.json` 分别保存加载结果与准备记录。预热和末态查询不计入窗口。
- `operations.json` 和 `ping.json` 保留原始时刻、失败和重试。逻辑读取另附每个 RPC 的时间、返回 JSON 字节数和游标重置。叶范围失效见 `invalidated_scopes`。
- `observed.json`、`reconciliation.json` 和 `report.json` 保存公开末态、差异、各通道计数及延迟。保存组记录固定版本、准备、发布、结束时刻，按实际发送至完成区间与保存调用的交集分组。估计区间只列可能重叠。
- 固定批次后用 `PYTHONPATH=src python3 -B -m takler_test_suite.replay.export --table trials "$BATCH"` 查看逐轮结果。将 `trials` 换成 `latency` 可查看各通道分布。两表均保留预热和失败轮，详见[批次导出说明](../../../../docs/source/reports.md#导出-cap-005-批次的逐轮数据)。
- `replay-cleanup.json` 和可选的 `ping-cleanup.json` 记录独立进程清理。约每秒写入 `replay-resources.jsonl` 的 RSS 可能重复计入共享页。读法见[报告参考](../../../../docs/source/reports.md)。

## 排查与限制

- 小树允许设置 `SCENARIO_REPLAY_FAULT` 为 `omit`、`duplicate`、`wrong_value`、`wrong_target` 或 `stale`。这些负向对照应使 smoke 失败。检查差异中的操作编号和实际目标。
- `SCENARIO_REPLAY_LEVEL` 默认为 INFO，可另跑 WARNING。标准库日志和可选 Loguru 的单目标控制成本可能不同。默认组未安装 Loguru，另用隔离环境和 `--group replay-log` 对照。驱动与服务会核对实际后端。用 `SCENARIO_REPLAY_BACKGROUND` 标注已知共载，缺省 unknown。
- eps-force 的单次 RPC 截止时间为 20 秒。按 `force.by_outcome` 核对超时请求与公开事件值，保留超时失败。统计时与作业 Event 分开。
- EPS 只回放各自的目标操作和变量时序，进度点读集中到一个合成热点。未覆盖原始依赖关系、Label、远程通用变量写入、真实调度和外部执行器。原始 `replay.check`、日志和身份仅留在私有目录。
