# RES-001 单资源并发限制

## 前置条件

需要通用在线环境和真实本地 Shell 作业。多个任务共享容量为 2 的同一 limit，受控屏障确保可以观察两波运行，而不是仅依赖最终状态推断并发。

## 关键证据

- `first-wave.json`、`first-wave-released.json`、`second-wave.json`、`final.json` 保存每波公开任务状态。
- `process-intervals.json` 证明任意时刻真实运行进程不超过 2，且后波在前波释放后启动。
- `report.json` 的 `checks.capacity=2`、`checks.waves` 和 `limit_final=0` 汇总容量、波次和最终令牌释放。
- `job-outputs.json` 与 `events.jsonl` 用于定位具体任务的完成回报。

## 排查与限制

若第三项提前运行，先对照阶段快照中的 limit 持有者与进程区间，区分调度提前和进程观测延迟。本用例只覆盖单流程、成功完成路径；失败和重排后的释放见 `RES-002`。
