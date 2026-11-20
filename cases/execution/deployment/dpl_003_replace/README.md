# DPL-003 流程更新与替换保护

## 前置条件

需要通用在线环境和真实本地 Shell 作业。用例会进行两轮空闲替换、两次实际执行和一次活跃期间替换拒绝；Go/HTTP 在默认交付清单中有声明覆盖。共享盘等待可按[控制超时](../../../../docs/source/control-timeouts.md)调整。

## 场景步骤

1. 加载原定义并在空闲时替换，确认定义代次推进。
2. 启动第一版真实作业，在活跃期间尝试替换，要求拒绝且原 attempt、进程和令牌保持。
3. 让第一版完成，再次空闲替换并启动第二版，取得新的 attempt。
4. 使用第一版旧 child 身份上报完成，要求拒绝且不得影响第二版；第二版完成后释放资源令牌。

## 关键证据

- `v1.json`、`v2.json`、`v3.json` 保存三代定义。
- `original.json`、`idle-replaced.json`、`after-rejected-replace.json`、`second-idle-replaced.json` 和 `after-stale-complete.json` 保存关键公开快照。
- `first-active.json`、`first-complete.json`、`second-active.json`、`second-complete.json` 对齐 attempt 和状态。
- `report.json` 的 `checks.generations`、`attempts`、`active_replacement`、`stale_child` 和 `limit_final` 汇总代次、实例身份及拒绝判据。

## 排查与限制

旧 child 被拒绝是预期结果。若新旧实例状态混淆，先按 attempt 对照 `second-active.json` 与 `after-stale-complete.json`，再检查作业输出中的 `DPL003_OK <version>`。中断后须核对两个真实 PID 的退出记录，不能只删除运行目录。
