# RCV-002 主备损坏与启动拒绝

## 前置条件

需要通用在线环境和真实本地 Shell 作业，用于建立两代不同 checkpoint。用例只在私有运行目录的 `fallback/`、`reject/` 中写入截断的损坏样本，不修改原始有效主备或系统其他文件。

## 场景步骤

1. 执行 seed 并正常停止，保存初始检查点。恢复后按服务版本完成核对，再执行 primary_only 并停机。保留最后一次保存的主文件与此前一代备份。
2. 在 `fallback/` 中放置截断主文件和完整备份，启动服务，要求回退到上一代并保持 `recovery` 暂停。
3. 确认 primary_only 节点不存在、seed 的完成身份不变，且恢复前没有改写输入文件。
4. 在 `reject/` 中同时放置损坏主备，要求服务以状态 1 拒绝启动、ping 以连接状态 4 失败，且损坏字节保持不变。

S5 在第一次恢复后先核准，再显式恢复。第二次停机后的备份须逐字节等于第一次核准时发布的快照。回退后清单须指出文件里缺少 primary_only 定义。S4 仍按第一代原文件核对备份。

## 关键证据

- `first.checkpoint.json` 记录初始文件。S5 还会生成 `approved.checkpoint.json` 和 `recovery-approval.json`。`second.checkpoint.json` 和 `first-backup.checkpoint.json` 分别记录停机主文件与实际备份。`checks.backup_saved_at` 取自备份本身，应与启动回退选择的保存时间相同。
- `seed-active.json`、`seed-done.json`、`primary-active.json`、`both-done.json` 保存构建两代状态的作业证据。
- `backup-restored.json`、`fallback-still-halted.status.json` 核对回退范围和恢复暂停。
- `startup-refusal.json` 记录服务退出码、ping 退出码和损坏文件未变；`report.json` 的 `checks` 汇总代次、拒绝及身份判据。

## 排查与限制

主备均损坏时服务拒绝启动是预期结果，不要通过删除文件让服务以空树启动。回退后缺少 primary_only 也是正确行为。若文件被提前改写，应保留原始字节和 `startup-refusal.json` 作为证据，不要重跑覆盖该轮目录。
