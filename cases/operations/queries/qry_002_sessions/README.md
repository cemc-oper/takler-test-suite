# QRY-002 查询会话续期与视图重建

在套件仓库根目录运行。用例会等待首个摘要页的续页游标过期，默认约两分钟。选用 Go 客户端时，需额外提供 Go 查询探针。 [环境准备](../../../../docs/source/baseline.md)

```bash
uv run run.py run QRY-002 --profile local
```

1. 获取摘要和一个真实续页游标。连续增量查询应先保持原 revision，再随两个受控任务的执行收敛到完成状态，并保留正在运行时的 attempt。
2. 在等待该游标过期时，持续轮询增量会话。旧续页应返回 `snapshot_expired`，而持续轮询的会话仍须保有两个任务的完成状态，并可读取实时详情。重连同一服务后也应读到已收敛的节点。
3. 暂停服务并替换流程。旧视图须收到 `reset_required` 或标记对应范围失效。重新读取摘要时只应看到流程根和替换后的任务。

`RUN_DIR/session-contract.json` 将这些阶段放在一起。用 `first_page.expires_at` 和 `lease_polls` 对照等待过程，再查看 `expired_page`、`reconnected` 和 `rebuilt` 区分续页、重连和重建的结果。

如果用例在生成汇总文件前失败，先查看 `report.json` 的 `reason`，再用 `events.jsonl` 确认最后一次查询操作或会话轮询。
