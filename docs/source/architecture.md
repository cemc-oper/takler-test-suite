# 运行设施架构

本文说明自动场景运行器的模块边界、生命周期和扩展方式，面向修改 `run.py`、共享 harness 或批量入口的开发者。添加普通用例的步骤见[贡献指南](contributing.md)，用户侧命令见[命令行与退出码](cli.md)。

## 设计边界

套件验证 Takler 的公开行为，而不是复制 Takler 内部单元测试。用例通过公开定义 API、CLI、客户端协议和真实作业产物观察结果；只有独立读取 checkpoint 等明确需要的场景才使用公开的序列化校验接口。

运行设施负责隔离环境、启动和清理本轮资源、保存证据以及汇总结果。业务判据留在各用例中，共享模块只沉淀多个用例都需要且语义一致的操作。文档生成、设施测试和实际场景执行是三层不同检查：前两层通过不代表全部业务场景已经通过。

## 入口与模块

```text
reproduce.py -> run.py -----+
                            +-> harness/runner.py -> Evidence / LocalService
直接执行 cases/**/case.py ---+          |
                                        +-> catalog.toml
                                        +-> loader.py（按编号运行时加载用例）
```

| 模块 | 职责 | 不应承担的职责 |
| --- | --- | --- |
| `run.py` | 从检出目录启动 CLI | 具体业务断言和批量并发 |
| `harness/runner.py` | 两种单次运行入口的参数校验、用例分发、结果与异常映射、最外层清理 | 具体业务断言和批量并发 |
| `harness/catalog.py` | 校验 catalog 字段、分类、状态和入口路径 | 导入或执行用例 |
| `harness/loader.py` | 从声明的 `case.py` 加载模块并检查 `run()` | 隐式发现未登记用例 |
| `harness/runtime.py` | `Evidence`、`LocalService`、超时、等待和安全诊断 | 流程调度判据 |
| `harness/online.py` | 导出公开定义、读取并保存公开快照、检查分类拒绝 | 服务进程生命周期 |
| `harness/jobs.py` | 构造受控真实 Shell 作业、观察进程身份与区间、核对输出 | 拥有或停止服务进程 |
| `harness/recovery.py` | checkpoint 公开摘要、恢复观察和限定范围的故障清理 | 导出凭据或原始敏感 checkpoint |
| `harness/security.py` | 本轮凭据、TLS fixture 和脱敏检查 | 在公开证据中保存秘密 |
| `harness/capacity*.py` | 容量负载、查询测量、资源采样与统计 | 把单个延迟样本当成通用性能结论 |
| `harness/monitoring/` | CAP-004 的多窗口负载、TUI/无界面读者和专项检查 | 普通用例的默认依赖 |
| `case_docs.py` 与 Sphinx 扩展 | 从 catalog、docstring 和 README 生成参考文档 | 执行用例或推断实测结果 |

`assets/` 保存跨用例脚本和负载配置，单个用例专用文件留在该用例目录。`tests/` 验证运行设施本身，包括失败后的清理、参数拒绝和文档契约，不是 catalog 中业务场景的替代品。

## 单次运行生命周期

每次执行都创建独立的 `Evidence`。按编号执行时，运行器在创建报告目录后加载用例。直接执行 `case.py` 时，Python 先加载模块，运行器随后调用该模块中的用例函数。在线路径按以下顺序运行。

```text
创建 Evidence，写入 result=running
  -> 加载 case.py（按编号运行时）
  -> 创建 LocalService
  -> 可选 prepare(evidence, service)
  -> service.start()
  -> case.run(evidence, service)
  -> finally: service.stop()
  -> finally: 可选 case.cleanup(evidence, service)
  -> Evidence.finish(result, reason)
```

离线用例只调用 `run(evidence)`，不会创建 `LocalService`，也不接受客户端或传输参数。在线 `prepare()` 可生成本轮配置、凭据或检查外部依赖；它在服务启动前执行，所以依赖缺失应尽早成为 `environment_blocked`，而不是留下半启动环境。

共享运行器拥有主服务并负责最外层清理。`Jobs` 等上下文管理器只清理自己创建的作业、线程和读者。用例的 `cleanup()` 用于服务停止后的专项收尾，例如清理由崩溃服务留下的辅助进程。停止服务或专项清理出错时会记录错误。只有清理成功的运行才能标记为通过。

| 情况 | `result` | 退出码 |
| --- | --- | ---: |
| 用例和清理均成功 | `passed` | 0 |
| `RunError`、未处理异常或清理失败 | `failed` | 1 |
| `EnvironmentBlocked`，依赖或主机能力不满足 | `environment_blocked` | 1 |
| 用户 Ctrl+C | `interrupted` | 130 |
| 命令参数、catalog 或用例/profile 校验失败 | 尚未进入场景运行 | 2 |

未处理异常的 traceback 写入私有 `error.log`，清理异常写入 `cleanup-error.log`。面向终端的 `reason` 保持简短，详细证据留在本轮目录。

## 资源所有权与证据

`LocalService` 使用本轮目录中的配置、`HOME`、checkpoint 和日志，绑定动态本地端口，并核对监听 socket 属于本轮进程。停止时只向拥有的进程发送信号，并记录退出码、端口释放和是否强制结束。不能用固定端口、共享 `HOME` 或按进程名批量杀死进程替代这些约束。

`Evidence` 提供三个主要入口：

- `write_json()` 以临时文件替换方式写阶段 JSON 和最终报告。
- `record()` 向 `events.jsonl` 追加带时间和 `run_id` 的事件。
- `record_checks()` 保存用例判据，同时写入报告和事件流。

运行目录默认位于源码树外；显式 `--runs-dir` 也应选择私有位置。证据可能包含路径、进程信息、配置、日志或秘密，不得提交到仓库。公开结论应尽量保存状态、计数、哈希和脱敏字段，原始凭据、私钥及含敏感数据的 checkpoint 只能留在私有运行目录。

## 真实作业与并发

`Jobs` 按节点路径和执行实例 ID（attempt）关联进程、输出和 child 回报。受控脚本将 PID 写入 `.pid.tmp`，再原子重命名为 `.pid`，并等待运行器发出指令。运行器在确认服务记录的任务 PID 与观察结果一致后才放行作业。

观察线程每轮检查活跃实例，轮间等待 10 毫秒。首次发现实例时读取 PID 和 Linux 进程启动刻度，此后只核对这对值。进程消失、成为僵尸或启动刻度变化时，记录原实例的退出上界。已结束的实例仍保留在证据中。

目录修改时间变化时，观察线程按文件名查找新实例。时间戳相同的情况下，每隔 100 毫秒重新核对一次，避免遗漏连续发布。收尾时直接读取目录，要求已发布的实例集合与观察记录完全一致，且每个进程都已退出。`finish()` 还会核对用例预期的实例集合。即使写入本轮 `stop` 文件失败，也会通知观察线程停止并等待其退出，最多等待 2 秒。

容量和监控设施在此基础上增加并行读者、RPC 测量、资源采样与 checkpoint 观察。它们仍共享主机资源，因此阈值、配置、采样不确定性和适用范围必须写入用例文档。新增并发设施时，应为线程、子进程和客户端调用设置超时，并在失败路径验证清理。

### 观察线程回归检查

修改观察逻辑时，先运行 `tests/test_jobs.py` 和 `tests/test_control_timeouts.py`。用 CTL-002 检查重排前后的实例没有重叠、旧回报被拒绝且同组作业保持运行。需要计时验证时，可用[独立的短时混合负载配置](capacity.md#cap-001-至-cap-003)，逐项对照作业实例、命令回执、并发上下界和清理记录。

测量扫描开销时固定活跃进程数，增加已退出实例的 PID、命令、应答和结果文件。用观察线程的 CPU 时间计算每轮均值，包含定期扫描，排除轮间等待。历史文件不能触发已退出进程的重新采样。比较结果只描述该目录规模和运行环境，长时间稳定性需要单独验证。

## 批量执行

`reproduce.py` 读取 selection 后生成 `plan.json`，每个计划项启动一个新的 `run.py` 子进程。每项有独立 Evidence 目录和日志，批量根目录另存 `summary.json`。批量根目录必须新建，历史结果不会被覆盖。

Ctrl+C 通知已启动的子运行完成各自清理，未启动项记为 `not_run`。批量通过要求所有计划项都有报告、结果为 `passed` 且退出码为 0。批量入口不实现另一套业务或服务生命周期。

## 修改共享设施

1. 先确认能力确实被多个用例复用；单用例专有逻辑保留在 `case.py`。
2. 创建进程、线程、端口或文件的一方负责有界清理，主服务由共享运行器管理。
3. 使用公开状态和可复查证据表达判据，避免把内部实现细节固化为场景契约。
4. 为成功、预期业务拒绝、超时和清理失败添加设施回归测试。使用 `tmp_path`，不要依赖开发机上的固定目录或遗留服务。
5. 修改运行语义、报告字段或目录布局时，同步更新[运行报告与证据](reports.md)、相关用例 README 和[排错与清理](troubleshooting.md)。

文档生成器只依赖标准库和 catalog 加载器。Sphinx 的 `builder-inited` 钩子生成 Git 忽略的 `_generated/`，随后正常构建索引和详情页；生成过程不导入执行用例。持续校验的准确范围见[贡献指南](contributing.md#持续校验)。
