# 运行报告与证据

每次 `run.py run` 都创建独立的 `RUN_DIR`，并打印 `RUN_ID` 和 `RUN_DIR`。`RUN_ID` 是目录名；报告、日志和场景证据都保存在该目录中。批量运行则为每次子运行保留独立报告，并在批量根目录生成 `summary.json`。

## 查看单次报告

直接打开 `RUN_DIR/report.json`，或使用 `inspect`：

```bash
python3 -B run.py inspect exe-001-abcd1234
```

如果运行时指定了全局 `--runs-dir`，`inspect` 也必须指定相同目录。完整命令见[命令行与退出码](cli.md)。

## 通用报告字段

以下字段由运行器写入。场景还可以添加自己的字段，因此报告不限于这张表。

| 字段 | 含义 |
| --- | --- |
| `run_id`、`case_id` | 本轮运行编号和 catalog 用例编号 |
| `profile` | `offline` 或 `local` |
| `started_at`、`ended_at` | UTC ISO 8601 开始和结束时间；运行中尚无 `ended_at` |
| `platform`、`python` | 操作系统 release 和 Python 版本 |
| `client`、`transport` | `local` 运行使用的客户端和传输 |
| `result` | 最终状态，见下表 |
| `reason` | 失败、环境阻塞或中断的原因；通过时通常为 `null` |
| `checks` | 用例保存的判据和公开结果，通常通过 `record_checks()` 记录；结构随用例而定 |
| `control_timeouts_seconds` | 本地服务使用的 `child`、`job`、`client` 控制超时 |
| `server`、`server_history` | 主服务当前代次及各代次的 PID、端口、配置、日志和 checkpoint 信息 |
| `cleanup`、`cleanup_history` | 主服务当前代次及各代次的退出、强制终止和端口清理结果 |
| `cleanup_error` | 收尾阶段异常的异常类名；详细堆栈见清理错误日志 |

`checks` 不是跨用例固定 schema。解释某个用例的判据时，先执行 `run.py describe CASE_ID`，并查看该用例同目录的 README（如果提供）。

### `result` 状态

| 状态 | 含义与处理 |
| --- | --- |
| `running` | 初始状态。若运行进程已不存在而报告仍停留在此状态，说明入口可能异常终止，需要检查外部日志、进程和端口 |
| `passed` | 用例断言和所需清理均通过；场景内可能包含已断言的预期业务失败 |
| `failed` | 用例判据失败、未预期异常或清理失败。先查 `reason`，再查 `checks`、日志和清理字段 |
| `environment_blocked` | 缺少可执行文件、系统能力或有效配置。按 `reason` 补齐环境，不等同于 Takler 行为断言失败 |
| `interrupted` | 收到 Ctrl+C。运行器仍尝试收尾，应核对清理记录 |

退出码与这些状态的对应关系见[命令行与退出码](cli.md)。

## 证据目录

### 示例：`EXE-001` 运行目录

下面是 `EXE-001` 的典型目录。`<attempt>` 和目录后缀在每轮运行中都会变化；其他用例会添加自己的阶段、恢复或容量证据。

```text
exe-001-abcd1234/
├── report.json          # 最终结果、checks、服务代次和清理状态
├── events.jsonl         # 服务启停、客户端命令和 case_checks 的时间线
├── connect.yaml         # 本轮客户端连接配置，按私有文件处理
├── definition.json      # 实际加载的流程定义
├── loaded.json          # begin 前的公开快照
├── complete.json        # 流程和任务完成后的公开快照
├── server.log           # 本次 Takler 服务的标准输出和错误输出
├── takler.check         # 服务正常停止后写出的最终 checkpoint
├── home/                # 服务与客户端使用的隔离 HOME
└── test/
    ├── t1.job<attempt>  # 实际提交的作业脚本
    └── t1.<attempt>     # 作业标准输出；report.checks.output 记录相对路径
```

排查这个用例时，先看 `report.json` 的 `result` 和 `checks`，再用 `events.jsonl` 对齐操作顺序，最后按需查看 `complete.json`、作业输出和 `server.log`。目录默认保留，不要为了“重跑干净”而覆盖或提前删除失败证据。

### 通用证据文件

实际文件由 profile 和用例决定。下表列出常见证据，并非每次运行都会全部生成。

| 文件或目录 | 用途 |
| --- | --- |
| `report.json` | 通用结果、用例判据、服务和清理信息 |
| `events.jsonl` | 按时间记录服务启停、客户端操作、故障注入和判据事件；每条含 `at`、`run_id`、`kind` |
| `connect.yaml`、`home/` | 本地服务本轮使用的连接配置和隔离 HOME，可能含测试凭据 |
| `server.log`、`server-*.log` | 各服务代次的标准输出和错误输出 |
| `readiness-error.log` | 服务就绪检查期间的客户端诊断 |
| `client-error.log` | 未允许失败的客户端命令输出 |
| `error.log` | 用例未预期异常的 Python 堆栈 |
| `cleanup-error.log` | 服务停止或用例自定义清理失败的堆栈 |
| `definition.json`、阶段 JSON | 输入定义和各阶段公开状态，名称由用例决定 |
| `job-outputs.json` | 真实作业产物、业务标记和输出核对 |
| `process-intervals.json` | 按 PID、内核启动刻度和观察区间核对作业进程身份 |
| `takler.check*` | 本地 checkpoint；恢复用例还可能保存引用状态和恢复时间线 |
| `*.queries.jsonl`、`*.rpc.jsonl`、`resources.jsonl` | 容量与监控用例的查询、RPC 和资源样本 |

排查时先用 `events.jsonl` 对齐时间，再查看对应阶段 JSON 和日志。容量证据的专用口径见[容量与多窗口监控](capacity.md#查看容量证据)。

### 启动与清理记录

每代服务写 `service-<代次>-lifecycle.json`，容量回放进程另写 `replay-lifecycle.json`。记录进程启动刻度、加载库、监听归属、就绪、退出信号、观察异常和端口复查。启动前期尚未看到的库或端口可能缺失，缺少端口或原进程依据时 `cleanup_verified` 为假。观察中断时即使成功回收也不会把该轮标为通过。发生信号退出时只登记转储配置和本轮目录可见的文件名，外部处理器是否实际保存转储须另查。

### 真实作业的进程区间

核对 `process-intervals.json` 时，先确认 `observer_error` 为空，再按节点路径和执行实例 ID 对齐 `intervals`、作业输出及本轮发布的 `.pid` 文件。每个实例以 `pid` 和 `start_ticks` 共同标识进程。字段与[观察线程的采样方式](architecture.md#真实作业与并发)对应。

- `first_seen_ns` 到 `last_alive_ns` 是确认存活的区间，用于计算并发下界。
- `start_floor_ns` 到 `exit_upper_ns` 包含启动刻度和采样带来的时间误差，用于计算并发上界。

这些时间使用本机 `CLOCK_BOOTTIME`，单位为纳秒。缺失退出上界或观察器报错时，不能据此认定作业已回收。

相邻两批作业可能落入同一个内核时钟刻度。例如 `ticks_per_second` 为 100 时，一个刻度为 10 毫秒。即使新进程在旧进程退出后才启动，向下取整的启动时刻仍可能早于上一批的退出上界。此时只能报告并发范围。指定并发容量的用例要求上下界都等于预期值，避免把不确定的结果判为通过。

在线受控作业同时核验本轮脚本、启动刻度和 Linux `pidfd`。`pidfd_exit` 是内核通知的观测上界。退出后立即读取一次进程表，若其中仍无后继 PID，则以读取前的时刻收紧后继启动下界，记录 `absent_after`。原采样值保留在 `peaks.legacy_upper`，新上界用 `bound_start_ns` 与 `bound_exit_ns` 计算并存入 `peaks.kernel_upper`。区间左闭右开。新上界不得低于确证并发，也不得高于原上界。仍无法确定时保持未通过。

`clocks` 同时记录本机单调时间、开机时间、UTC 和读取误差，单位均为纳秒。`clock_changes` 标记回拨、跳时和观察缺口。不要用 UTC 逆序否定同机的内核交接证据，也不要把不同主机的单调时钟直接相减。

## 批量结果

`reproduce.py` 的批量根目录包含（selection 格式和执行方式见[批量运行与 Selection](batch.md)）：

| 文件或目录 | 内容 |
| --- | --- |
| `selection.json` | 本轮实际读取的输入清单 |
| `plan.json` | 展开后的执行计划，包括 group、用例、profile 和可选客户端/传输 |
| `summary.json` | 聚合结果、预期和通过数量，以及每项子运行结果 |
| `<group>/<case-id>.log` | 子运行控制台输出，包括 `RUN_ID` 和 `RESULT` |
| `<group>/<run-id>/` | 每次子运行的完整报告和证据 |

`summary.json` 中：

- `expected_runs` 是计划项数，`passed_runs` 是同时满足 `result == "passed"` 和 `exit_code == 0` 的项数。
- 总体 `result` 为 `passed`、`failed` 或 `interrupted`。
- `results` 保留每项的 `run_id`、`result`、`reason`、`exit_code` 和实际 `argv`。
- 单项可能出现 `not_run` 或 `missing_report`，这些情况都会使批量结果不能判为通过。

批量结果只覆盖 selection 中的自动用例，不包含单独记录的人工观察项。

## 保留、共享与清理

运行目录默认保留。确认本轮服务、受控作业和查询探针已收尾，监听端口已释放，并已归档所需证据后，再删除明确选定的目录。

原始 checkpoint、`private-*`、`security/`、`connect.yaml`、生成的作业脚本和提交文件可能包含测试凭据或本地路径。运行目录应保持私有；共享报告前只选择必要文件并检查敏感内容。详细清理核对见[排错与清理](troubleshooting.md#清理与归档)。

## CAP-005 回放报告

用 `uv run --locked python -B -m takler_test_suite.replay.report "$RUN_DIR"` 打印单轮摘要。摘要保留运行编号、输入摘要、版本、差异编号、逻辑读与实际 RPC 数、返回字节数、跨窗平衡和清理结果。私有的逐项回执、后台活动原文和检查点内容不随摘要输出。

CAP-005 以 `CLOCK_MONOTONIC_RAW` 计算计划、发送、接收与保存区间。驱动器在事件循环唤醒后复核绝对时刻，避免时钟速率不同造成提前发送。gRPC 和进程保护超时仍由各自运行库计时。运行前先核对 `environment.clock`，不同计时基准的结果分开比较。

`timing.elapsed_s` 是从计划起点到业务窗口结束且请求回收结束的实测秒数。`drain_s` 记录超过计划时长的部分，包含截止时取消等待所需的时间。独立 Ping 的退出、单独等待保存完成、末态快照和恢复校验均在这一计时范围之外。

`resources` 只汇总计时窗口内采样。每个样本先把回放进程的 RSS 相加，再取峰值，可能重复计算共享页面。最大采样间隔见 `max_gap_s`。`clock_delta_ms` 将 UTC 和系统默认单调时钟（adjusted）的首末样本跨度分别减去驱动时钟跨度。旧记录若采用默认单调时钟，则 raw 为原始单调时钟与默认时钟的跨度差。缺少辅助时钟时该字段为空。

`balance.distinct_attempts` 统计公开末态中参与任务的不同执行标识数，包括已完成任务。POST 持续高峰应有 915 个不同标识，单秒突发应有 459 个。两个任务持有相同标识时，即使回执分别与末态一致，仍记为差异。

单秒突发的 `peak` 只统计计划在偏移 [15, 16) 秒的 201 条子命令。`sent_in_second` 和 `finished_in_second` 分别统计其中在这一秒发出和结束的数量。被重排阻塞后才发出的请求仍属于原计划秒，不能用同一秒其他操作的回复补齐。

`ping` 以相同的窗口起点统计独立进程的 600 次探测，`ping.peak` 单列偏移 [15, 16) 秒内计划的 10 次 Ping。驱动器按原始编号和计划时刻重新计算分布，校验观察进程的报告。比较普通与重排组时，同时查看探测发送前等待和发出后等待。

EPS 的 `force.targets` 是不同的具名事件数。`force.by_outcome` 按首次调用的结果，把公开末态分为已设置（set）、仍清除（clear）和缺少证据（missing）。超时后看到已设置仍保留超时，不能当作准时回执。末态观察中断时不推算该分布。

保存组恢复临时检查点后，按版本核对提交与预声明变量，并检查固定版本之后的写入未提前出现。无版本号的子命令以请求区间判定。保存调用前已确认的操作计入 `confirmed_children`，固定之后发出的不应生效，无法确定先后的计入 `ambiguous_children`，允许两种状态。`window_offsets_s` 记录相对窗口起点的计划、发送、开始、固定和结束时刻。`offsets_ms` 相对保存调用开始，`prepared` 是发布入口观察到准备已结束的时刻。

`reads.by_kind` 是计划的逻辑读取数。`reads.traffic_by_kind` 分别列出进度点读、版本、增量和全量重建的成功次数、实际 RPC 数、QueryDocument 回复字节数、重试及重置次数。重置后重新取得视图产生的流量仍归入原逻辑读。

`checks.performance` 与行为结果分开。小树记为 `small_tree`，观察中断、失败或缺样记为 `unverified`。原速窗口的建议工程目标按计划至回复计算。子命令和本机预声明变量分别要求 p95 不超过 500 ms、p99 不超过 1,000 ms。独立 Ping 和进度点读的 p99 目标为 1,000 ms。只对 `goals_ms` 列出的通道判定 `met` 或 `missed`，保留超标数值。Force、全量重建和重排本身没有设定响应门限。少于 100 个样本的目标通道单列。

`operations.json` 中的 due、sent、finished 为本机单调秒。查询将工作线程分发时刻另记为 dispatch。延迟按计划到发送、发送到完成、计划到完成分别计算 p50、p95、p99 和最大值，单位为毫秒。进程内服务操作另列 service_ms。未发、拒绝、超时、结果未知和无效回复分别计数。重试关联原操作，保留第一次的结果。Label 只列未覆盖。检查点的 overlap、possible_overlap、outside 和 unsent 分别表示实际重叠、可能重叠、无重叠和未发送。

向后续修复提供对照时，先核对两次批次的输入哈希、种子、日志级别、机器配置和运行顺序。查看 `summary.json` 中同轮的 `pairs`，按 `base_run` 和 `control_run` 追溯原始记录。差异按操作或公开末态分别列出。公开末态的 `field` 指出错误字段，`id` 指向写入该字段的计划操作，未触及的初始字段记作 boundary。多个证据可指向同一个编号。

## 导出 CAP-005 批次的逐轮数据

在套件根目录执行。将 `BATCH` 设为一次 `replay.baseline --execute` 的输出目录。只读 `plan.json` 和 `summary.json`，不启动服务或重新构树。用全新的输出目录避免覆盖上一轮的表格。

```bash
umask 077
tables="$(mktemp -d)"
PYTHONPATH=src python3 -B -m takler_test_suite.replay.export --table trials "$BATCH" > "$tables/trials.csv"
PYTHONPATH=src python3 -B -m takler_test_suite.replay.export --table latency "$BATCH" > "$tables/latency.csv"
```

可连续传入多个批次目录。导出前先检查计划是否完整、顺序与输入是否一致、运行编号是否重复。合并批次要求输入和环境相同，允许日志后端和日志等级不同。版本或环境有变更时分别导出。失败的完整批次仍能生成表格。默认保留预热，分析时选 `warmup=False`，按后端、等级、窗口和轮次匹配普通组与对照组。

- `trials.csv` 每轮一行。行为结果、性能判定、观察是否完成、差异数与清理结果分列。操作和末态差异可命中同一编号，`affected_ids` 只计一次。`requeue_offset_ms` 相对于峰值起点，负值表示提前。超时目标的公开事件值见 `timeout_set` 和 `timeout_clear`。
- `latency.csv` 每个非空通道一行。四类时长各保留样本数、p50、p95、p99、最大值。空白表示未提供或不适用。`child_peak`、`ping_peak` 和 `save_*` 都是原有请求的子集，不能叠加到首次请求总数。`retries` 行单列重试，读取内部重试另见 `read_retries` 列。延迟包含有结束记录的失败操作，应结合结果计数判读。

两张表以 `run` 关联。分享时另附版本、样本哈希和测量条件。私有记录保留逐项时间与差异，导出只选汇总字段。

## 对比 CAP-005 的相同轮次

将 `BEFORE` 和 `AFTER` 分别设为含 `trials.csv` 与 `latency.csv` 的导出目录。先用私有计划核对样本哈希、时钟、运行顺序、环境和版本差异。导出表没有这些元数据。以下命令仅依赖 Python 标准库。

```bash
umask 077
diffs="$(mktemp -d)"
for table in trials latency
do
    PYTHONPATH=src python3 -B -m takler_test_suite.replay.compare --table "$table" "$BEFORE" "$AFTER" > "$diffs/$table-comparison.csv"
done
PYTHONPATH=src python3 -B -m takler_test_suite.replay.compare --table pairs "$AFTER" > "$diffs/pairs.csv"
```

工具检查每种配置有一次预热和三次正式运行。在各自版本内按 `run` 核对通道，在两个版本间按后端、等级、窗口、干扰类型、正式轮次和通道匹配。重复记录、缺失目标通道、普通通道样本量不一致或判定与计数冲突时退出，不输出部分表格。实际保存交集与重试的样本量可以变化，跨版本表仍要求两边都有相同的通道。原始记录有缺项时先核查原始报告。

- `trials` 给出逐轮行为和性能判定、差异数、重排、保存、超时事件状态与排空时间。`latency` 比较各通道首次结果、计划至完成的分位数和最大值、读流量与重试。
- `pairs` 只接收一个目录，将同轮普通组与重排或保存组的共有通道配对。保存期间的特定请求与普通组同编号请求的对照，还需从私有操作记录核对交集。
- `delta_` 是 `after_` 减 `before_`。不适用或缺少测量时留空。`target` 按通道判定，`no_goal` 表示没有独立延迟门限。行为失败窗口的目标通道保留 `unverified`。判读延迟时同时查看样本数、未发与超时，不能把超时耗时当成成功响应。

## CAP-006 逐轮核对

按[容量说明](capacity.md#cap-006-真实调度)生成批次，在套件根目录用以下命令重新核对。原始文件含尝试身份、作业文件及私有检查点，须留在仓库外。导出工具仅读取证据，输出到新目录。

```bash
uv run --locked python -B -m takler_test_suite.schedule.export --runs-dir "$root/candidate" --output "$root/rechecked"
```

工具从批次清单、固定种子、树位置、实际 RPC、授权时序、外部记录和公开末态重算。核对服务和驱动的 `CLOCK_MONOTONIC_RAW`、墙钟及事件循环时钟，检查版本、前后边界、资源样点、端口和退出码。不会把 `matched.json` 或批次的在线摘要当作判定依据。

- `trials.csv` 逐轮列出运行编号、轮次、输入及绑定摘要、版本、资源、行为、证据和性能。`pass` 表示该项通过，`fail` 表示发现错误，`unverified` 表示缺少依据。时钟不一致、统计丢样、未预热、遗漏轮次和清理失败均不能得到完整通过。只认完整批次导出的 `summary.json` 中的 `matrix_passed`。
- `latency.csv` 每次授权一行，时间列单位为毫秒。`offset_ms` 以计量开始为原点。短链按输入实际生效计时，纯时间组用观测该分钟墙钟交点对应的单调时刻。另列分钟偏差、合并、检查、授权至受理、受理至 Init 及业务限额等待。空值表示该步不适用或没有经过。游标先检查到变更时保留 `checked_before_pick`。
- `groups.csv` 分触发方式、目标位置、跨 Flow、计划与实际相位以及预期结果。实际相位取目标所属 Flow 最近一次时钟推进至生效的毫秒差，按整秒分十档，最后一档包含 9 秒及以上。另保留原始差值。每组取升序第 `ceil(p × n)` 个数，单列最大值和最慢输入。
- `service.csv` 在混合组保留各通道计划至发出、发出至响应、总耗时分布和高峰后积压。子命令包括 360 次前置变化、201 次额外 Meter 和 960 次执行器回报。Init 从受理计划，Complete 从 Init 回复计划。子命令、额外 Meter 和已有变量写入分别要求 p95 不超过 500 ms，p99 不超过 1,000 ms。每 100 ms 一次的独立 Ping 和点读各自 p99 不超过 1,000 ms。第 16 秒前计划的请求在峰值结束后 30 秒内排空。
- `capacity.csv` 列出命令峰值、缓存、溢出、队列等待、首尾任务、小 Flow 的授权次序与时长，名次从 1 起算。正常生产配置最多 128 条未结束、16 条同时执行。服务真实触顶后分批放行，较早等待者先行，持续等待的 Flow 轮转复核。
- `faults.csv` 区分未启动、拒绝、未知、旧上报、恢复在途和意外差异。按命令、收据和服务结果分别核对，存在外部收据的未知尝试仍占用业务限额。

短链和混合组每轮各须有 480 个目标，其中至少 456 个在 1 秒内获准。纯时间组不得提前授权，p95 不超过 1 秒。只对有相应时限的指标做性能判定，故障及容量等待另列。实际失败、证据不足或缺轮时，离线导出返回非零。原始目录和失败轮均予以保留。
