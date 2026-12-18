# CAP-007 十万叶监控矩阵

## 条件和负载

单窗调试及独立读者见[场景参考](_generated/cases/cap-007.md)和[准入试验](monitor-admission.md)。正式矩阵使用真实 Python、Go 和终端会话。[首批结果](monitor-results.md)列出原始结论、同轮复测和时钟干扰。Linux 上需要同版服务与原生绑定、Go、Rust 工具链信息、Git、tmux、ss、findmnt。使用干净的服务和套件检出，在配套 Go 仓库根目录构建带有 Git 版本记录的探针。

```bash
go build -trimpath -o "$PWD/bin/monitor_probe" ./internal/monitorprobe
export SCENARIO_GO_MONITOR="$PWD/bin/monitor_probe"
```

回到套件仓库根目录，使用 [环境说明](baseline.md) 中的配套环境。服务使用标准库 INFO 日志、10 秒巡检和本机回环。开启监控的读者以 operator 身份访问，无 TLS。每位读者单独连接，四读者时两个身份各占两个名额。HTTP 和 gRPC 只改变监控传输，原始投放通道保持不变。每窗重新启动服务、读者和受理端。

按 `assets/full_monitor/monitor-matrix.csv` 中的 M01–M24 顺序串行运行。第 0 轮预热，另有第 1、2、3 轮，各自独立判定。M01–M14 覆盖短链、混合投放、512 和 1,681 个集中就绪任务的快慢组、EPS 同秒点读与全量读。M15–M21 分别增加不同客户端的冷启动和四读者同时打开。M22 取消在途的第二位 Python 读者，余下三位分别判定。M23–M24 记录排队 Shell 重排、替换、旧上报、未知受理和暂停恢复。

## 预览与执行

预览只验证冻结表、样本摘要及输入计划。使用新的仓库外目录。开发机试跑约需数小时和约 100 GiB 本地空间，实际随窗口变化。另留至少 20 GiB 磁盘和 4 GiB 可用内存。自有进程每秒采样，RSS 合计上限为 8 GiB，换出增长上限为 1 GiB。保持机器运行，避免主动叠加另一个压力批次。

```bash
umask 077
root=$(mktemp -d)
batch=takler_test_suite.full_monitor.batch
.venv/bin/python -B -m "$batch" > "$root/preview.json"
.venv/bin/python -B -m "$batch" --execute --runs-dir "$root/matrix"
.venv/bin/python -B -m "$batch" --verify --runs-dir "$root/matrix"
.venv/bin/python -B -m "$batch" --runs-dir "$root/matrix" --export "$root/metrics"
```

`batch.json` 记录环境、版本、实际加载路径、构建摘要、时钟、保护线和固定计划。每窗的进程日志、原始测量、检查点、实际终端文本和逐节点证据全部私有。每窗单独保存 `exit.json` 和 `verdict.json`，每次完成后原子更新 `summary.json`。退出 0 表示全部通过，1 表示证据可核实但有性能超标，2 表示有失败、证据不足或批次停止。单窗核对入口见[容量测试](capacity.md#cap-007-完整监控)。核对和导出都会从头读取原始证据，无需再次启动服务。

## 中断与复测

只允许用 `--execute --resume` 从已完成且复算一致的连续前缀接续，要求候选和环境不变。资源中止保存 `stopped.json`。目录缺项、尚未完成的窗口、缺失清理或环境变化均需先查明原因。所有失败保留在原目录。行为、证据和性能分别判定，单独列出的诊断不会覆盖原轮次。

已确认环境干扰时，按原批次中从 0 起算的 `index` 选择同轮复测，指定新的目录。下例选择正式第 1 轮的 M21，同时运行 M03 和 M17。

```bash
.venv/bin/python -B -m "$batch" --repeat-from "$root/matrix" --repeat-index 44
.venv/bin/python -B -m "$batch" --execute --repeat-from "$root/matrix" --repeat-index 44 --runs-dir "$root/repeat-44"
.venv/bin/python -B -m "$batch" --runs-dir "$root/repeat-44" --export "$root/metrics-44"
```

## 复算与公开表

公开目录必须尚不存在。输出仅选取已知测量字段，禁止直接发布原始日志、诊断消息、身份、进程号、同版本逐行文件和检查点。每张表保留运行编号、轮号和预热标志。正式结果按 `warmup=False` 逐行阅读。

| 文件 | 用途 |
| --- | --- |
| `build.json`、`windows.csv` | 构建版本、输入摘要、时间、授权与受理、限额、监控编码、扫描、服务资源和结论 |
| `readers.csv` | 每个运行期或恢复期读者的安装、积压、稳态、绘制、取消和释放 |
| `channels.csv`、`groups.csv` | 计划至回复、发出前等待、发出后耗时，按通道和调度分组列分位数及最慢项 |
| `controls.csv` | 重排和替换的生效、重获授权、旧尝试退场、回复与观察时刻 |
| `pairs.csv` 及 `*_pairs.csv` | 同轮被测值减对照值，另列冷启动与稳定读取、HTTP 与 gRPC 的差异 |
| `intervals.csv`、`sensitivity.csv` | 标记相对于投放起点的客体系统采样区间，列出交叠请求数及未标记样本的重算结果 |

时延默认毫秒，`_s` 为秒，`_bytes` 和常驻内存为字节，`_mib` 为 MiB，CPU tick 的换算频率见 `build.json`。分位数取最近秩，最慢项下标从 0 起算。缺少稳态变化或对照未开读者时相关列留空。当前批次没有相应数据时省略该表。

系统诊断标记采样间隔超过 2 秒、UTC 相对原始单调时钟偏移超过 500 毫秒、客体 CPU 忙时占比至少 80%、I/O 等待或停顿至少 20%、内存停顿至少 10% 或新增换出。敏感性按计划至回复的区间交集计算，没有原定时刻的请求使用实际发出时刻。判定始终保留全量请求。WSL 计数只代表 Linux 一侧，不能据此断言宿主机空闲。
