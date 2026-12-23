# RCV-007 新旧服务交接

## 前置条件

在 Linux 回环地址依次启动两个版本的配套服务。以普通用户运行，需要可用的 Linux pidfd 接口。Python 缺少封装时由套件调用 glibc。私有文件系统须实施 Unix 目录权限。使用本轮专用进程组、受控 Shell 作业和本地执行器。只在服务已停止、旧监听端口已释放后启动下一代。

## S4 与 S5 的历史组合

- 套件使用 S5 安装和原生 API 10。将 `SCENARIO_GO_CLIENT`、`SCENARIO_GO_PROBE` 和 `SCENARIO_GO_MONITOR` 分别指向 S5 的 Go CLI、查询探针和监控探针。
- `SCENARIO_S4_DIR` 下须有冻结的 API 9 安装 `env`，以及同版本的 `takler_client`、`query_probe` 和 `monitor_probe`。各程序均需使用绝对路径。套件会核对实际安装和留存摘要。
- `PRIVATE` 指向仓库外的新建目录，权限 0700。仅支持 local 的 Python/gRPC、Go/HTTP 配对。场景单独运行，未纳入 WSL 交付选择。不要与 `SCENARIO_CANCEL` 和 `SCENARIO_RECOVERY` 一起设置。

```bash
umask 077
unset SCENARIO_HANDOFF SCENARIO_RECOVERY SCENARIO_CANCEL
.venv/bin/python -B run.py --runs-dir "$PRIVATE" run RCV-007 --profile local --client python --transport grpc
.venv/bin/python -B run.py --runs-dir "$PRIVATE" run RCV-007 --profile local --client go --transport http
.venv/bin/python -B -m takler_test_suite.recovery.review_handoff "$PRIVATE/review.csv" "$PRIVATE"/rcv-007-*
```

## 场景步骤

### S4 与 S5 的 H01 至 H16

每次从全新的源服务开始，先保存作业还在排队的文件，再由唯一提交方实际启动原作业。源服务停止后，在副本上运行 S5 的只读交接检查。对允许核查或切换的结果，分别更改文件和外部证据，确认旧结论失效，最后重新检查原件。就绪的目标先保持暂停，只在核清并显式恢复后才允许派生竞争作业。回切时再次从头核对。

|编号|输入与预期|
|---|---|
|H01–H03|S4 停机，S5 从主文件、仅备份或损坏主文件加好备份启动。原身份上报可达，错误尝试被拒，放行后竞争者取得名额。|
|H04–H06|外部作业仍在运行，只给 S5 看受理前的文件。仅允许暂停核查。拒绝认领回报，待实际退出及证据核清后才允许提交。|
|H07–H09|S5 停机，没有未决事项。S4 不携带新记录，仍须以原身份回报并显式放行。|
|H10–H12|同样的三种缺项来源交给 S4 时均阻断。旧服务没有启动，S5 在独立副本上恢复原回报通道。|
|H13、H14|取消已被受理但进程未终止，拒绝降级。S5 重启不重复发送。原执行方终止原进程，核对内核退出和单次结算，再次保存后重新检查并回退。|
|H15、H16|两个方向分别拒绝最终保存失败的交接。保全上个可靠文件、失败退出和已应答的 Meter 变更。由源版本修复，再从头检查。|

## 关键证据

`trials.json` 与 `releases.json` 固定输入和程序，`matrix.json` 记录初次判定。每个格的 `observations.jsonl` 和 `receipt-versions/` 保留检查前后摘要、各版收据、启动与停止、申请、终止及放行顺序。`kernel-birth.json`、`kernel-exit.json`、`reports.jsonl` 和 `process-intervals.json` 关联进程、上报、占用与竞争者。`service-*-lifecycle.json` 关联每代实际加载的原生库、端口和退出记录。

复核器接收一份尚不存在的 CSV 路径和两个完整运行目录。每个客户端输出 16 个初次判定、2 个停机保存失败后的重新核对和 12 个回切。`target_boots` 为该次判定对应的目标启动次数。`last_uncovered_ms` 从已确认、未写入最终检查点的 Meter 上报计到服务退出，无法据此估计所有业务的最长损失区间。H13 与 H14 连续使用同一个原作业。

## 排查与限制

需要定位某行时另起目录，将 `SCENARIO_HANDOFF` 设为 H01 至 H16，任选 H13 或 H14 均连续运行两行。取消设置后才能跑完整组。提交等待 15 秒，取消请求等待 12 秒，竞争作业的阶段等待 40 秒，子命令沿用套件控制超时。超时后保留现场，检查执行方收据、目标是否取得提交权和服务退出情况。单行调试不能拼成完整组。

只读检查在未监听的临时树上解析副本，可能记录文件地址与临时树不同。按代核对实际服务的监听地址、原客户端、所选文件和原作业上报。服务日志中的地址不匹配需要单独排查。

原件、作业脚本和凭据只留在私有目录，导出只含计数、摘要和判定。检查程序没有转交调度权的能力。拒绝交接时必须维持原端或双方停止派生的状态。该演练只覆盖受控本地执行器，不能据此推断生产队列权限或跨主机接管能力。


## S5 与 S6 双向交接

在两个独立的 CPython 3.14 环境验证。`SCENARIO_S5_DIR` 和 `S6_DIR` 各自包含 `env/`、`takler_client`、`query_probe`、`monitor_probe`。旧服务使用 S5 原主包和 Core 0.1.5，新服务使用 S6 交付主包和 Core 0.1.6。两端均无独立 Summary。将套件以可编辑方式安装到两个环境。由 S6 的解释器执行离线核验，两个服务的 API 都是 10。

- `SCENARIO_S6_CHECKOUT` 指向独立信任的服务仓库，须包含 `native/tests/s5-release.json`、`native/tests/s6-release.json` 和 `scripts/check_offline_release.py`。`SCENARIO_S6_MEDIA` 指向私有交付目录，含 `linux-x86_64/` 与 `rollback/`。使用绝对路径。清单父目录权限 0700，文件权限 0600。
- 套件从可信记录核验整套介质及实际安装的文件、Go 程序、命令入口和 Core 动态库。每次交接都检查源、目标两份清单摘要和实际构建。源服务仍在运行时不执行离线检查。目标从核准副本启动后须先验证恢复暂停。停止、修复、批准及回切都有独立记录。
- `PRIVATE` 使用仓库外一个新的 0700 目录。两次整组运行各自有 12 个分支、12 个受控竞争者，禁止用单项调试结果拼接。需要定位时可将 `SCENARIO_HANDOFF` 设成 P01 至 P12 之一。

```bash
umask 077
unset SCENARIO_RECOVERY SCENARIO_CANCEL
export SCENARIO_HANDOFF=S6 SCENARIO_S5_DIR SCENARIO_S6_CHECKOUT SCENARIO_S6_MEDIA
export SCENARIO_GO_CLIENT="$S6_DIR/takler_client"
export SCENARIO_GO_PROBE="$S6_DIR/query_probe"
export SCENARIO_GO_MONITOR="$S6_DIR/monitor_probe"
py="$S6_DIR/env/bin/python"
"$py" -B run.py --runs-dir "$PRIVATE" run RCV-007 --profile local --client python --transport grpc
"$py" -B run.py --runs-dir "$PRIVATE" run RCV-007 --profile local --client go --transport http
"$py" -IB -m takler_test_suite.recovery.review_handoff --s6-checkout "$SCENARIO_S6_CHECKOUT" "$PRIVATE/review.csv" "$PRIVATE"/rcv-007-*
```

| S5 到 S6 | S6 到 S5 | 要求 |
| --- | --- | --- |
| P01–P03 | P07–P09 | 分别使用主文件、仅备份和主文件损坏时的备份。核对原尝试、上报、占用和竞争者 |
| P04 | P10 | 在途作业缺失，只能暂停核查。拒绝无绑定的回报，取得真实进程终态及收据后处置 |
| P05 | P11 | 制造最终保存失败，保留旧可靠文件。禁止目标接管，由原版本在副本上恢复，补回变更，重新保存并完整核查 |
| P06 | P12 | 外部执行方已受理取消时禁止交权。原版本重启后验证只发送一次，确认退出和结算，再检查是否可转移 |

每个分支还要从目标回到来源，复核终态和名额。输出中的 `source_release`、`target_release` 与 `source_build`、`target_build` 共同识别本次交接。`blocked` 时目标启动数必须是 0。`protected_only` 只允许核证，不能直接提交。
