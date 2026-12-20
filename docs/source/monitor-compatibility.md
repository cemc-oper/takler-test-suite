# 监控兼容矩阵

这组验证在同一台 Linux 主机运行新旧服务、新旧客户端、Python 和 Go、gRPC 和 HTTP 的全部 16 种组合。每格分别启动 QRY-002、QRY-003 和入口检查三个独立进程。每个进程使用自己的本机服务、鉴权文件、客户端、临时端口及检查点。服务、查询、控制命令、child 回调都实际运行。定义生成和报告读取使用当前套件。

## 准备两套版本

旧版取套件 `assets/full_monitor/qualification.toml` 中的四项构建来源。保留旧 Python 环境和原生模块，校验服务 API 8 及二进制摘要。在私有目录 `$old` 中准备 `venv/bin/python`、同目录的 `takler-server`、`takler-client-py` 和两份 Go 程序。不要把旧的原生库放入当前环境。历史候选使用原生服务 API 9，恢复保护版本使用 API 10。两者都支持完整监控。

在每个 Go 检出根目录构建，`out` 分别指向旧制品和候选制品目录，`suite` 为套件绝对路径。无 Git 信息的归档目录须给 make 传入 `COMMIT`。两版的查询探针入口源文件相同，各自链接本版本的客户端包。

```sh
umask 077
make all BIN_PATH="$out"
go build -trimpath -o "$out/query_probe" "$suite/assets/query_probe.go"
"$out/takler_client" --version
go run "$suite/assets/full_monitor/check_v1.go" < "$service/tests/protocol/fixtures/legacy_capabilities.json"
```

最后一条命令在两个 Go 源码目录分别使用当前服务仓库提供的 v1 能力样例，要求原文通过并拒绝附加 `monitor_v1` 键。仅在候选 Go 仓库构建常驻读者。

```sh
go build -trimpath -o "$out/monitor_probe" ./internal/monitorprobe
```

两个 Python 环境也要分别执行正反例，`python_bin` 为相应的解释器绝对路径。只向解码器提交本机样例。

```sh
"$python_bin" -I -B - "$service/tests/protocol/fixtures/legacy_capabilities.json" <<'PY'
import json
from pathlib import Path
import sys
from takler.protocol.query_v1 import decode_query_document
from takler.protocol.wire import WireError

raw = Path(sys.argv[1]).read_bytes()
decode_query_document(raw, expected="capabilities")
try:
    decode_query_document(json.dumps({**json.loads(raw), "monitor_v1": True}), expected="capabilities")
except WireError:
    pass
else:
    raise AssertionError("unknown capability accepted")
PY
```

## 执行和复算

从套件根目录执行。这里 `candidate` 指向候选制品目录。三组目录均需是新路径。保留 `builds.json`、服务审计和原始记录用于私下重算。公开时只取复核后的计数表，终端原图、进程参数、临时文件、服务和读者标识均留在私有目录中。

```sh
umask 077
runs=$(mktemp -d)
export SCENARIO_GO_CLIENT="$candidate/takler_client"
export SCENARIO_GO_PROBE="$candidate/query_probe"
export SCENARIO_GO_MONITOR="$candidate/monitor_probe"
for check in QRY-002 QRY-003 WIRE
do
    .venv/bin/python -B -m takler_test_suite.harness.monitoring.compatibility \
        --legacy-dir "$old" --case "$check" --runs-dir "$runs/$check" --jobs 4 || exit 1
done
.venv/bin/python -B -m takler_test_suite.harness.monitoring.compatibility_report \
    --sessions "$runs/QRY-002" --snapshots "$runs/QRY-003" \
    --wire "$runs/WIRE" --output "$runs/compatibility.csv"
```

`--jobs` 只控制相互隔离的兼容性验证，默认串行。容量矩阵另按冻结顺序串行执行。进程返回非零时保留该组和失败样本。使用新的目录重新执行受影响的整组。

## 如何判断结果

- QRY-002 保留真实续页过期时间。记录提交与 Init 之间的同一尝试、持续轮询的视图、重连和替换。生产者的 Complete 先于 child 命令退出，故先观察下游已提交和生产者进程已退出，再开放下游脚本。两个受控脚本按实测进程上下界均为峰值一。资格判断仍由依赖触发。
- QRY-003 按冻结版本核对 303 个节点和 90,011 字节宽值。强制走取消、失效与超预算分支。检查终端完成记录和真实的作业上报。
- WIRE 检查能力响应、摘要、选中详情、有限次数同步、缺失范围和错误凭据。按语言和传输分别以旧服务配旧客户端为基准。命令行输出仅替换动态时间、会话标识与回环端口，保留版本号、树行、错误、退出码。
- 新客户端遇到旧服务时，监控请求必须明确返回不支持，且确认旧能力响应有效。只有这种情况允许新版 TUI 显示带采样时间的兼容视图。新服务与新客户端还须通过全部七个监控操作。两次安装对照同实例、同树版本的独立完整导出，先验证 288,000 字节宽值的 v1 分块引用和摘要，再比较实际六组字段。历史 CAP-004 和基线测量显式使用旧查询路径。新版 TUI 兼容测试使用正常能力协商。这里使用真实 Textual 组件和客户端，独立伪终端故障验证另行执行。

## 两端都支持完整监控时的恢复验证

这组命令独立比较 API 9 和 10。使用 Linux 普通用户安装、OpenSSL、两个独立 Python 环境及各自的 Go CLI、查询与监控探针。`s4` 指向按 `assets/recovery/s4.json` 核验的安装根目录，含 `env/bin/python`、同一环境中的两条命令、`takler_client`、`query_probe` 和 `monitor_probe`。上面的三个 `SCENARIO_GO_*` 变量均应指向新安装。先核实当前套件实际加载的服务和原生库，再从套件根目录运行。

```bash
umask 077
runs=$(mktemp -d)
.venv/bin/python -B -m takler_test_suite.recovery.compatibility \
    --legacy-dir "$s4" --runs-dir "$runs/versions"
.venv/bin/python -B -m takler_test_suite.recovery.review_versions \
    "$runs/versions" "$runs/versions.csv"
```

- 仍有 16 格，每格按客户端版本选择 Python 解释器与 Go 程序。逐格核查 QRY-002、QRY-003 与 WIRE，同一读者连续安装两个版本。保留历史 v1 命令输出，旧 Monitor 能使用完整视图。旧版不需要安装套件。
- WIRE 额外启动一次恢复。原作业在外部运行，保持原凭据和额度。旧客户端连接新服务时，单独恢复被拦截。新客户端连接旧服务时，六条管理入口明确报告缺少能力，不发其他控制命令。新端配对时还检查清单过期、无效游标、冒用凭据、操作查回、取消结算和错误尝试拒绝。
- 新端配对的四格另做 TLS。受信连接应可用，不受信任的证书退出 4，失效的操作员凭据退出 1。轮换后原批准失效，重新批准并单独恢复才生效。逐项复查真实服务起停、端口及审计顺序。
- 留存整批原件，包括首次失败。仅共享导出的计数表。原件含回报口令、独立执行端记录、命令与终端输出，不能当作公开工单附件。
