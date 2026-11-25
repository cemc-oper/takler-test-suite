# 贡献指南

## 贡献范围与准备

套件通过公开 API、客户端和真实作业产物验证 Takler 行为。新增场景应说明可观察的业务判据，不要把 Takler 内部实现细节复制成另一套单元测试。准备[开发环境](baseline.md)后，先运行与改动相关的现有用例建立基线，再修改代码。

普通用例变更通常只涉及 `catalog.toml`、一个用例目录和必要资产。修改 `run.py`、`reproduce.py` 或 `src/takler_test_suite/harness/` 前，先阅读[运行设施架构](architecture.md)，确认模块职责、资源所有权和清理路径。不要为单个用例把专有逻辑放入共享设施。

## 添加场景用例

1. 在 [`catalog.toml`](../../catalog.toml) 登记用例编号、分类、形态、难度、角色、能力、profile 和实现状态。沿用对应分类下已有条目的结构。
2. 在 `cases/<一级分类>/<二级分类>/<用例编号小写_名称>/case.py` 实现入口。例如 `DEF-001` 的目录以 `def_001_` 开头。
3. 在 `case.py` 的模块 docstring 中以用例编号开头，简要说明验证的公开行为和通过判据，例如关键状态、错误类别或业务输出。每个 executable 用例都必须在同目录提供 `README.md`，说明特殊前置条件、关键证据，以及排查和未覆盖范围；`L3/L4` 还必须包含场景步骤。通用运行命令由文档生成器产生，不要在 README 重复维护。
4. 离线用例定义 `run(evidence)`，使用 Takler 的公开构建 API。在线用例定义 `run(evidence, service)`，使用共享的 `LocalService` 和公开客户端。需要在服务启动前生成配置或检查依赖时，可定义 `prepare(evidence, service)`。
5. 记录用于判定结果的公开状态、业务输出和清理结果。使用 `evidence.record_checks()` 保存关键判据。场景专用脚本与模板可以放在用例目录中，跨用例共享的资产放在 `assets/`。
6. 执行目录校验、用例文档契约测试和新增用例。用例总览、分类索引及参考页在 Sphinx 构建时自动生成，不再手工编辑用例表格。共享运行设施的行为变更应在 `tests/` 添加回归测试，提交前按[检查清单](#提交前检查清单)验证。

在每个 `case.py` 末尾加入以下入口，支持在套件的 uv 环境中直接运行。

```python
if __name__ == "__main__":
    from takler_test_suite.harness.runner import main_case

    raise SystemExit(main_case(__file__))
```

在同一个 `case.py` 中集中编写流程定义。按实际发生顺序在 `run()` 中写出加载、上报、查询和等待等操作。把已取得的对象、快照或输出传给检查函数，在同一次采样上核对相关判据。简短的 `require()` 可以紧跟在操作之后。阶段证据在观察时保存，最终判据用 `evidence.record_checks()` 记录。

- `build_bunch()` 用公开 API 创建流程树，并保留构建时返回的节点和属性对象。`check_bunch()` 核对查找结果的对象身份、父子顺序、资源引用和初始状态。[DEF-001 源码](../../cases/definition/structure/def_001_flow_tree/case.py)
- `build_flow()` 返回一个 `Flow`。`run()` 导出定义，通过 `service.client("load", ...)` 调用真实 CLI，再取得一次公开快照交给 `check_loaded_nodes()`。[DPL-001 源码](../../cases/execution/deployment/dpl_001_load/case.py)
- `build_event_jobs(jobs)` 通过套件的 `Jobs` 设施为真实 Shell 作业配置脚本。`jobs.load()` 默认执行 `load` 和 `begin`。`run()` 使用 `jobs.action()` 上报事件，使用 `jobs.hold()` 检查状态在观察窗口内持续成立，再用 `jobs.phase()` 等待上下游同时活动。[DEP-002 源码](../../cases/scheduling/dependencies/dep_002_event_gate/case.py)

跨用例的运行设施位于 `src/takler_test_suite/harness/`，其中 `monitoring/` 提供 CAP-004 的监控负载、读者窗口和专项检查。用例通过 `takler_test_suite.harness` 导入设施，例如 `from takler_test_suite.harness.runtime import require`。入口脚本可直接从检出目录运行。模块边界和单次运行生命周期见[运行设施架构](architecture.md)。

## 用例文档规范

用例参考页有三类信息来源：

- `catalog.toml` 提供编号、标题、分类、难度、角色、能力、profile 和实现状态。
- `case.py` docstring 提供验证目标与通过判据，同时供 `run.py describe` 使用。
- 同目录 `README.md` 提供前置条件、阶段、证据和排错，不从实现代码反向猜测业务结论。

README 使用以下结构。标题中的编号必须与 catalog 一致，`前置条件` 和 `关键证据` 对所有 executable 用例必填，`场景步骤` 和 `排查与限制` 对 `L3/L4` 必填，简单用例也应尽量提供：

```markdown
# EXE-001 单任务真实执行

## 前置条件

说明额外组件、系统能力、真实作业、副作用和预计耗时。

## 场景步骤

1. 按公开行为说明阶段顺序和关键预期。
2. 区分预期业务失败与整个用例失败。

## 关键证据

- 列出真实的阶段 JSON、报告字段和日志，并说明如何解读。

## 排查与限制

说明常见分支、清理要求、敏感信息和未覆盖范围。
```

`验证目标与通过判据` 和 `运行` 是生成器保留章节，不要在 README 中重复添加。README 内的套件文档链接使用 `../../../../docs/source/<页面>.md`，这样在检出目录和生成页面中都能解析。

构建时，`src/takler_test_suite/case_docs.py` 校验所有 executable 用例并生成 `docs/source/_generated/`；该目录已忽略，不要手工编辑或提交。文档契约测试可单独运行：

```bash
uv run --locked --group test python -B -m pytest -q -s tests/test_case_docs.py
```

## 运行设施测试

在套件仓库根目录执行。完整设施测试需要[在线环境](baseline.md#在线用例的系统要求)，其中的服务测试会启动本轮拥有的本地服务，但不会执行完整交付 selection。

```bash
uv sync --locked --group test
uv run --locked --group test python -B -m pytest -q -s tests
uv run --locked --group test ruff check .
uv run --locked --group test ruff format --check .
```

设施测试使用 `tmp_path` 等隔离目录，不依赖开发机的固定运行目录或已有服务。涉及进程、线程和等待的新测试必须同时覆盖超时与清理，不得按进程名终止其他测试或用户进程。

## 设施与证据约束

- 服务、作业和读者只能操作本轮创建的资源；动态选择端口，所有外部等待都有有界超时，并在失败路径验证清理。
- 预期业务拒绝使用公开错误分类和输出判定；主机缺少依赖时使用 `EnvironmentBlocked`，不要把它记成业务通过。
- 报告字段变更要兼容已有消费者，并同步更新[报告参考](reports.md)和相关用例 README。
- 运行证据、真实凭据、私钥、原始敏感 checkpoint 和服务日志不得提交。`--runs-dir` 使用源码树外的私有目录，分享证据前先脱敏。
- 不用文档生成或设施测试的成功替代业务场景实测。说明验证范围时列出实际执行的用例、profile、客户端、传输和 `RUN_ID`。

## 构建文档

在套件仓库根目录执行。`docs` 组管理 Sphinx、PyData Sphinx Theme 和 MyST，与 Read the Docs 使用同一份锁文件。

```bash
uv run --locked --group docs sphinx-build -M html docs/source docs/build -E -a -W
python3 -B docs/check_links.py docs/build/html
```

首次仅构建文档时可用 `--only-group docs` 创建只含文档依赖的环境。构建会先校验 41 个 executable 用例的说明并生成参考页，再生成 HTML。在浏览器打开 `docs/build/html/index.html`。`-E -a` 避免缓存掩盖失效页面，`-W` 将 Sphinx 警告作为构建失败处理。

`docs/check_links.py` 检查所有生成 HTML 中的本地文件和片段锚点，包括主题静态资源；外部 HTTP 链接不属于这项离线检查。文档源文件和 Sphinx 配置位于 `docs/source/`，生成的用例源文件位于 Git 忽略的 `docs/source/_generated/`，HTML 和构建缓存位于 Git 忽略的 `docs/build/`。

## 提交前检查清单

```bash
python3 -B run.py validate
uv run --locked --group test python -B -m pytest -q tests
uv run --locked --group test ruff check .
uv run --locked --group test ruff format --check .
uv run --locked --group docs sphinx-build -M html docs/source docs/build -E -a -W
python3 -B docs/check_links.py docs/build/html
```

根据改动范围执行新增的或受影响的业务场景，并保留私有报告目录。纯文档改动无需声称重新验证了全部场景；运行器、共享 harness 或报告格式变更则应明确记录实际覆盖的场景组合。提交前还要检查 `git diff --check` 和 Git 状态，确认没有运行目录、生成源文件、虚拟环境或秘密被纳入提交。

## 提交与拉取请求

- 每个提交只包含本仓库中一个内聚改动，不混入无关格式化或生成产物。
- 提交标题使用英文和文本 gitmoji，例如 `:bug: Fix retry handling`；正文用列表说明行为变化。
- 拉取请求说明动机、行为变化和影响范围，列出实际执行的验证命令与结果。涉及可见 CLI/TUI 变化时附截图。
- 对未执行的场景、外部链接检查或平台组合明确标注“未运行”，不要用声明覆盖推断测试通过。
- 不在 issue、拉取请求或截图中粘贴私有证据、凭据和敏感路径；提供必要的脱敏摘要及可复现步骤。

## 持续校验

GitHub Actions 工作流 `.github/workflows/validate.yml` 在拉取请求、推送到 `main` 和手动触发时运行两个任务：

1. **Facility tests and lint**：把本仓库和 `cemc-oper/takler` 检出为相邻目录，使用锁文件安装 `test` 组，执行 catalog 校验、完整设施测试、Ruff lint 和格式检查。
2. **Documentation and local links**：只安装 `docs` 组，无缓存执行 Sphinx `-W` 构建，再检查所有本地 HTML 文件和片段锚点。

CI 使用 Python 3.12 和 Ubuntu 24.04。它不执行 46 项默认交付 selection，不运行容量长时用例或人工 TUI 演练，也不检查第三方网站可用性；这些仍需按[批量运行](batch.md)、[容量与多窗口监控](capacity.md)和[操作演练](operator-exercise.md)单独执行。Read the Docs 继续使用 `.readthedocs.yml` 中的同一份锁文件和警告即失败配置。
