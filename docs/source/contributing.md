# 贡献指南

## 添加场景用例

1. 在 [`catalog.toml`](../../catalog.toml) 登记用例编号、分类、形态、难度、角色、能力、profile 和实现状态。沿用对应分类下已有条目的结构。
2. 在 `cases/<一级分类>/<二级分类>/<用例编号小写_名称>/case.py` 实现入口。例如 `DEF-001` 的目录以 `def_001_` 开头。
3. 在 `case.py` 的模块 docstring 中以用例编号开头，简要说明验证的公开行为和通过判据，例如关键状态、错误类别或业务输出。每个 executable 用例都必须在同目录提供 `README.md`，说明特殊前置条件、关键证据，以及排查和未覆盖范围；`L3/L4` 还必须包含场景步骤。通用运行命令由文档生成器产生，不要在 README 重复维护。
4. 离线用例定义 `run(evidence)`，使用 Takler 的公开构建 API。在线用例定义 `run(evidence, service)`，使用共享的 `LocalService` 和公开客户端。需要在服务启动前生成配置或检查依赖时，可定义 `prepare(evidence, service)`。
5. 记录用于判定结果的公开状态、业务输出和清理结果。使用 `evidence.record_checks()` 保存关键判据。场景专用脚本与模板可以放在用例目录中，跨用例共享的资产放在 `assets/`。
6. 执行目录校验、用例文档契约测试和新增用例。用例目录及参考页在 Sphinx 构建时自动生成，不再手工编辑用例表格。共享运行设施的行为变更应在 `tests/` 添加回归测试。

跨用例的运行设施位于 `src/takler_test_suite/harness/`，其中 `monitoring/` 提供 CAP-004 的监控负载、读者窗口和专项检查。用例通过 `takler_test_suite.harness` 导入设施，例如 `from takler_test_suite.harness.runtime import require`。入口脚本可直接从检出目录运行。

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

在套件仓库根目录执行。完整设施测试需要[在线环境](baseline.md#在线用例的系统要求)。

```bash
uv sync --locked --group test
uv run --locked --group test python -B -m pytest -q -s tests
uv run --locked --group test ruff check .
uv run --locked --group test ruff format --check .
```

## 构建文档

在套件仓库根目录执行。`docs` 组管理 Sphinx、PyData Sphinx Theme 和 MyST，与 Read the Docs 使用同一份锁文件。

```bash
uv run --locked --group docs sphinx-build -M html docs/source docs/build -W
```

首次仅构建文档时可用 `--only-group docs` 创建只含文档依赖的环境。构建会先校验 41 个 executable 用例的说明并生成参考页，再生成 HTML。在浏览器打开 `docs/build/html/index.html`。`-W` 将 Sphinx 警告作为构建失败处理。文档源文件和 Sphinx 配置位于 `docs/source/`，生成的用例源文件位于 Git 忽略的 `docs/source/_generated/`，HTML 和构建缓存位于 Git 忽略的 `docs/build/`。
