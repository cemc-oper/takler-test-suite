# 用例目录

[`catalog.toml`](../../catalog.toml) 是用例元数据的唯一来源。下表和每个用例的参考页在 Sphinx 构建时自动生成；定义和参数用例使用 `--profile offline`，其余使用 `--profile local`。

目录说明当前检出的测试范围，不代表这些用例已在某个 Takler 版本上通过。运行方式见[快速开始](quickstart.md)，组合和结果解释见[命令行与退出码](cli.md)及[运行报告与证据](reports.md)。

```{include} _generated/coverage-body.md
```

```{toctree}
:maxdepth: 1
:hidden:
:glob:

_generated/cases/*
```
