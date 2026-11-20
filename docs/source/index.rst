Takler Test Suite 文档
======================

Takler Test Suite 通过公开 API 和客户端验证 `Takler <https://github.com/cemc-oper/takler>`_ 的工作流行为。
套件提供离线定义检查、使用本地服务和真实作业的在线测试，以及 CLI/TUI 操作演练。
每次自动运行都会保存独立报告和证据，供结果判定、复查与排错。

第一次使用
----------

#. 按 :doc:`baseline` 准备相邻的 Takler 源码、Python 环境和在线用例所需的系统组件。
#. 按 :doc:`quickstart` 先运行无需服务的 ``DEF-001``，再运行真实 Shell 作业用例 ``EXE-001``。
#. 按 :doc:`reports` 打开本轮 ``report.json``，确认用例判据和清理结果。

按任务查找
----------

* **查找或了解用例**：:doc:`coverage` 按功能列出用例；``run.py describe`` 显示单个用例的目标、判据和运行命令。
* **选择命令和参数**：:doc:`cli` 说明目录校验、单用例运行、报告查询、profile、客户端/传输组合和退出码。
* **配置外部组件和超时**：:doc:`configuration` 汇总环境变量、路径要求以及容量配置入口。
* **运行失败或需要清理**：先查看 :doc:`reports`，再按 :doc:`troubleshooting` 定位环境、服务、客户端和证据问题。
* **批量执行交付场景**：:doc:`batch` 介绍 selection、并发、中断和 ``summary.json``。
* **观察真实 CLI/TUI**：:doc:`operator-exercise` 提供独立人工演练入口。
* **执行容量与监控测试**：:doc:`capacity` 说明负载、资源要求、专项测量和容量证据。
* **添加场景或修改运行设施**：:doc:`contributing` 介绍目录约定、检查清单和持续校验；:doc:`architecture` 说明 harness 模块边界、资源所有权和清理生命周期。

.. note::

   用例目录描述当前检出提供哪些测试，不代表这些用例已在某个 Takler 版本上通过。
   单次结果以该轮的 ``report.json`` 为准，批量结果以 ``summary.json`` 为准。

文档目录
--------

.. toctree::
   :maxdepth: 2

   guide
   scenarios
   architecture
   contributing
