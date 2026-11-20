# PAR-002 模板、include 与脚本准备

## 前置条件

只需通用离线环境。用例在本轮私有目录创建带空格路径的模板和 include 文件，通过离线作业创建检查生成预览脚本，不启动服务，也不执行脚本中的 `touch`。

## 关键证据

- `report.json` 的 `checks.rendered_job` 给出唯一预览脚本的运行目录相对路径。
- `checks.include_sources`、`quoted_command`、`fixed_sample` 和 `undefined_rendered_empty` 分别核对 include 优先级、空格路径引用、固定样例和未定义变量。
- `checks.rejected` 记录缺失脚本、缺失 include 和模板语法错误的预期诊断。
- `attempt_id=null`、`try_no=0`、`script_executed=false` 确认预览没有分配运行身份或执行业务命令。

## 排查与限制

渲染失败时先区分模板源文件、include 解析和变量求值。运行目录中若出现额外 `.job*` 文件或业务 sentinel，说明预览越过了预期边界。本用例不验证服务部署后的脚本路径解析和真实 Shell 执行，后者由 `EXE-001` 等在线用例覆盖。
