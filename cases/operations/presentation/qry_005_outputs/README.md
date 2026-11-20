# QRY-005 实例输出定位与本地查看

## 前置条件

需要通用在线环境、真实本地 Shell 作业和客户端可访问的同一文件系统。用例执行并重排任务，产生两个 attempt 的输出，再测试缺失文件和无效查询范围；不验证远程文件传输服务。

## 场景步骤

1. 启动并放行旧 attempt，保存公开输出引用和本地文件内容。
2. 重排并运行新 attempt，确认新旧引用分别指向各自文件且内容匹配实例。
3. 通过公开查询定位并读取本地输出。
4. 删除指定测试输出或构造缺失文件条件，确认查看时报错；另测无效 scope 的分类拒绝。

## 关键证据

- `output-sources.json` 汇总公开引用、实际文件和内容来源。
- `old-active.json`、`new-active.json`、`final.json` 保存旧新实例的公开状态。
- `report.json` 的 `checks.attempt_specific_references`、`actual_local_output_read`、`missing_file_error`、`invalid_scope_rejected` 和 `remote_file_api` 对应各判据。
- `job-outputs.json`、`process-intervals.json` 用于核对两个真实 attempt 和进程退出。

## 排查与限制

缺失文件和无效范围的报错是预期路径。若读取到了错误内容，先按 attempt 对照输出引用，避免把路径复用误认为实例隔离。该用例的“本地查看”要求客户端与文件在同一文件系统，不承诺跨主机下载能力。
