# W-03 切片 1 GREEN

冻结时间：2026-12-24。JDK 17.0.15，`mvn test -Pcontainer-test`。

## 用例

- `MySqlW03ShutdownSkipsLateClaimHandoffContainerTest#shouldSkipHandoffForLateClaimCommitAfterShutdownGateOnMysql57`
  - XML：`tests=1 failures=0 errors=0 time=15.526`；testcase `time=4.094`
- `PostgresW03ShutdownSkipsLateClaimHandoffContainerTest#shouldSkipHandoffForLateClaimCommitAfterShutdownGateOnPostgres15`
  - XML：`tests=1 failures=0 errors=0 time=8.125`；testcase `time=4.235`

镜像：`mysql:5.7.44`（linux/amd64）；`PostgreSQL 15.20`（linux/arm64）。

## 行为摘要（以 XML 原件为准）

闸门关闭后再放行迟到领取提交：

- A 提交后 `status=PROCESSING`、`attempts=1`，A 监听入口未进入
- 租约到期后独立恢复回 `PENDING`（`attempts` 仍为 1）
- B 再领 `attempts=2` 并进入监听；终态 `SUCCESS` 未在该次样本验证（最后快照仍为 `PROCESSING / finishedAt=null`）

## 生产改动

`DeferXWorker.stop()` 关停只 `running=false` + `wake()`，**不** `interrupt` 领取循环线程。领取提交后 `scanOnce` 见 `!running` 跳过交接。
