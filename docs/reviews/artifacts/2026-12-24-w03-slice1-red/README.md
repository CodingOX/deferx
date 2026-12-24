# W-03 切片 1 RED

冻结时间：2026-12-24。JDK 17.0.15，`mvn test -Pcontainer-test`。

## 用例

- `MySqlW03ShutdownSkipsLateClaimHandoffContainerTest#shouldSkipHandoffForLateClaimCommitAfterShutdownGateOnMysql57`
- `PostgresW03ShutdownSkipsLateClaimHandoffContainerTest#shouldSkipHandoffForLateClaimCommitAfterShutdownGateOnPostgres15`

## 失败摘要（以 XML 原件为准）

两侧同型：`stop()` 对领取循环线程 `interrupt()`，测试侧 `doCommit` 栅栏 `CountDownLatch.await` 抛 `InterruptedException`，领取事务回滚。

断言：`迟到提交仍应消耗一次领取，保持 PROCESSING` expected `1` but was `0`（`status` 仍为 PENDING）。

MySQL 镜像 `mysql:5.7.44`；PostgreSQL `15.20`。

## 根因

领取提交尚未完成时关停打断循环线程，JDBC 短事务回滚；闸门关闭后的迟到提交无法落地，AC1 不成立。
