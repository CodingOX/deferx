# #18 终态清理整改 · L1 与双库容器 GREEN 证据

日期：2026-12-25。JDK 17.0.15。权威 DDL：`docs/sql/deferx-mysql.sql` / `docs/sql/deferx-postgresql.sql`。

## 命令与退出码

```bash
# L1（exit 0）
JAVA_HOME=$(/usr/libexec/java_home -v 17.0.15) mvn test -B \
  -pl deferx-spring-boot-autoconfigure -am \
  -Dsurefire.failIfNoSpecifiedTests=false \
  -Dtest=DeferXCleanupUnitTest,DeferXWorkerAndRedisConfigTest

# 双库容器（exit 0）
JAVA_HOME=$(/usr/libexec/java_home -v 17.0.15) mvn test -B -Pcontainer-test \
  -pl deferx-spring-boot-autoconfigure -am \
  -Dsurefire.failIfNoSpecifiedTests=false \
  -Dtest=MySqlIssue12CleanupContainerTest,PostgresIssue12CleanupContainerTest
```

## 汇总（以归档 XML/TXT 原件为准）

| 测试类 | 结果 | 耗时 |
| --- | --- | --- |
| `DeferXCleanupUnitTest` | `8 / 0 / 0 / 0` | `0.286s` |
| `DeferXWorkerAndRedisConfigTest` | `11 / 0 / 0 / 0` | `1.787s` |
| `MySqlIssue12CleanupContainerTest`（MySQL 5.7.44, `linux/amd64`, driver 8.0.33, digest `4bc6bc...`） | `6 / 0 / 0 / 0` | `17.486s` |
| `PostgresIssue12CleanupContainerTest`（PostgreSQL 15.20, `linux/arm64`, driver 42.5.4, digest `dc4093...`） | `6 / 0 / 0 / 0` | `5.848s` |

## 执行计划与扫描量（300 非过期 + 8 过期行，`ANALYZE` 后）

- **MySQL 5.7.44**：`type=range`, `key=idx_deferx_task_finished`, `key_len=10`, `rows=8`
- **PostgreSQL 15.20**：`EXPLAIN (ANALYZE, BUFFERS)` 命中 `Bitmap Index Scan on idx_deferx_task_finished`，`actual rows=8`，`Execution Time: 0.042 ms`
