# Issue #19 C1 整改 GREEN 原始证据（C1-01～C1-05）

冻结时间：2026-12-25。JDK 17.0.15。权威 DDL：`docs/sql/deferx-mysql.sql` / `docs/sql/deferx-postgresql.sql`。

## 命令与结果

```bash
# 双库容器验收（纯 DB，SNAKE_CASE Web ObjectMapper，各 7/7）
JAVA_HOME=$(/usr/libexec/java_home -v 17.0.15) mvn test -B -Pcontainer-test \
  -pl deferx-spring-boot-autoconfigure -am \
  -Dsurefire.failIfNoSpecifiedTests=false \
  -Dtest=MySqlIssue11C1ContainerTest

JAVA_HOME=$(/usr/libexec/java_home -v 17.0.15) mvn test -B -Pcontainer-test \
  -pl deferx-spring-boot-autoconfigure -am \
  -Dsurefire.failIfNoSpecifiedTests=false \
  -Dtest=PostgresIssue11C1ContainerTest

# 全仓库 L1 回归与 Java 17 字节码核验
JAVA_HOME=$(/usr/libexec/java_home -v 17.0.15) mvn clean test -B
```

| 套件 | 环境 / 版本 | 结果 | 耗时 |
| --- | --- | --- | --- |
| `DeferXEventCodecC1Test` | JDK 17.0.15 | 20/20（0 failure/error/skip） | 0.017s |
| `DeferXWorkerUnitTest` | JDK 17.0.15 | 20/20（0 failure/error/skip） | 5.485s |
| `MySqlIssue11C1ContainerTest` | MySQL 5.7.44 (`linux/amd64`, driver 8.0.33, `docs/sql/deferx-mysql.sql`) | 7/7（0 failure/error/skip） | 13.433s |
| `PostgresIssue11C1ContainerTest` | PostgreSQL 15.20 (`linux/arm64`, driver 42.5.4, `docs/sql/deferx-postgresql.sql`) | 7/7（0 failure/error/skip） | 5.592s |
| 全仓 L1（`mvn clean test -B`） | `deferx-core` 1/1 · `autoconfigure` 112/112 · `starter` 4/4 | 117/117，bytecode `major version: 61` | 26.276s |

## 脱敏核验

检索两份双库容器 XML：`persisted=` / `decoded=` 零命中；`WARN` 日志仅记录 `taskId=... eventType=... reason=DECODE:IllegalStateException`。

## 原始文件

- `TEST-io.github.codingox.deferx.internal.event.DeferXEventCodecC1Test.xml`
- `TEST-io.github.codingox.deferx.internal.worker.DeferXWorkerUnitTest.xml`
- `TEST-io.github.codingox.deferx.scheduler.MySqlIssue11C1ContainerTest.xml`
- `TEST-io.github.codingox.deferx.scheduler.PostgresIssue11C1ContainerTest.xml`
