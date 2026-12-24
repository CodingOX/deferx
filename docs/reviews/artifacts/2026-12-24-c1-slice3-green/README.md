# C1 切片 3 GREEN · 双库匹配键消费 / 错键不得进监听

冻结时间：2026-12-24。JDK 17.0.15。权威 DDL：`docs/sql/deferx-mysql.sql` / `docs/sql/deferx-postgresql.sql`。

本目录是 **2/2 首轮**原件（匹配键 SUCCESS / 错键不进监听）。后续补齐同键去重、按键定位、旧 JSON 缺可选字段的 4/4 原件见 `../2026-12-24-c1-slice4-green/`。

## 原件

- `TEST-io.github.codingox.deferx.scheduler.MySqlIssue11C1ContainerTest.xml`
- `TEST-io.github.codingox.deferx.scheduler.PostgresIssue11C1ContainerTest.xml`

## 摘要（以原件为准）

| 方言 | tests | suite |
| --- | --- | --- |
| MySQL 5.7.44 | 2 | 13.888s |
| PostgreSQL 15.20 | 2 | 6.444s |

命令：

```bash
JAVA_HOME=$(/usr/libexec/java_home -v 17.0.15) mvn test -B -Pcontainer-test \
  -pl deferx-spring-boot-autoconfigure -am \
  -Dsurefire.failIfNoSpecifiedTests=false \
  -Dtest=MySqlIssue11C1ContainerTest
# PostgreSQL 对照换 PostgresIssue11C1ContainerTest
```

无独立产品 RED：生产代码在切片 1/2 已落地，本轮容器首跑即绿。
