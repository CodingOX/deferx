# C1 切片 4 GREEN · 双库 4/4（匹配键 / 错键 / 同键去重+按键定位 / 旧 JSON 缺可选字段）

冻结时间：2026-12-24。JDK 17.0.15。权威 DDL：`docs/sql/deferx-mysql.sql` / `docs/sql/deferx-postgresql.sql`。

本目录是补齐 AC1 剩余断言后的 **4/4** 原件。2/2 首轮见 `../2026-12-24-c1-slice3-green/`。

## 原件

- `TEST-io.github.codingox.deferx.scheduler.MySqlIssue11C1ContainerTest.xml`
- `TEST-io.github.codingox.deferx.scheduler.PostgresIssue11C1ContainerTest.xml`

## 摘要（以原件为准）

| 方言 | tests | suite | 用例耗时 |
| --- | --- | --- | --- |
| MySQL 5.7.44 | 4 | 14.276s | 缺可选字段 0.305s / 匹配键 0.283s / 错键 2.041s / 同键去重+按键定位 0.151s |
| PostgreSQL 15.20 | 4 | 6.702s | 缺可选字段 0.313s / 匹配键 0.328s / 错键 2.045s / 同键去重+按键定位 0.250s |

命令：

```bash
JAVA_HOME=$(/usr/libexec/java_home -v 17.0.15) mvn test -B -Pcontainer-test \
  -pl deferx-spring-boot-autoconfigure -am \
  -Dsurefire.failIfNoSpecifiedTests=false \
  -Dtest=MySqlIssue11C1ContainerTest
# PostgreSQL 对照换 PostgresIssue11C1ContainerTest
```

无独立产品 RED：断言补齐后双库首跑即绿。错键用例日志含 `事件业务标识与任务行 business_key 不一致`，监听计数保持 0，行仍 PROCESSING。
