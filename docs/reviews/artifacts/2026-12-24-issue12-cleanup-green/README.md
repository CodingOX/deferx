# Issue #12 终态分批清理 GREEN

冻结时间：2026-12-24。JDK 17.0.15。权威 DDL：`docs/sql/deferx-mysql.sql` / `docs/sql/deferx-postgresql.sql`。

清理验证用夹具终态行，不依赖 `#9` C2 重试路径。

## 原件

- `TEST-io.github.codingox.deferx.scheduler.MySqlIssue12CleanupContainerTest.xml`
- `TEST-io.github.codingox.deferx.scheduler.PostgresIssue12CleanupContainerTest.xml`

## 摘要（以原件为准）

| 方言 | suite | 4 用例 |
| --- | --- | --- |
| MySQL 5.7.44 | 12.479s | 0.082s / 0.626s / 0.154s / 0.093s |
| PostgreSQL 15.20 | 4.867s | 0.211s / 0.466s / 0.162s / 0.164s |

双库 `EXPLAIN` 均命中 `idx_deferx_task_finished`（PG 为 `Index Only Scan using idx_deferx_task_finished`）。

## 行为锁

- 过期 SUCCESS / CANCELLED 删除；`failed-retention=never` 不查 FAILED；等于 cutoff 保留；PENDING / PROCESSING / 等待重试保留。
- 单批请求上限固定 32，不随剩余行缩水；单轮上限 256。
- 重复 `deleteFinished` 允许影响 0 行；两清理器并发合计删干净。
- `finished_at` 随终态提交写入，回滚后仍空；等待重试无终态时间。
