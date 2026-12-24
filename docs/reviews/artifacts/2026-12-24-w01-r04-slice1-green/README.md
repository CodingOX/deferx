# W-01 / R-04 纯 DB GREEN

冻结时间：2026-12-24。生产代码未改。首跑即绿，无独立 RED。

## 场景

并发 4、预置 20 条到期任务排空后，空查不得因还槽自唤醒。`scan-interval=30s`。排空后进入空 `listDue`，再观察 4s（远短于扫描周期）不得再发 `listDue`。

## 原件

- `TEST-io.github.codingox.deferx.scheduler.MySqlW01R04EmptyScanDoesNotSelfWakeContainerTest.xml`
- `TEST-io.github.codingox.deferx.scheduler.PostgresW01R04EmptyScanDoesNotSelfWakeContainerTest.xml`

## 摘要（以原件为准）

| 方言 | suite | 用例 | 空窗 |
| --- | --- | --- | --- |
| MySQL 5.7.44 | 16.089s | 4.543s | `emptyLimits=[2, 4]`，`queriesAtDrain=11`，安静窗后再查仍 11 |
| PostgreSQL 15.20 | 8.699s | 4.803s | `emptyLimits=[2, 4]`，`queriesAtDrain=11`，安静窗后再查仍 11；排空 309ms |
