# W-01 / R-04 Redis GREEN

冻结时间：2026-12-24。生产代码未改。首跑即绿，无独立 RED。

## 场景

并发 4、预置 20 条到期任务走 Redis Lua POP 排空后，空查不得因还槽自唤醒。`scan-interval=30s`。排空后 4s 安静窗：`popsDelta` 不再增加，额外 Lua POP 次数 ∈ [0, 1]。

## 原件

- `TEST-io.github.codingox.deferx.scheduler.MySqlW01R04RedisEmptyScanDoesNotSelfWakeContainerTest.xml`
- `TEST-io.github.codingox.deferx.scheduler.PostgresW01R04RedisEmptyScanDoesNotSelfWakeContainerTest.xml`

## 摘要（以原件为准）

| 方言 | suite | 用例 | 空窗 |
| --- | --- | --- | --- |
| MySQL 5.7.44 + Redis 6.2.24 | 17.056s | 4.611s | `batches=[4,2,2,2,2,2,2,2,2,2,4]` `popsDelta=20` 排空 174ms，`extraBatchesAfterDrain=0` |
| PostgreSQL 15.20 + Redis 6.2.24 | 9.459s | 4.88s | `batches=[4,1,3,2,2,2,2,2,2,2,4]` `popsDelta=20` 排空 255ms，`extraBatchesAfterDrain=0` |
