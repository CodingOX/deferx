# W-01 / R-03 Redis GREEN

冻结时间：2026-12-24。生产代码未改。首跑即绿，无独立 RED。

## 场景

并发 4、预置 20 条到期任务；Lua 首轮 `batch=4`，挡住四个监听后独立连接 4 条 `PROCESSING` / 16 条 `PENDING`、ZSET 剩 16。放行全部监听后须在 30s 扫描周期前排空到 20 条 `SUCCESS`，ZSET 剩 0，且放行后继续 Lua 弹出。

## 原件

- `TEST-io.github.codingox.deferx.scheduler.MySqlW01R03RedisDrainBacklogContainerTest.xml`
- `TEST-io.github.codingox.deferx.scheduler.PostgresW01R03RedisDrainBacklogContainerTest.xml`

## 摘要（以原件为准）

| 方言 | suite | 用例 | 排空 |
| --- | --- | --- | --- |
| MySQL 5.7.44 + Redis 6.2.24 | 12.945s | 0.653s | 172ms，`batches=[4, 1, 3, 2, 2, 2, 2, 2, 3, 2, 4]` `popsDelta=20` |
| PostgreSQL 15.20 + Redis 6.2.24 | 5.557s | 0.95s | 253ms，`batches=[4, 1, 3, 2, 2, 2, 2, 2, 2, 2, 4]` `popsDelta=20` |
