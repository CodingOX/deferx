# W-01 / R-02 第二案 Redis GREEN

冻结时间：2026-12-24。生产代码未改。首跑即绿，无独立 RED。

## 场景

并发 33、预置 40 条到期任务；Lua 首轮 `batch=32`，不放行任何已开始的监听；下一轮 `batch=1` 由循环补位。33 个监听进入后独立连接 33 条 `PROCESSING`、7 条 `PENDING`，ZSET 剩 7。本轮 `redisPopCount` 增量 = 33。

## 原件

- `TEST-io.github.codingox.deferx.scheduler.MySqlW01R02RedisInternalCapContainerTest.xml`
- `TEST-io.github.codingox.deferx.scheduler.PostgresW01R02RedisInternalCapContainerTest.xml`

## 摘要（以原件为准）

| 方言 | suite | 用例 | batch | 补位 | 快照 |
| --- | --- | --- | --- | --- | --- |
| MySQL 5.7.44 + Redis 6.2.24 | 15.615s | 1.02s | `[32, 1]` | 6ms | pending=7 / processing=33 / success=0 |
| PostgreSQL 15.20 + Redis 6.2.24 | 5.495s | 1.679s | `[32, 1]` | 9ms | pending=7 / processing=33 / success=0 |
