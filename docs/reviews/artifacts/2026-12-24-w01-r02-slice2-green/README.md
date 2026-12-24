# W-01 / R-02 第二案纯 DB GREEN

冻结时间：2026-12-24。生产代码未改。首跑即绿，无独立 RED。

## 场景

并发 33、预置 40 条到期任务；首轮 `listDue` 绑定内部上限 `LIMIT=32`，不放行任何已开始的监听；下一轮 `LIMIT=1` 由领取循环补位。33 个监听进入后，独立连接看到 33 条 `PROCESSING`、7 条 `PENDING` 且 `attempts=0`。

## 原件

- `TEST-io.github.codingox.deferx.scheduler.MySqlW01R02InternalCapContainerTest.xml`
- `TEST-io.github.codingox.deferx.scheduler.PostgresW01R02InternalCapContainerTest.xml`

## 摘要（以原件为准）

| 方言 | suite | 用例 | LIMIT | 补位 | 快照 |
| --- | --- | --- | --- | --- | --- |
| MySQL 5.7.44 | 11.981s | 0.53s | `[32, 1]` | 5ms | pending=7 / processing=33 / success=0 |
| PostgreSQL 15.20 | 4.488s | 0.995s | `[32, 1]` | 19ms | pending=7 / processing=33 / success=0 |
