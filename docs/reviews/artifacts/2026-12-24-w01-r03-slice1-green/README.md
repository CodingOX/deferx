# W-01 / R-03 纯 DB GREEN

冻结时间：2026-12-24。生产代码未改。首跑即绿，无独立 RED。

## 场景

并发 4、预置 20 条到期任务；首轮快照 4 条 `PROCESSING` / 16 条 `PENDING` 后放行全部监听。积压须在 30s 扫描周期前排空到 20 条 `SUCCESS`，且放行后继续发出 `listDue`。

## 原件

- `TEST-io.github.codingox.deferx.scheduler.MySqlW01R03DrainBacklogContainerTest.xml`
- `TEST-io.github.codingox.deferx.scheduler.PostgresW01R03DrainBacklogContainerTest.xml`

## 摘要（以原件为准）

| 方言 | suite | 用例 | 排空 |
| --- | --- | --- | --- |
| MySQL 5.7.44 | 11.947s | 0.507s | 160ms，`limits=[4, 1, 3, 2, 2, 2, 2, 2, 2, 2, 4]` |
| PostgreSQL 15.20 | 4.535s | 0.769s | 310ms，`limits=[4, 2, 2, 2, 2, 2, 2, 2, 2, 2, 4]` |
