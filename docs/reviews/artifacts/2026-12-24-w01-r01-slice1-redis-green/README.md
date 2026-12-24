# W-01 / R-01 切片 1 GREEN（Redis 6.2.24）

日期：2026-12-24

## 结论

与纯 DB 同窗：Lua 弹出后仍按条领取再交接。MySQL 5.7.44 + Redis 6.2.24 与 PostgreSQL 15.20 + Redis 6.2.24 首跑即绿（夹具曾误用启动空扫的 `dbFallbackScanCount==0`，修正为按本轮 `redisPopCount` 增量证明 Lua 路径后转绿）。未改生产代码。

## 窗口

启动前独立观测连接确认两条 ZSET 成员齐全。领取循环线程上第二条 `FOR UPDATE` 被挡住（SQL 尚未发出）时：

- 独立连接：第一条 `PROCESSING / attempts=1`，第二条 `PENDING / attempts=0`
- 第一条监听已进入，第二条监听未进入
- 本轮 `redisPopCount` 增量 = 2（Lua 一次弹出两条；不能把启动空扫的 DB 兜底当成 Redis 路径）
- 事件次序（双库相同）：`first-commit` → `second-claim-blocked` → `listener-1-enter`

`dbFallbackScanCount=1` 来自上下文启动时空队列的一次兜底扫描，不是本轮候选来源。

## 原件耗时（以 XML 为准）

| 方言 | suite | 用例 |
| --- | --- | --- |
| MySQL 5.7.44 + Redis 6.2.24 | 12.515s | 0.252s `shouldHandoffFirstClaimBeforeSecondDbLockOnMysql57Redis62` |
| PostgreSQL 15.20 + Redis 6.2.24 | 4.074s | 0.243s `shouldHandoffFirstClaimBeforeSecondDbLockOnPostgres15Redis62` |

归档后源文件曾从工作区丢失，已按纯 DB 闸门 + Redis 接线重建，并复跑确认 `popsDelta=2`、事件次序不变。归档 XML 仍以本目录首次 GREEN 原件为准。
