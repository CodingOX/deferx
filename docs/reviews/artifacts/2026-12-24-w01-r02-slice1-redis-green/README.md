# W-01 / R-02 切片 1 GREEN（Redis 6.2.24 · 并发 4 / 预置 20）

日期：2026-12-24

## 结论

生产领取循环已把 Redis Lua `POP` 的 `batch` 绑到本轮实际预留槽，还槽后下一轮 `batch=1`。MySQL 5.7.44 + Redis 6.2.24 与 PostgreSQL 15.20 + Redis 6.2.24 探针修正后即绿。未改生产代码。没有独立生产 RED。

夹具第一次把 `eval(byte[] script)` 当唯一入口，Spring Data Redis 在脚本已缓存后走 `evalSha(String sha, …)`，探针漏记 `batch`。改成按 POP 参数个数（1 KEY + cutoff + batch）识别后复跑通过。

## 窗口

Lua 探针记录领取循环线程上 `EVALSHA` 的 `ARGV[2]`（batch）。挡住最先进入的四个监听时：

- 独立连接：4 条 `PROCESSING`、16 条 `PENDING` 且未领取 `attempts=0`
- ZSET 剩余 16 个成员
- 本轮 `redisPopCount` 增量 = 4，Lua `batch = 4`
- 只放行其中一个完成后，第五个监听在扫描周期（30s）前进入
- 补位轮 `batch = 1`，累计 `redisPopCount` 增量 = 5
- ZSET 剩余 15 个成员
- 独立连接：1 条 `SUCCESS`、4 条 `PROCESSING`、15 条 `PENDING`

| 方言 | Lua batch | popsDelta | 补位耗时 | 首轮快照 | 补位快照 |
| --- | --- | --- | --- | --- | --- |
| MySQL 5.7.44 + Redis 6.2.24 | `[4, 1]` | 5 | 20ms | 16/4/0 | 15/4/1 |
| PostgreSQL 15.20 + Redis 6.2.24 | `[4, 1]` | 5 | 53ms | 16/4/0 | 15/4/1 |

快照顺序为 `pending / processing / success`。

## 原件耗时（以 XML 为准）

| 方言 | suite | 用例 |
| --- | --- | --- |
| MySQL 5.7.44 + Redis 6.2.24 | 12.498s | 0.415s `shouldCapFirstLuaPopToConcurrencyThenRefillOneSlotOnMysql57Redis62` |
| PostgreSQL 15.20 + Redis 6.2.24 | 5.337s | 0.774s `shouldCapFirstLuaPopToConcurrencyThenRefillOneSlotOnPostgres15Redis62` |

## 未覆盖

- R-02 第二案（并发 33 / 内部上限 32）
- R-03～R-04
