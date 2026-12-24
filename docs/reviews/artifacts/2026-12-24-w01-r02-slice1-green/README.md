# W-01 / R-02 切片 1 GREEN（纯 DB · 并发 4 / 预置 20）

日期：2026-12-24

## 结论

生产领取循环已把 `listDue` 的 `LIMIT` 绑到本轮实际预留槽，还槽后下一轮 `LIMIT=1`。MySQL 5.7.44 与 PostgreSQL 15.20 首跑即绿。未改生产代码。没有独立 RED。

## 窗口

JDBC 探针记录领取循环线程上 `SELECT … status = 0 … LIMIT ?` 的绑定值。挡住最先进入的四个监听时：

- 独立连接：4 条 `PROCESSING`、16 条 `PENDING` 且未领取 `attempts=0`
- 首轮 `LIMIT = 4`
- 只放行其中一个完成后，第五个监听在扫描周期（30s）前进入
- 补位轮 `LIMIT = 1`
- 独立连接：1 条 `SUCCESS`、4 条 `PROCESSING`、15 条 `PENDING`

| 方言 | LIMIT | 补位耗时 | 首轮快照 | 补位快照 |
| --- | --- | --- | --- | --- |
| MySQL 5.7.44 | `[4, 1]` | 25ms | 16/4/0 | 15/4/1 |
| PostgreSQL 15.20 | `[4, 1]` | 68ms | 16/4/0 | 15/4/1 |

快照顺序为 `pending / processing / success`。

## 原件耗时（以 XML 为准）

| 方言 | suite | 用例 |
| --- | --- | --- |
| MySQL 5.7.44 | 11.845s | 0.365s `shouldCapFirstRoundToConcurrencyThenRefillOneSlotOnMysql57PureDb` |
| PostgreSQL 15.20 | 3.303s | 0.543s `shouldCapFirstRoundToConcurrencyThenRefillOneSlotOnPostgres15PureDb` |

## 未覆盖

- R-02 第一案 Redis 路径
- R-02 第二案（并发 33 / 内部上限 32）
- R-03～R-04
