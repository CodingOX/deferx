# W-01 / R-01 切片 1 GREEN（纯 DB）

日期：2026-12-24

## 结论

生产领取循环已按「领一条、交接一条」执行（`scanOnce` 在 `claim` 提交后立刻 `generation.execute`，再进入下一条 `FOR UPDATE`）。本片**没有独立 RED**：MySQL 5.7.44 与 PostgreSQL 15.20 首跑即绿。未改生产代码。

## 窗口

JDBC 代理挡住领取循环线程上的**第二条** `FOR UPDATE`（SQL 尚未发出）时：

- 独立连接：第一条 `PROCESSING / attempts=1`，第二条 `PENDING / attempts=0`
- 第一条监听已进入，第二条监听未进入
- 事件次序（双库相同）：`first-commit` → `second-claim-blocked` → `listener-1-enter`

`second-claim-blocked` 早于 `listener-1-enter` 符合异步交接：领取线程在提交后立刻发起第二条锁，执行池并发进入监听。规格要求的是挡住第二条 DB 领取时第一条**能**进入监听，不是生产必须等监听返回。

## 原件耗时（以 XML 为准）

| 方言 | suite | 用例 |
| --- | --- | --- |
| MySQL 5.7.44 | 11.306s | 0.208s `shouldHandoffFirstClaimBeforeSecondDbLockOnMysql57PureDb` |
| PostgreSQL 15.20 | 4.056s | 0.215s `shouldHandoffFirstClaimBeforeSecondDbLockOnPostgres15PureDb` |

## 未覆盖

- R-01 Redis 路径见 `docs/reviews/artifacts/2026-12-24-w01-r01-slice1-redis-green/`
- R-02～R-04
