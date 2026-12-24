# DeferX V1 · W-01 / R-01～R-04 核验记录

2026-12-24 · 对应 GitHub Issue `#15`。本文只记录本机容器实测与回归锁，不替代 Worker 规格，不宣称 V1 整体通过，**不替代独立评审**。

## 结论

R-01～R-04 在 MySQL 5.7.44 与 PostgreSQL 15.20 的**纯 DB** 与 **Redis 6.2.24** 路径均已实测。**生产代码未改**：领取循环已是按条领取再交接、候选上限绑本轮预留槽、还槽补位、空查不因还槽自唤醒。本轮是回归锁，各切片**首跑即绿**，无独立 RED。

JDK 17.0.15。命令模板：

```bash
JAVA_HOME=$(/usr/libexec/java_home -v 17.0.15) mvn test -B -Pcontainer-test \
  -pl deferx-spring-boot-autoconfigure -am \
  -Dsurefire.failIfNoSpecifiedTests=false \
  -Dtest=<TestClass>
```

## 切片证据

| 切片 | 验收 | 纯 DB | Redis |
| --- | --- | --- | --- |
| R-01 逐条交接 | 第二条 `FOR UPDATE` 被挡时第一条已 `PROCESSING / attempts=1`、监听已进 | [slice1-green](artifacts/2026-12-24-w01-r01-slice1-green/) | [slice1-redis-green](artifacts/2026-12-24-w01-r01-slice1-redis-green/) |
| R-02 第一案 候选上限 | 并发 4 / 预置 20，首轮 4、补位 1 | [slice1-green](artifacts/2026-12-24-w01-r02-slice1-green/) | [slice1-redis-green](artifacts/2026-12-24-w01-r02-slice1-redis-green/) |
| R-02 第二案 内部上限 32 | 并发 33 / 预置 40，首轮 32、补位 1，快照 33 / 7 | [slice2-green](artifacts/2026-12-24-w01-r02-slice2-green/) | [slice2-redis-green](artifacts/2026-12-24-w01-r02-slice2-redis-green/) |
| R-03 排空积压 | 20 条在 30s 扫描周期前排空 | [slice1-green](artifacts/2026-12-24-w01-r03-slice1-green/) | [slice1-redis-green](artifacts/2026-12-24-w01-r03-slice1-redis-green/) |
| R-04 空查不自唤醒 | 排空后安静窗不再因还槽发出候选请求 | [slice1-green](artifacts/2026-12-24-w01-r04-slice1-green/) | [slice1-redis-green](artifacts/2026-12-24-w01-r04-slice1-redis-green/) |

R-01 Redis 源文件曾在归档后从工作区丢失，已按纯 DB 闸门 + Redis 接线重建，并复跑确认 `popsDelta=2`、事件次序 `first-commit → second-claim-blocked → listener-1-enter`。归档 XML 仍以首次 GREEN 原件为准。

夹具口径：证明 Redis 路径用本轮 `redisPopCount` 增量，不用 `dbFallbackScanCount==0` 反推。Lua POP 上限按 EVALSHA 的 `ARGV[2]`（`batch`）识别。

## 明确未验证

- Redis 故障矩阵（`#10`）
- 独立评审（本轮未交 Reviewer）
- V1 整体验收
