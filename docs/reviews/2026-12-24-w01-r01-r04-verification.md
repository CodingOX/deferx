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

- Redis 故障矩阵（`#10`，后续已单独实测）
- 独立评审（2026-12-24 首轮未交 Reviewer；2026-12-25 见下方 `#17` 整改复测节）
- V1 整体验收

## `#17` 独立评审整改复测（2026-12-25）

针对 Issue `#17` 只读评审提出的 `R17-01～R17-07`（5 P1 + 2 P2），补齐只读空闲等待诊断回调与公共探针 `W01R0xProbeSupport`，升级 R-01～R-04 全部 20 个容器测试类（共 28 个用例），结果归档于 [2026-12-25-issue17-r01-r04-fix-green](artifacts/2026-12-25-issue17-r01-r04-fix-green/)（20 XML / 20 TXT，`28 / 0 / 0 / 0`）：

- **生产最小改动**：`WorkerDiagnostics.WorkerDiagnosticObserver` 新增默认空实现 `onIdleWaitEntered(long, int)` / `onIdleWaitExited(String, long)`；`DeferXWorker.awaitIdle` 仅在进入/退出空闲等待时安全回调并上报 `wakeReason`（不改变调度、锁与唤醒语义）。
- **R-01（`R17-01`）**：4 类全部断言单批 `>= 2`、动态 `firstTaskId/secondTaskId`、完整事件次序（`first-commit → first-handoff → listener-1-enter` 与 `second-claim-blocked → second-gate-released → second-claim-entered → listener-2-enter`）、`popsDelta=2` 与 `dbFallbackScanCount=3` 并落定 `STATUS_SUCCESS / attempts=1`。
- **R-02（`R17-02`）**：8 类严格锁死 `fullLoadSkipCount()`、逐轮 `calls` 数量与参数（第一案 `(4,4) → (1,1)`，第二案 `(32,32) → (1,1)`）及发现不变式。
- **R-03（`R17-03`）**：4 类均补齐 `c=4 / 20` 与 `c=33 / 40` 双案，校验每轮 `limit ∈ [1, min(concurrency, 32)]` 且相邻非空发现间隔 `< scan-interval / 4`。
- **R-04（`R17-04`）**：4 类均补齐 `c=4 / 20` 与 `c=33 / 40` 双案（`scan-interval=2s`，零固定 sleep），Redis 路径同时监控 `LuaPopProbe`、`ListDueProbe` 与 `dbFallbackScanCount()`，断言 `wakeReason=SCAN_TIMEOUT`、安静窗增量严格为 `0` 且退出后可发生下一次合法发现。
- **公共探针与证据完整性（`R17-05～07`）**：`W01R0xProbeSupport` 统一 `ListDueProbe`（支持 `setInt/setLong` 与 `limit<=0` 校验）、`LuaPopProbe`（覆盖 `deferx-redis-discovery` 与 `deferx-worker` 线程且在调用成功后记录）、无竞态 `watchIdleWindow` 与 `assertDiscoveryInvariant`；Redis 版本 `redis_version:6.2.24` 与双库镜像 digest 均已记录于归档 XML 与说明文件。
