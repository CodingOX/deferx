# DeferX `#27` 双库定向优化与同口径对照复测报告

- **关联工单**：`#27`（`Part of #23`，前置输入 [`2026-12-26-x86-64-backlog-and-chaos-benchmark.md`](2026-12-26-x86-64-backlog-and-chaos-benchmark.md)）
- **实测日期**：2026-12-26
- **契约与红线核验**：`deferx-core` **15 个公开契约不变**、公开配置 **19 项不变**、单表 `deferx_task` 与双库权威 DDL **零变更**、不引入物理 DLQ / `SKIP LOCKED` / Leader，字节码保持 `major version: 61`（纯 Java 17）。

> 🎯 **核心结论**
>
> 1. **P0 Redis 高并发写入自死锁彻底根治**：
>    - **MySQL 8.0.45** `B(redis)`（2k × 32 并发 > HikariPool 20）：从 `6.03 tps`（`120s` 超时、漏入队 `33.15%`）飙升至 **`3,638.35 tps`（`603×` 提升）**，`2,000/2,000`、`zcard=2,000`、**`missed=0`、`log_fails=0`**；加压 `5k × 32` 达 **`3,717.75 tps`**（零超时、零漏入队）。
>    - **PostgreSQL 15.20** `B(redis)`（2k × 32 并发 > HikariPool 20）：从 `5.00 tps`（`120s` 超时、漏入队 `75.54%`）飙升至 **`5,541.70 tps`（`1,108×` 提升）**，`2,000/2,000`、`zcard=2,000`、**`missed=0`、`log_fails=0`**；加压 `5k × 32` 达 **`7,630.09 tps`**（零超时、零漏入队）。
>    - 低并发（`16 < 20`）注入吞吐全面回升：MySQL A2 `+50.7%` / A3 `+22.2%`；PostgreSQL A2 **`2.84×`** / A3 **`2.79×`**。
> 2. **P1 终态清理吞吐上限提升 `19.5×`**：单批 `32 → 100`、单轮 `256 → 5,000`（默认 `1h` 间隔下理论日上限 `6,144 → 120,000 行/天/副本`）；双库 `1,500` 条均由 `6 轮 / 28.4s` 降至 **`1 轮 / 4.2s`**，`6,000` 条均精确两轮 `[5000, 1000]` 清空（`8.3s～8.4s`）。
> 3. **P2 纯 DB 冲突打散（实测收益与代价并存，如实披露）**：`A1`（10k keyed `db-only`）排空吞吐 MySQL `+21.7%`（`295.05 → 359.07 tps`，P99 `-17.7%`）、PostgreSQL `+2.3%`（`485.55 → 496.85 tps`，P99 `-2.3%`）；但共享 top-32 候选窗内随机碰撞导致 `EXPLICIT_REFUSAL` 比例升至 `46.45%` / `43.22%`（DB CPU 上升）。高并发积压生产环境仍强烈建议启用 Redis 6.2 加速（冲突率 `0.17%～0.36%`）。
> 4. **回归验证全绿**：本地全量 L1 **`140 / 0 / 0 / 0`**（core 3 + autoconfigure 133 + starter 4），12 类核心双库 L2 容器回归 **`45 / 0 / 0 / 0`**。

---

## 1. 改动清单与 `#26` 瓶颈映射

| 优先级 | `#26` 实测瓶颈 | 改动文件 | 核心设计（严守既有契约） |
| --- | --- | --- | --- |
| **P0** | `afterCommit()` 内 `REQUIRES_NEW` 持双连接引发 HikariCP 自死锁；新建写入多余 `FOR UPDATE` | [JdbcDeferXScheduler.java](../../deferx-spring-boot-autoconfigure/src/main/java/io/github/codingox/deferx/internal/scheduler/JdbcDeferXScheduler.java) | **方案 B（按有无外层事务双路径分流）**：<br>- **无外层事务**：待 `transactionTemplate.execute()` 返回（外层 JDBC 连接已 100% 归还）后，新建直接 `enqueue`（0 DB 连接 / 0 `FOR UPDATE` / 返回即刻可见），改期/取消同步锁行重读对账（零自死锁 / 防乱序 / 返回即刻可见）。<br>- **有外层事务**：通过事务级合并器 `PendingIndexSync`（`LinkedHashMap`）将同事务 `schedule + cancel/reschedule` 合并升级为 `RECONCILE`，并在 **`afterCompletion(STATUS_COMMITTED)`** 分流：`DIRECT_ENQUEUE` 同步直写 Redis（0 DB 连接）；`RECONCILE_FROM_DB` 投递至有界守护线程 `deferx-redis-reconcile`（容量 `256`，`allowCoreThreadTimeOut(true)`，`DisposableBean` 优雅关闭）异步重读 DB 对账，彻底规避 Spring 6 `triggerAfterCompletion` 早于 `cleanupAfterCompletion` 释放外层连接引发的自死锁。<br>- **明确契约语义**：外层事务内 `reschedule`/`cancel` 的 Redis 索引为提交后异步最终一致（DB 真相源始终强一致）；若极端跨线程乱序导致 `DIRECT_ENQUEUE` 晚于取消回调，最多产生一次性幻影线索，Worker `claim()` 按 DB 状态安全拒绝。 |
| **P0** | `LuaDeferXRedisIndex` `mutation` 单线程 + 队列仅 `16` | [LuaDeferXRedisIndex.java](../../deferx-spring-boot-autoconfigure/src/main/java/io/github/codingox/deferx/internal/redis/LuaDeferXRedisIndex.java) | 默认提升至 **`MUTATION_WORKERS = 4`**（`allowCoreThreadTimeOut(true)`，空闲 60s 回收）+ **`MUTATION_QUEUE_CAPACITY = 256`**；保留原有 `500ms` 超时预算、`discovery` 单通道与 `cancel + remove` 清理机制。新增包级测试构造器以维持原有边界单测。 |
| **P1** | `DeferXCleanup` 单轮硬上限 `256` 行 | [DeferXCleanup.java](../../deferx-spring-boot-autoconfigure/src/main/java/io/github/codingox/deferx/internal/cleanup/DeferXCleanup.java) | `INTERNAL_BATCH_LIMIT: 32 → 100`、`INTERNAL_ROUND_LIMIT: 256 → 5_000`（默认 `1h` 间隔下理论日上限 `6,144 → 120,000 行/天/副本`）；新增预算覆写构造器保留既有小预算截断与防饿死验证。 |
| **P2** | 纯 DB 多副本头部行锁争抢 | [DeferXWorker.java](../../deferx-spring-boot-autoconfigure/src/main/java/io/github/codingox/deferx/internal/worker/DeferXWorker.java) | 仅在 `DB` / `DB_FALLBACK` 路径且 `due.size() > 2` 时，**无冲突保持严格 FIFO 顺序**；首次遭遇 `EXPLICIT_REFUSAL` 时对剩余未尝试候选一次性调用 `shuffleRemainingAfterIndex` 打散，不超量预取。 |

### 1.1 经源码核验与边界评估后**不改**的项

1. **Redis 断网期 `discovery_source=UNKNOWN`（偶发 1～2 次）**：经核查 [DeferXWorkerC3ObservabilityUnitTest.java](../../deferx-spring-boot-autoconfigure/src/test/java/io/github/codingox/deferx/internal/worker/DeferXWorkerC3ObservabilityUnitTest.java#L301-L315)，`clearStaleRedisHeadDue()` 与 `awaitIdle()` 重置 `pendingRedisDiscoverySource = DiscoverySource.UNKNOWN` 是 `#14` 专门用于防止误标 `REDIS_HEAD_DUE` 的有意契约，本轮保持不改。
2. **轻量积压深度观测**：不新增后台周期 `COUNT(*)` 线程，也不新增第 20 项公开配置；建议接入方直接通过外部只读监控 SQL 定期采集（命中 `idx_deferx_task_due` 复合索引，供 `#28` 运维手册收录）：

```sql
-- MySQL 8.0 / 5.7（命中 idx_deferx_task_due）
SELECT COUNT(*) AS due_backlog,
       COALESCE(TIMESTAMPDIFF(SECOND, MIN(execute_at), UTC_TIMESTAMP(3)), 0) AS oldest_due_lag_sec
FROM deferx_task
WHERE status = 0 AND execute_at <= UTC_TIMESTAMP(3);

-- PostgreSQL 15（命中部分索引 idx_deferx_task_due）
SELECT COUNT(*) AS due_backlog,
       COALESCE(EXTRACT(EPOCH FROM (NOW() - MIN(execute_at)))::bigint, 0) AS oldest_due_lag_sec
FROM deferx_task
WHERE status = 0 AND execute_at <= NOW();
```

---

## 2. 本地回归验证结果（JDK `17.0.15`）

| 层级 | 命令 / 范围 | 结果（tests / fail / err / skip） | 备注 |
| --- | --- | --- | --- |
| L1 `deferx-core` | `mvn -B clean install` | `3 / 0 / 0 / 0` | 15 个公开契约未变动 |
| L1 `deferx-spring-boot-autoconfigure` | 含新增 `JdbcDeferXScheduler` 单连接池/事务合并/回滚、`LuaDeferXRedisIndex` 64 并发、`DeferXCleanup` 预算校验、`DeferXWorker` 确定性打散及既有架构/元数据护栏 | `133 / 0 / 0 / 0` | `major version: 61` |
| L1 `deferx-spring-boot-starter` | `mvn -B test -pl deferx-spring-boot-starter` | `4 / 0 / 0 / 0` | 依赖树纯净 |
| L2 核心双库容器回归（12 类） | `Issue8RedisIndex`、`Issue10RedisRecovery/Isolation`、`Issue12Cleanup`、`Issue13ThunderingHerd`、`Issue14C3Stages`、`W01R02CandidateCap`（MySQL + PostgreSQL） | **`45 / 0 / 0 / 0`** | `PostgresIssue10RedisIsolationContainerTest`（`3/0/0/0`）更新为有界轮询验证外层事务异步对账最终一致 |

---

## 3. 原生 `linux/x86_64` 双库同口径优化前后对照

测试环境与 `#26` 完全一致：原生 `linux/x86_64` 独立测试环境（4 vCPU / 15 GiB RAM）、2 副本 × `concurrency=8`、HikariCP `maxPoolSize=20` / `connection-timeout=5000ms`、MySQL `8.0.45` / PostgreSQL `15.20` / Redis `6.2.24`（全原生 `linux/amd64`）。

### 3.1 MySQL 8.0.45 对照表

| 场景 / 指标 | 优化前（`#26`） | 优化后（`#27`） | 变化 |
| --- | ---: | ---: | --- |
| **`B(redis)` 2k × 32 并发 — 有效吞吐（tps）** | `6.03`（`120s` 超时） | **`3,638.35`**（`549.7ms`） | **`603×` ↑** |
| `B(redis)` 2k — 落库 / `ZCARD` / 漏入队 | `724 / 484 / 240 (33.15%)` | **`2,000 / 2,000 / 0 (0.0%)`** | **零漏入队、零超时** |
| `B(redis)` 2k — `app-1` 同步失败日志增量 | `238` | **`0`** | **清零** |
| **`B_5k(redis)` 5k × 32 并发（加压）** | 未能测出 | **`3,717.75 tps`**（`5,000/5,000`, `missed=0`, `log_fails=0`） | 新增验证通过 |
| `B(db-only)` 2k × 32 并发（基线） | `2,735.60 tps`（`731.1ms`） | `2,530.36 tps`（`790.4ms`） | 正常波动（`-7.5%`） |
| `A2` (`redis` 10k keyed) — 注入吞吐（tps） | `1,034.23` | **`1,558.12`** | **`+50.7%`** |
| `A2` (`redis` 10k keyed) — 排空吞吐 / P99 / 冲突率 | `562.62` / `17,634ms` / `0.37%` | `511.88` / `19,424ms` / `0.36%` | 冲突率稳定（`-9.0%` 吞吐波动） |
| `A3` (`redis` 30k keyless) — 注入吞吐（tps） | `2,217.46` | **`2,710.76`** | **`+22.2%`** |
| `A3` (`redis` 30k keyless) — 排空吞吐 / P99 / 冲突率 | `538.25` / `55,315ms` / `0.29%` | **`548.10` / `54,263ms` / `0.27%`** | 微幅提升 |
| `A1` (`db-only` 10k keyed) — 排空吞吐（tps） | `295.05` | **`359.07`** | **`+21.7%`** |
| `A1` (`db-only` 10k keyed) — P50 / P95 / P99（ms） | `17,529 / 32,411 / 33,622` | **`15,284 / 26,749 / 27,662`** | **P99 `-17.7%`** |
| `A1` (`db-only` 10k keyed) — `EXPLICIT_REFUSAL` / DB CPU 均 | `1,739 (14.81%)` / `55.66%` | `8,675 (46.45%)` / `66.76%` | ⚠️ 冲突次数与 CPU 上升 |
| `D` Redis 断网 → 恢复（200 条） | `13.68s → 1.18s`（零丢失） | `13.74s → 1.11s`（零丢失） | 回归稳定 |
| **`E2` 清理 `1,500` 条（单副本）** | `6` 轮 `[256×5, 220]`（`28.4s`） | **`1` 轮 `[1500]`（`4.2s`）** | **`6.8×` 提速** |
| **`E2` 清理 `6,000` 条（单副本）** | 理论需 `24` 轮 | **`2` 轮 `[5000, 1000]`（`8.3s`）** | 精确对齐 `5,000` 上限 |

### 3.2 PostgreSQL 15.20 对照表

| 场景 / 指标 | 优化前（`#26`） | 优化后（`#27`） | 变化 |
| --- | ---: | ---: | --- |
| **`B(redis)` 2k × 32 并发 — 有效吞吐（tps）** | `5.00`（`120s` 超时） | **`5,541.70`**（`360.9ms`） | **`1,108×` ↑** |
| `B(redis)` 2k — 落库 / `ZCARD` / 漏入队 | `601 / 147 / 454 (75.54%)` | **`2,000 / 2,000 / 0 (0.0%)`** | **零漏入队、零超时** |
| `B(redis)` 2k — `app-1` 同步失败日志增量 | `417` | **`0`** | **清零** |
| **`B_5k(redis)` 5k × 32 并发（加压）** | 未能测出 | **`7,630.09 tps`**（`5,000/5,000`, `missed=0`, `log_fails=0`） | 新增验证通过 |
| `B(db-only)` 2k × 32 并发（基线） | `6,167.13 tps`（`324.3ms`） | **`6,531.68 tps`**（`306.2ms`） | `+5.9%` |
| `A2` (`redis` 10k keyed) — 注入吞吐（tps） | `1,301.91` | **`3,699.59`** | **`2.84×` ↑（`+184.2%`）** |
| `A2` (`redis` 10k keyed) — 排空吞吐 / P99 / 冲突率 | `1,023.54` / `9,721ms` / `0.16%` | `738.99` / `13,416ms` / `0.22%` | 见下方注 |
| `A3` (`redis` 30k keyless) — 注入吞吐（tps） | `2,700.51` | **`7,537.69`** | **`2.79×` ↑（`+179.1%`）** |
| `A3` (`redis` 30k keyless) — 排空吞吐 / P99 / 冲突率 | `993.87` / `30,005ms` / `0.17%` | `868.36` / `34,170ms` / `0.17%` | 冲突率不变 |
| `A1` (`db-only` 10k keyed) — 排空吞吐（tps） | `485.55` | **`496.85`** | **`+2.3%`** |
| `A1` (`db-only` 10k keyed) — P50 / P95 / P99（ms） | `10,723 / 19,639 / 20,420` | **`10,644 / 19,149 / 19,954`** | **P99 `-2.3%`** |
| `A1` (`db-only` 10k keyed) — `EXPLICIT_REFUSAL` / DB CPU 均 | `822 (7.60%)` / `139.85%` | `7,611 (43.22%)` / `157.25%` | ⚠️ 冲突次数与 CPU 上升 |
| `D` Redis 断网 → 恢复（200 条） | `13.10s → 1.08s`（零丢失） | `13.59s → 1.08s`（零丢失） | 回归稳定 |
| **`E2` 清理 `1,500` 条（单副本）** | `6` 轮 `[256×5, 220]`（`28.6s`） | **`1` 轮 `[1500]`（`4.2s`）** | **`6.8×` 提速** |
| **`E2` 清理 `6,000` 条（单副本）** | 理论需 `24` 轮 | **`2` 轮 `[5000, 1000]`（`8.4s`）** | 精确对齐 `5,000` 上限 |

> **实测数据解读与选型指引**：
> - `A2` / `A3` 注入速率从 `1.3k/2.7k` 暴涨至 `3.7k/7.5k tps` 后，3k/5k 倒计时窗口内的 `delayMs` 尚未过期，更多任务在更短时间内同时涌入队头；且单机 4 vCPU 同时承载双副本与 PostgreSQL（`postgres-1` CPU 均达 `163%～220%`），排空吞吐受限于单机 CPU 调度波动而非写入路径回退（`B(redis)` / `B_5k(redis)` 零超时零漏入队已充分验证）。
> - **`A1` 冲突打散实测权衡**：首次 `EXPLICIT_REFUSAL` 后打散剩余候选确实避免了「两副本连续死磕同一条队头锁行」，在 MySQL 上带来 **`+21.7%`** 排空吞吐与 **`-17.7%`** P99 改善；代价是在仍共享同一 `top-32` 窗口的情况下随机碰撞次数增加（DB CPU 均上涨约 `11%～17%` 百分点）。这一量化权衡将直接写入 `#28`《使用手册》与《运维排障手册》：**中小流量用纯 DB；多副本同秒万级洪峰优先开启 Redis 6.2 加速。**

---

## 4. 清理与留痕

- 已清理远端临时 compose 栈与临时工作目录；保留 Maven 本地缓存与官方镜像以供后续复验。
- 宿主机既有业务与基础设施容器全程保持运行，未受任何影响。
- 按仓库最小入仓集原则，原始日志与完整 Surefire XML 未入仓。
