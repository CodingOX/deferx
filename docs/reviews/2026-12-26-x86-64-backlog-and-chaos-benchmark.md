# DeferX 原生 `linux/x86_64` 双库高压积压实测与混沌演练报告

- **关联工单**：`#26`（`Part of #23`）
- **实测日期**：2026-12-26
- **代码基线**：`main` @ `f6f832e`（`examples/bench-lab-demo/` + 核心 Starter 未修改）
- **执行边界**：本报告仅记录实测与问题定性定量归档，未改动 Starter 生产代码与双库权威 DDL

> 🎯 **核心结论**
>
> 1. **原生 `linux/x86_64` 全量 L2 容器回归全部通过**：`90` 个测试类、`229` 个用例（`229 / 0 / 0 / 0`，总耗时 `14:18 min`），正式补齐 `#16` 验收报告中「原生 `linux/x86_64` 全量复验：`NOT VERIFIED`」的缺口。
> 2. **P0 重大写入缺陷（双库 100% 复现）**：开启 Redis 后，当并发写入线程数超过 HikariCP 连接池上限（`32 > 20`），`JdbcDeferXScheduler` 在 `afterCommit()` 内（Spring `DataSourceTransactionManager` 尚未释放外层连接前）开启 `REQUIRES_NEW` 申请第二条连接，并同步调用单线程 `LuaDeferXRedisIndex`（队列容量 `16`），触发确定性 **HikariCP 连接池自死锁**：
>    - **MySQL 8.0.45**：写入吞吐从 `2,735.60 tps` 跌至 **`6.03 tps`（崩溃 454×）**，漏入队 **`33.15%`（`240 / 724`）**；
>    - **PostgreSQL 15.20**：写入吞吐从 `6,167.13 tps` 跌至 **`5.00 tps`（崩溃 1,233×）**，漏入队 **`75.54%`（`454 / 601`）**。
>    - 即使并发低于连接池上限（`16 < 20`），开启 Redis 仍令注入吞吐下降 **2.25×（MySQL）**～**3.69×（PostgreSQL）**。
> 3. **积压排空收益显著**：在 1 万条 keyed 同秒到期洪峰（2 副本 × `concurrency=8`）下，Redis 6.2 唤醒与分流使 MySQL 排空吞吐从 `295.05` 升至 **`562.62 tps`（+90.7%）**、抢领拒绝率从 `14.81%` 降至 **`0.37%`（40× 下降）**；PostgreSQL 排空吞吐从 `485.55` 升至 **`1,023.54 tps`（+110.8%）**、抢领拒绝率从 `7.60%` 降至 **`0.16%`（47× 下降）**。
> 4. **混沌演练与故障隔离全部符合预期**：双库在 `SIGKILL` 强杀、`SIGTERM` 优雅停机、Redis `pause/unpause` 断网恢复、瞬时/不可重试故障注入场景下均**零任务丢失、零永久 `PROCESSING` 滞留、严格幂等**。
> 5. **P1 清理速率天花板实证**：双库单副本开启清理后，每轮删除行数均精确锁死在 `[256, 256, 256, 256, 256, 220]`（`DeferXCleanup.INTERNAL_ROUND_LIMIT = 256`），默认 `1h` 间隔下理论上限仅 **`6,144 行/天/副本`**。

---

## 1. 测试环境与配置基线

### 1.1 硬件与运行时

| 项目 | 规格 / 版本 |
| --- | --- |
| 测试宿主机 | 原生 `linux/x86_64` 独立测试环境（4 vCPU / 15 GiB RAM，测试前可用约 12 GiB） |
| 操作系统内核 | Linux `6.6.0` `x86_64` |
| 容器运行时 | Docker Server `26.1.4`（`linux/amd64`）、Docker Compose `v2.27.1` |
| 构建与 JVM | `maven:3.9.9-eclipse-temurin-17`、OpenJDK `17.0.15+6` |
| 靶场运行镜像 | `eclipse-temurin:17-jre`（`examples/bench-lab-demo` Fat JAR） |
| 观测组件 | `prom/prometheus:v2.53.1`、`grafana/grafana:11.1.0` |

### 1.2 数据库与中间件官方镜像（全为原生 `linux/amd64`）

| 组件 | 镜像与锁定 Digest | 运行架构 | 说明 |
| --- | --- | --- | --- |
| MySQL 5.7 | `docker.io/library/mysql:5.7.44@sha256:4bc6bc963e6d8443453676cae56536f4b8156d78bae03c0145cbe47c2aad73bb` | `linux/amd64` | L2 回归使用；`serverVersion=5.7.44` |
| MySQL 8.0 | `docker.io/library/mysql:8.0.45@sha256:529b4afa138686871cf698617ef6e347a857179fa2c58e6811b6c20862a1cd6a` | `linux/amd64` | L2 回归 + `#26` 压测靶场 |
| PostgreSQL 15 | `docker.io/library/postgres:15@sha256:dc4093953f104054d485ef4829eb20b7e72d7aec8851de75408333d4002f9dcd` | `linux/amd64` | L2 回归 + `#26` 压测靶场；`PostgreSQL 15.20` |
| Redis 6.2 | `docker.io/library/redis:6.2@sha256:c1198c5ef10fbd0fefe26662bf27eec3fec17dbae77b025e1a45aeb6b9a4f231` | `linux/amd64` | L2 回归 + `#26` 压测靶场；`redis_version:6.2.24` |

DDL 来源严格复用权威脚本 `docs/sql/deferx-mysql.sql` 与 `docs/sql/deferx-postgresql.sql`，未作任何方言修改。

### 1.3 压测靶场统一参数（`examples/bench-lab-demo/`）

- **拓扑**：`app-1` + `app-2` 双副本 + 单库（MySQL 8.0.45 或 PostgreSQL 15.20）+ 可选单机 Redis `6.2.24`；场景 `E2` 仅启动单副本 `app-1`。
- **HikariCP 连接池**（默认配置）：`maximum-pool-size=20`、`minimum-idle=4`、`connection-timeout=5000ms`。
- **DeferX 默认参数**（除下方场景显式覆盖外均保持靶场默认）：
  - `deferx.worker.concurrency=8`（覆盖默认 `4`，双副本合计 `16` 个并发执行槽位）
  - `deferx.worker.scan-interval` 留空以保留模式感知默认值（纯 DB `1s` / Redis `10s`）
  - `deferx.execution.lease-duration=30s`、`renew-interval=10s`、`max-duration=5m`
  - `deferx.worker.recovery-interval=5s`、`shutdown-timeout=20s`
  - 场景 A/B/C/D/E1 显式设置 `deferx.cleanup.enabled=false` 以避免干扰计数
- **场景实验覆盖参数披露**：
  - `E1`（故障注入）：覆盖 `retry.max-attempts=3`、`retry.initial-backoff=1s`、`retry.max-backoff=3s`（以便在合理时间内观测多轮重试退避与最终失败通知）。
  - `E2`（终态清理速率）：先关闭清理写入并执行完 `1,500` 条 `SUCCESS` 终态行，等待 `2s` 后重建单副本开启 `cleanup.enabled=true`、`interval=5s`、`success/cancelled/failed-retention=1s`，每 `2.5s` 采样 `SELECT COUNT(*) FROM deferx_task;` 精确测量单轮删除上限。

---

## 2. 原生 `linux/x86_64` 全量 L2 容器回归

本次回归使用独立 `maven:3.9.9-eclipse-temurin-17` 容器（`--network host`、`TESTCONTAINERS_HOST_OVERRIDE=127.0.0.1`、`TESTCONTAINERS_RYUK_DISABLED=true`）在原生 `linux/x86_64` 上执行：

```bash
mvn -B test -Pcontainer-test -pl deferx-spring-boot-autoconfigure -am
```

| 指标 | 结果 |
| --- | --- |
| 执行时间窗口（UTC） | `2026-12-26T06:21:28Z` ～ `2026-12-26T06:35:47Z` |
| 总耗时 | `14:18 min` |
| 进程退出码 | `0`（`BUILD SUCCESS`） |
| Surefire XML 文件数 | `90`（`l1_overlap=0`，纯容器测试类） |
| 用例统计（tests / failures / errors / skipped） | **`229 / 0 / 0 / 0`**（含 `#16` 后新增的 ADR-0019 双库容器测试 4 例） |
| 覆盖容器镜像平台 | MySQL `5.7.44` / MySQL `8.0.45` / PostgreSQL `15.20` / Redis `6.2.24` **全部原生 `linux/amd64`** |

> [!NOTE]
> `#16` 验收报告中「第 7 项：本轮原生 `linux/x86_64` 全量复验（`NOT VERIFIED`）」已通过本轮 `229 / 0 / 0 / 0` 实测正式补齐。按仓库最小入仓集约定，原始 Surefire `TEST-*.xml` 与完整 Maven 日志不入仓留存。

---

## 3. 双库五大压测与混沌场景实测对比

### 3.1 观测链路核验

| 指标 | MySQL 8.0.45 | PostgreSQL 15.20 |
| --- | --- | --- |
| Prometheus `activeTargets`（`deferx-bench-lab`） | `app-1:8080` `up`、`app-2:8080` `up` | `app-1:8080` `up`、`app-2:8080` `up` |
| Grafana 健康检查（`/api/health`） | `ok` | `ok` |

### 3.2 场景 A：大积压同秒到期洪峰（2 副本 × `concurrency=8`）

#### A1（10,000 条 keyed，`db-only`，16 并发注入，`delayMs=3000`）vs A2（10,000 条 keyed，`redis`，16 并发注入，`delayMs=3000`）vs A3（30,000 条 keyless，`redis`，16 并发注入，`delayMs=5000`）

| 指标 | MySQL A1 (`db-only` 10k) | MySQL A2 (`redis` 10k) | MySQL A3 (`redis` 30k) | PG A1 (`db-only` 10k) | PG A2 (`redis` 10k) | PG A3 (`redis` 30k) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 注入耗时（ms） | `4,303` | `9,669` | `13,529` | `2,081` | `7,681` | `11,109` |
| **注入吞吐（tps）** | **`2,323.96`** | **`1,034.23`（↓ 2.25×）** | `2,217.46` | **`4,805.38`** | **`1,301.91`（↓ 3.69×）** | `2,700.51` |
| 排空跨度 `drain_span_s` | `33.89s` | `17.77s` | `55.74s` | `20.59s` | `9.77s` | `30.18s` |
| **排空吞吐（tps）** | **`295.05`** | **`562.62`（+90.7%）** | **`538.25`** | **`485.55`** | **`1,023.54`（+110.8%）** | **`993.87`** |
| 延迟 `min`（ms） | `234` | `51` | `15` | `501` | `39` | `11` |
| 延迟 `P50`（ms） | `17,529` | `10,603` | `30,550` | `10,723` | `7,874` | `17,991` |
| 延迟 `P95`（ms） | `32,411` | `16,993` | `53,367` | `19,639` | `9,542` | `28,987` |
| 延迟 `P99`（ms） | `33,622` | `17,634` | `55,315` | `20,420` | `9,721` | `30,005` |
| 延迟 `max`（ms） | `33,893` | `17,774` | `55,736` | `20,595` | `9,770` | `30,185` |
| 领取结果 `COMMITTED` | `10,000` | `10,000` | `30,000` | `10,000` | `10,000` | `30,000` |
| 领取冲突 `EXPLICIT_REFUSAL` | `1,739` | `37` | `88` | `822` | `16` | `52` |
| **抢领拒绝率** | **`14.81%`** | **`0.37%`** | **`0.29%`** | **`7.60%`** | **`0.16%`** | **`0.17%`** |
| 发现来源分布 | `DB: 1952` | `REDIS_WAKE: 1734`, `DB_FALLBACK: 16`, `HEAD_DUE: 1` | `REDIS_WAKE: 5205`, `DB_FALLBACK: 21`, `HEAD_DUE: 2` | `DB: 1789` | `REDIS_WAKE: 1751`, `DB_FALLBACK: 12`, `HEAD_DUE: 2` | `REDIS_WAKE: 5211`, `DB_FALLBACK: 15`, `HEAD_DUE: 1` |
| 幂等账本 `ledgerCount` | `10,000` | `10,000` | `30,000` | `10,000` | `10,000` | `30,000` |

> [!TIP]
> 在本机 4 vCPU 环境、单次 `delayMs=3000`/`5000`、零业务耗时监听器下，**Redis 排空吞吐接近纯 DB 的 2 倍，冲突率下降 40×～47×**。但需注意：**A1 vs A2 对比中，即便写入并发（`16`）仍低于 HikariCP 连接池上限（`20`），开启 Redis 也使注入吞吐在 MySQL 下降 2.25×、在 PostgreSQL 下降 3.69×**——原因正是下节暴露的同步 `afterCommit` + `REQUIRES_NEW` 额外往返与锁行开销。

#### 场景 A 资源水位（Docker `stats` 每秒采样）

| 场景 | DB CPU 均 / 峰（内存） | `app-1` CPU 均 / 峰（内存） | `app-2` CPU 均 / 峰（内存） | Redis CPU 均 / 峰（内存） |
| --- | --- | --- | --- | --- |
| MySQL A1 (`db-only` 10k) | `55.66%` / `84.4%` (`453.6MiB`) | `54.66%` / `274.07%` (`383.4MiB`) | `23.31%` / `57.96%` (`372.7MiB`) | — |
| MySQL A2 (`redis` 10k) | `74.74%` / `95.46%` (`453.5MiB`) | `90.53%` / `277.27%` (`431.8MiB`) | `47.31%` / `85.16%` (`437.7MiB`) | `2.37%` / `5.39%` (`7.125MiB`) |
| MySQL A3 (`redis` 30k) | `88.26%` / `151.86%` (`488.8MiB`) | `37.62%` / `106.52%` (`446.4MiB`) | `26.22%` / `60.04%` (`442.9MiB`) | `2.28%` / `8.63%` (`7.66MiB`) |
| PG A1 (`db-only` 10k) | `139.85%` / `148.79%` (`83.17MiB`) | `53.69%` / `225.33%` (`371.3MiB`) | `42.11%` / `155.06%` (`387.2MiB`) | — |
| PG A2 (`redis` 10k) | `168.33%` / `233.01%` (`96.43MiB`) | `101.79%` / `272.45%` (`418.2MiB`) | `45.84%` / `72.39%` (`428.3MiB`) | `2.28%` / `4.36%` (`7.598MiB`) |
| PG A3 (`redis` 30k) | `202.8%` / `247.78%` (`122.9MiB`) | `32.4%` / `105.0%` (`427.3MiB`) | `20.27%` / `59.33%` (`438.7MiB`) | `3.05%` / `11.3%` (`7.66MiB`) |

> 注：MySQL 与 PG 均单机同宿主机运行；`app-1` CPU 峰值更高系因同时承担 HTTP 批量注入请求。

---

### 3.3 场景 B：高并发写入峰值（2,000 条 keyed，并发 `32`，HikariCP `maxPoolSize=20`）

| 指标 | MySQL `db-only` | MySQL `redis` | PG `db-only` | PG `redis` |
| --- | ---: | ---: | ---: | ---: |
| 是否触发 `120s` 超时 | 否 | **是（`timed out`）** | 否 | **是（`timed out`）** |
| 墙钟耗时（ms） | `731.1` | `120,100.4` | `324.3` | `120,100.4` |
| DB 实际落库行数 | `2,000 / 2,000` | `724 / 2,000` | `2,000 / 2,000` | `601 / 2,000` |
| **有效写入吞吐（tps）** | **`2,735.60`** | **`6.03`（↓ 454×）** | **`6,167.13`** | **`5.00`（↓ 1,233×）** |
| Redis `ZCARD` | — | `484` | — | `147` |
| **Redis 漏入队数（占比）** | — | **`240`（`33.15%`）** | — | **`454`（`75.54%`）** |
| `app-1` 同步失败日志增量 | — | `238` | — | `417` |

**双库一致的直接报错日志证据片段**（节选）：

```text
WARN --- i.g.c.d.i.scheduler.JdbcDeferXScheduler : DeferX Redis 索引同步失败，DB 任务已提交: 01a2b0f1-d691-7597-9cf5-4b6f733a7e70
Caused by: java.sql.SQLTransientConnectionException: HikariPool-1 - Connection is not available, request timed out after 5000ms.
```

*(注：首轮 MySQL 试跑同样出现 `timed_out=True, rows=511/2000, tps=4.25, zcard=129, missed=382 (74.76%), log_fails=361`，复现高度稳定。)*

**源码级根因定性**：

1. 在 [JdbcDeferXScheduler.java](../../deferx-spring-boot-autoconfigure/src/main/java/io/github/codingox/deferx/internal/scheduler/JdbcDeferXScheduler.java#L77-L81) 与 [L157-L176](../../deferx-spring-boot-autoconfigure/src/main/java/io/github/codingox/deferx/internal/scheduler/JdbcDeferXScheduler.java#L157-L176) 中，`syncIndexAfterCommit()` 注册的 `TransactionSynchronization.afterCommit()` **在 Spring `DataSourceTransactionManager` 执行 `doCleanupAfterCompletion()` 释放外层连接 #1 之前**触发，且在内部调用了 `PROPAGATION_REQUIRES_NEW` 的 `indexSyncTemplate` 去申请**连接 #2**。
2. 当并发写入数高于连接池上限（`32 > 20`）时，20 个写线程各自霸占连接 #1 等待连接 #2，造成典型 **HikariCP 同池自死锁 / 池饥饿**，直至全部卡满 `connection-timeout=5000ms` 抛出异常并放弃 Redis 入队。
3. 更进一步，`syncRedisIndexToCurrentRow()` 每次均执行 `lockMutationRowById`（`SELECT ... FOR UPDATE`）并同步调用 [LuaDeferXRedisIndex.java](../../deferx-spring-boot-autoconfigure/src/main/java/io/github/codingox/deferx/internal/redis/LuaDeferXRedisIndex.java#L73-L74) 的**单线程 `mutation` 执行器（`ArrayBlockingQueue(16)`，默认 `AbortPolicy`，等待预算 `500ms`）**。因此即便解除自死锁，并发写入超过 `17` 时仍会直接触发 `RejectedExecutionException` 或排队超时。

---

### 3.4 场景 C：多副本 `SIGKILL` 强杀与 `SIGTERM` 优雅停机（40 条 keyed，`db-only`）

| 场景 / 指标 | MySQL 8.0.45 | PostgreSQL 15.20 |
| --- | ---: | ---: |
| **`SIGKILL` 强杀**（执行中约 `16` 条，`listenerDelayMs=2500`） | | |
| 租约接管并全部排空耗时（s） | `45.60` | `42.50` |
| 终态 `success / processing / failed` | `40 / 0 / 0` | `40 / 0 / 0` |
| 幂等账本 `ledgerCount` | `40` | `40` |
| 发生恢复重试行数（`attempts > 1`） | `8` | `8` |
| **`SIGTERM` 优雅停机**（`listenerDelayMs=1000`） | | |
| `docker stop` 完成耗时（s） | `10.08` | `10.09` |
| 终态 `success / processing / failed` | `40 / 0 / 0` | `40 / 0 / 0` |
| 幂等账本 `ledgerCount` | `40` | `40` |
| 发生恢复重试行数（`attempts > 1`） | `0` | `0` |

结论：双库在强杀下均于「`lease-duration=30s` + `recovery-interval=5s` + 扫描/执行开销」窗口内完成租约回收接管，**零 `PROCESSING` 永久滞留、严格幂等**；`SIGTERM` 优雅停机在 `10s` 左右收尾，零重复投递。

---

### 3.5 场景 D：Redis 断网暂停与恢复（200 条 keyed，`delayMs=500`）

| 阶段 / 指标 | MySQL 8.0.45 | PostgreSQL 15.20 |
| --- | --- | --- |
| **暂停 Redis 期间**（`docker pause`） | | |
| 全部排空耗时（s） | `13.68` | `13.10` |
| `success / ledgerCount` | `200 / 200` | `200 / 200` |
| `discovery_sources` 增量 | `DB_FALLBACK: 49` | `DB_FALLBACK: 54`, `UNKNOWN: 1` |
| **恢复 Redis 之后**（`docker unpause` + 等待 6s） | | |
| 全部排空耗时（s） | `1.18` | `1.08` |
| `success / ledgerCount` | `200 / 200` | `200 / 200` |
| `discovery_sources` 增量 | `REDIS_WAKE_OR_RECHECK: 34`, `DB_FALLBACK: 8`, `REDIS_HEAD_DUE: 1` | `REDIS_WAKE_OR_RECHECK: 33`, `DB_FALLBACK: 6`, `REDIS_HEAD_DUE: 2` |

结论：断网期间双库均自动回落 `DB_FALLBACK`，零任务丢失；恢复后均自动切回 Redis 唤醒路径（耗时从 ~13s 骤降至 ~1.1s）。PostgreSQL 断网期观测到 `UNKNOWN: 1` 的边缘计数（对应 `DeferXWorker` 在 `clearStaleRedisHeadDue` / 空闲切换路径重置 `pendingRedisDiscoverySource = UNKNOWN` 的源码行为，不影响调度正确性，列入 P2 观测优化清单）。

---

### 3.6 场景 E：故障注入通知（E1）与终态清理速率（E2）

#### E1：瞬时故障（15%）+ 不可重试故障（5% + 15 条强制），200 条 keyed

*(覆盖参数：`max_attempts=3, initial_backoff=1s, max_backoff=3s`)*

| 指标 | MySQL 8.0.45 | PostgreSQL 15.20 |
| --- | ---: | ---: |
| `success / failed / ledgerCount` | `177 / 23 / 177` | `174 / 26 / 174` |
| `DeferXTerminalFailureNotifier` 通知总数 | `23` | `26` |
| 通知队列丢弃数 `droppedCount` | `0` | `0` |
| `last_error` 脱敏摘要样本 | `LISTENER:NonRetryableDeferXException` | `LISTENER:NonRetryableDeferXException` |

#### E2：单副本终态清理步长实测（1,500 条 `SUCCESS`，`interval=5s`, `retention=1s`）

| 指标 | MySQL 8.0.45 | PostgreSQL 15.20 |
| --- | --- | --- |
| 初始终态行数 | `1,500` | `1,500` |
| 剩余行数采样时间轴（`t_s: rows`） | `0.0:1500 → 2.6:1244 → 7.8:988 → 12.9:732 → 18.1:476 → 23.2:220 → 28.4:0` | `0.0:1500 → 2.6:1244 → 7.8:988 → 13.0:732 → 18.2:476 → 23.4:220 → 28.6:0` |
| **每轮删除行数 `deltas`** | **`[256, 256, 256, 256, 256, 220]`** | **`[256, 256, 256, 256, 256, 220]`** |
| 默认 `1h` 间隔下单副本理论日清理上限 | **`6,144 行/天`**（`256 × 24`） | **`6,144 行/天`**（`256 × 24`） |

---

## 4. 瓶颈分级清单与 `#27` 定向优化输入

| 优先级 | 瓶颈项 | 实测证据 | 源码位置 | `#27` 优化方向（严守单表/15 契约/19 配置） |
| --- | --- | --- | --- | --- |
| **P0** | **`afterCommit` 内 `REQUIRES_NEW` 导致 HikariCP 自死锁** | `concurrency=32 > pool=20` 时 MySQL 写入跌至 `6.03 tps`（漏入队 `33.15%`）、PG 跌至 `5.00 tps`（漏入队 `75.54%`）；即便 `16 < 20`，写入仍降 **2.25×～3.69×** | [JdbcDeferXScheduler.java](../../deferx-spring-boot-autoconfigure/src/main/java/io/github/codingox/deferx/internal/scheduler/JdbcDeferXScheduler.java#L77-L81)、[L148-L177](../../deferx-spring-boot-autoconfigure/src/main/java/io/github/codingox/deferx/internal/scheduler/JdbcDeferXScheduler.java#L148-L177) | 1. 严禁在 `afterCommit()`（外层连接尚未归还）内申请 `REQUIRES_NEW` 连接；改为 **`afterCompletion(STATUS_COMMITTED)`** 或异步解耦队列，彻底消除同池双连接自死锁；<br>2. 评估对新 `schedule()` 创建路径与 `reschedule`/`cancel` 路径的锁行/同步策略分离，压低正常写入往返开销 |
| **P0** | **`LuaDeferXRedisIndex` `mutation` 单线程 + 队列容量仅 16** | `ArrayBlockingQueue(16)` + 单线程 + `AbortPolicy` 在并发写入 `> 17` 时会立刻丢任务或触发 `500ms` 等待超时 | [LuaDeferXRedisIndex.java](../../deferx-spring-boot-autoconfigure/src/main/java/io/github/codingox/deferx/internal/redis/LuaDeferXRedisIndex.java#L73-L74)、[L142-L173](../../deferx-spring-boot-autoconfigure/src/main/java/io/github/codingox/deferx/internal/redis/LuaDeferXRedisIndex.java#L142-L173) | 扩大有界队列与/或支持受控异步提交、合理背压/降级策略（漏入队交由 DB 兜底），避免同步阻塞业务写入线程与误杀池资源 |
| **P1** | **`DeferXCleanup` 单轮硬上限 `256` 行** | 双库实测每轮精确截断为 `256`，默认 `1h` 间隔仅 `6,144 行/天/副本`，中高流量下终态行只增不减 | [DeferXCleanup.java](../../deferx-spring-boot-autoconfigure/src/main/java/io/github/codingox/deferx/internal/cleanup/DeferXCleanup.java#L38-L41) | 评估在不破坏既有契约的前提下提升内部批/轮上限（如按批稳步清理、有积压时自动缩短轮间或提高单轮预算），同步更新 `#12` 清理测试断言与文档 |
| **P2** | **纯 DB 多副本头部行锁争抢** | A1（10k 同秒到期，2 副本）：MySQL 冲突率 **`14.81%`**、PG **`7.60%`** | [DeferXWorker.java](../../deferx-spring-boot-autoconfigure/src/main/java/io/github/codingox/deferx/internal/worker/DeferXWorker.java#L89)、[L498](../../deferx-spring-boot-autoconfigure/src/main/java/io/github/codingox/deferx/internal/worker/DeferXWorker.java#L498) | 评估轻量候选打散 / 冲突退避策略（不引入 `SKIP LOCKED` 与额外队列，严守 ADR-0002/0004/0007） |
| **P2** | **Redis 断网期偶发 `discovery_source=UNKNOWN`** | PG `D` 场景暂停期出现 `DB_FALLBACK: 54, UNKNOWN: 1` | [DeferXWorker.java](../../deferx-spring-boot-autoconfigure/src/main/java/io/github/codingox/deferx/internal/worker/DeferXWorker.java#L664-L691)、[L1906](../../deferx-spring-boot-autoconfigure/src/main/java/io/github/codingox/deferx/internal/worker/DeferXWorker.java#L1906) | 核对 `clearStaleRedisHeadDue` 与回退发现路径的来源标注，消除非反射单测路径下的 `UNKNOWN` 标签 |
| **P2** | **轻量积压深度观测** | 高积压下除 `scheduled_to_finished` 外缺乏直接的 `pending` 积压水位查询指引 | 文档 / 观测资产（`#27` / `#28`） | 优先通过低侵入外部 SQL 采集 / Prometheus 模板提供，不新增第 20 项公开配置 |

---

## 5. 复现与清理记录

- 压测结束后，已清理临时 runner 容器、2 个测试遗留容器及远端临时工作目录；保留 Maven 本地缓存与基础官方镜像以供 `#27` 同口径对照复测。
- 宿主机既有的业务与基础设施容器全程保持运行，未停止、未修改其数据或配置。
