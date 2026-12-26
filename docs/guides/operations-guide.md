# DeferX 运维排障手册

- **文档日期**：2026-12-26
- **适用版本**：`0.1.0-SNAPSHOT`（代码基线 `6c41ef81a25391ff8e4e8e2d1b24750385bf2b57`）
- **定位**：面向平台/接入方运维的建表权限、容量选型、Redis 灰度降级、最终失败人工复核、积压应急与启动快失败排查。术语以 [GLOSSARY.md](../../GLOSSARY.md) 为准；契约以 [ADR 目录](../adr/)、[双库建表说明](../sql/2026-12-23-deferx-schema.md) 与[权威 DDL](../sql/2026-12-23-deferx-schema.md) 为准。
- **配套文档**：[使用手册](usage-guide.md) · [观测资产包](observability/README.md)（只读 SQL、Prometheus 告警规则、Grafana 面板）· [仓库 README](../../README.md)

> **真相源**：数据库 `deferx_task` 是唯一任务真相源；Redis 只是可选的低延迟唤醒加速器，不承载载荷与可靠性。最终失败以 DB 已提交的 `status=4` 为准。不要通过手工改写任务表状态来“修复”任务。

## 1. 建表、权限与启动前提

### 1.1 建表

Starter **不自动建表**，也不执行任何 DDL 迁移；接入方迁移流程需在启用 Starter 前执行权威脚本：

- MySQL（InnoDB，`5.7.44` / `8.0` 已验收；连接需支持 `utf8mb4` 且开启严格模式）：[docs/sql/deferx-mysql.sql](../sql/deferx-mysql.sql)
- PostgreSQL 15（数据库编码 UTF8）：[docs/sql/deferx-postgresql.sql](../sql/deferx-postgresql.sql)
- 表结构、19 列与四个索引契约说明：[docs/sql/2026-12-23-deferx-schema.md](../sql/2026-12-23-deferx-schema.md)

禁止修改索引、唯一约束语义或复制“只为测试通过”的方言变体；两脚本是唯一来源。`deferx_task` 是单表设计，不新增 `deferx_dlq`、`app_id` 或额外待执行表。

**索引名以权威 DDL 为准**（排查 `EXPLAIN` 时注意）：`uk_deferx_task_active (event_type, active_key)`、`idx_deferx_task_execute (status, execute_at, id)`、`idx_deferx_task_lease (status, lease_until, id)`、`idx_deferx_task_finished (status, finished_at, id)`。历史实测报告 `2026-12-26-issue27-backlog-optimization-and-rebenchmark.md` §1.1 注释里写作 `idx_deferx_task_due`，与当前权威 DDL 不一致；PostgreSQL 侧上述索引均为普通复合 B-tree 索引，不是部分索引（partial index）。积压查询以 `idx_deferx_task_execute` 为准（见 [观测资产包 SQL](observability/README.md)）。

### 1.2 最小权限

| 操作者 | 权限 | 说明 |
| --- | --- | --- |
| 迁移/DBA 账号（一次性） | `CREATE TABLE` / `CREATE INDEX`（或迁移窗口授权） | 执行权威 DDL；PostgreSQL 建空表及三个普通索引可在同一事务内完成 |
| 应用运行账号 | `SELECT`、`INSERT`、`UPDATE`、`DELETE` on `deferx_task` | 启动探测执行 `SELECT ... WHERE 1 = 0` 校验表与 19 列（需要 `SELECT`）；调度/Worker 需 `INSERT`、`UPDATE`、`SELECT`；`cleanup.enabled=true` 的实例需要 `DELETE`。若只在部分实例启用清理，可仅对这些实例的数据库账号授予 `DELETE` |
| 值班/监控只读账号 | 仅 `SELECT`（建议只授 `deferx_task` 的只读权限与有限查询超时） | 观测资产包中的只读 SQL；不要授予 `UPDATE`/`DELETE` |
| 人工复核/补偿 | 业务库对应权限；对 `deferx_task` 仍仅只读 | 禁止用 SQL 改 `status`、重置次数或改 `execute_at` 手工“重放” |

- 应用账号还需要自身业务表权限、事务权限；Starter 复用业务 DataSource，不持有独立连接池。
- 启动需要 Spring JDBC/事务 API 在类路径中且存在唯一匹配的 `DataSource` + `ResourceTransactionManager`（绑定同一数据源）；否则会启动失败（见[第 7 节](#7-启动快失败排查)）。
- 连接超时/锁等待属于业务连接池与数据库参数，Starter 不覆盖；观测资产包不会替你配置 HikariCP 指标，若需要连接池水位请确认应用已开启 Actuator/HikariCP 指标。

## 2. 容量与选型（实测边界）

以下实测全部来自 `linux/x86_64` **同一台 4 vCPU / 15 GiB 宿主**上的独立压测环境，**不是生产容量承诺或 SLO**：

- 组件：MySQL `8.0.45`、PostgreSQL `15.20`、Redis `6.2.24`（原生 `linux/amd64`）；应用为同一 Fat JAR 双副本 `app-1` + `app-2`，零业务耗时监听器。
- 应用配置：`deferx.worker.concurrency=8`（每副本，合计 16 槽位）；HikariCP `maximum-pool-size=20`、`minimum-idle=4`、`connection-timeout=5000ms`；`scan-interval` 留空保留模式感知默认（纯 DB `1s` / Redis `10s`）；租约 `30s` / 续租 `10s` / 上限 `5m`。除 `E2` 清理场景外关闭自动清理。
- 数据来源：[`#26` 双库高压积压与混沌实测](../reviews/2026-12-26-x86-64-backlog-and-chaos-benchmark.md)（历史基线，**其中 P0 Redis 写入自死锁已由 `#27` 修复**，不得再当作现状）、[`#27` 双库定向优化与同口径复测](../reviews/2026-12-26-issue27-backlog-optimization-and-rebenchmark.md)（当前行为）。
- 压测监听器没有业务动作、没有下游调用与长耗时；真实业务持续量还取决于监听耗时、业务 SQL、连接池余量、DB 规格与副本数，**真实业务容量属 `NOT VERIFIED`，上线前必须用自身监听器压测**。

### 2.1 实测吞吐与积压排空（`#27` 优化后）

| 场景（2 副本 × `concurrency=8`，零业务耗时监听） | MySQL 8.0.45 | PostgreSQL 15.20 |
| --- | ---: | ---: |
| Redis 写入峰值 `2,000` 条 × `32` 并发（超过连接池 `20`） | `3,638.35 tps`，`2,000/2,000` 落库、`ZCARD=2,000`、漏入队 `0`、超时 `0` | `5,541.70 tps`，`2,000/2,000`、`ZCARD=2,000`、漏入队 `0`、超时 `0` |
| Redis 写入加压 `5,000` 条 × `32` 并发 | `3,717.75 tps`，零超时零漏入队 | `7,630.09 tps`，零超时零漏入队 |
| 纯 DB 写入基线 `2,000` 条 × `32` 并发 | `2,530.36 tps` | `6,531.68 tps` |
| 10k keyed 同秒到期：纯 DB 排空吞吐 / 抢领冲突率 | `359.07 tps` / `46.45%`（DB CPU 均 `66.76%`） | `496.85 tps` / `43.22%`（DB CPU 均 `157.25%`，容器多核口径） |
| 10k keyed 同秒到期：开启 Redis 排空吞吐 / 冲突率 | `511.88 tps` / `0.36%` | `738.99 tps` / `0.22%` |
| 30k keyless 开启 Redis 排空吞吐 / 冲突率 | `548.10 tps` / `0.27%` | `868.36 tps` / `0.17%` |
| 10k keyed 排空延迟 P99（纯 DB） | `27,662 ms`（P50/P95：`15,284` / `26,749 ms`） | `19,954 ms`（P50/P95：`10,644` / `19,149 ms`） |
| 10k keyed 排空延迟 P99（Redis） | `19,424 ms` | `13,416 ms` |
| Redis 断网暂停（200 条）→ 恢复后耗时 | `13.74s` → `1.11s`，零丢失 | `13.59s` → `1.08s`，零丢失 |

> 解读边界：`A2`/`A3` 注入速率在 `#27` 大幅提升后，更多任务在同一倒计时窗口涌入队头，4 vCPU 宿主同时承载双副本与数据库（PostgreSQL 容器 CPU 均达 `163%～220%`），因此 `#27` 的 Redis 排空吞吐较 `#26`（MySQL `562.62` / PG `1,023.54 tps`）有所回落；这是同机 CPU 调度竞争下的共享环境结果，不代表写入路径回退（`B(redis)` 零超时零漏入队已验证）。`#26` 同口径曾测得开启 Redis 相对纯 DB 排空 `+90.7%`（MySQL）/ `+110.8%`（PG），冲突率从 `14.81%`/`7.60%` 降至 `0.37%`/`0.16%`；`#27` 也确认 Redis 下冲突率仍为 `0.16%～0.36%` 量级，而纯 DB 因 P2 打散导致冲突次数与 DB CPU 明显上升。`#27` 自身给出的选型结论：**中小流量用纯 DB；多副本同秒万级洪峰优先开启 Redis 6.2 加速**。

### 2.2 日量：实际持续业务量 vs 理论算术上限

先区分两个概念，严禁把理论算术上限当成已承诺日容量：

1. **实际持续业务量（未实测，`NOT VERIFIED`）**：业务每天真实产生、需要被监听器以真实业务耗时处理完的终态任务数。它受监听耗时、下游限流、业务 SQL、连接池等待、副本数与 DB 规格共同约束，必须用业务自身监听器压测。本文与两份实测报告都没有验证任何真实业务日量。
2. **理论算术上限（基于实测 tps 的简单乘法，仅作量级估算）**：假设监听零业务耗时、吞吐恒定、无故障无清理干扰，日处理条数 ≈ 实测排空吞吐（条/秒）× `86,400` 秒。按上表当前 `#27` 同秒到期排空速率：
   - 纯 DB：MySQL `359 tps` ≈ `3,102 万条/日`理论值；PG `497 tps` ≈ `4,293 万条/日`理论值；
   - 开启 Redis：MySQL `512～548 tps` ≈ `4,423 万～4,736 万条/日`理论值；PG `739～868 tps` ≈ `6,385 万～7,502 万条/日`理论值。
   这些数字仅说明“在这台 4 vCPU 共享压测机上，把实测排空速率连续跑满 24 小时”的算术结果，**不是可持续业务容量**，也忽略了清理、恢复、监控、故障切换与真实监听耗时；实际规划应保留充足余量，不能按此数字排产。

**集中到期洪峰才是延迟任务的主要矛盾**：日总量小但集中在同一秒到期，也会产生与“日量”不相称的瞬时排空压力。可按下列方式估算：

- 令集中同秒到期条数为 `B`，可接受的排空窗口为 `T` 秒，则所需有效排空速率约 `B / T`；对照实测：`B = 10,000` 条在测试环境下需要约 `10～28` 秒量级才排空（实测 P99 见上表），这还没有业务监听耗时。
- 若业务每天新增 `N` 条、其中峰值 `P%` 集中在 `W` 分钟内到期，则峰值到期速率为 `N × P% / (W × 60)` 条/秒，应显著低于对应场景的实测排空速率并留余量；高过实测值说明需要削峰、扩容或更换方案，而不是继续上调并发。
- 日均终态行数 `D` 还决定清理与稳态行数（见 [2.4](#24-cleanupinterval-调优区间与劝退场景)）：默认 30 天保留期下稳态约多保留 `30 × D` 行（算术估算，未含活跃行与清理积压）。

### 2.3 何时启用 Redis 与 HikariCP 起点

**Redis 选型**

- 继续纯 DB（`deferx.redis.enabled=false`，默认）：
  - 单副本或低/中流量、到期较分散、对额外中间件依赖敏感的接入；
  - 可接受纯 DB 的 `scan-interval` 默认 `1s` 与多副本尾部行锁争抢；
  - 上线后 `EXPLICIT_REFUSAL` 占比与 P99 积压延迟可接受、DB CPU 有余量。
- 启用 Redis（显式 `deferx.redis.enabled=true`，并保证唯一 `RedisConnectionFactory` 与可用前缀）：
  - 多副本 + 集中到期洪峰（`#27` 指引：多副本同秒万级洪峰优先开启 Redis 6.2 加速）；
  - 纯 DB 观测到较高 `EXPLICIT_REFUSAL` 占比或积压延迟随副本数增加反而恶化；
  - 能承担 Redis 依赖、前缀命名隔离与额外运维成本。注意启用后 `scan-interval` 默认变为 `10s`（DB 兜底扫描变稀；若担心兜底延迟可显式覆盖，但显式值同时覆盖两种模式），且创建/改期/取消路径增加 Redis 同步开销。Redis 断网/暂停期间自动回退 DB，恢复后自动切回（实测见上表），不会丢任务。
- 不要为了“看起来更快”盲目开启 Redis：它改变不了业务监听耗时与下游瓶颈，也不是高可用队列。前缀必须按应用+环境隔离（`deferx:<环境>:<应用名>` 或显式 `deferx.redis.prefix`）；同组副本前缀必须一致、滚动发布不改名，不同组不得重名。无法可靠解析应用名/唯一环境时必须显式配置，否则启动失败。禁止手工向该 ZSET 添加成员或改写分值。

**HikariCP 起点（非公式承诺）**

- 压测基线：每副本 `deferx.worker.concurrency=8`、`maximum-pool-size=20`、`minimum-idle=4`、`connection-timeout=5000ms`，双副本合计 16 个执行槽。`#27` 修复后，并发写入 `32 > 池 20` 的 Redis 写入峰值不再自死锁（见 [2.1](#21-实测吞吐与积压排空27-优化后)）。
- 估算起点：每副本池大小至少覆盖“执行槽可能同时占用的连接数 + 业务监听自身所需连接数 + 后台短事务余量”。若监听方法全程持有 1 个事务连接，`concurrency=8` 时 8 个槽即最多占 8 条；其余需留给领取、续租、结果回写、过期恢复、清理与 Redis 对账等短事务以及监听内部并行查询（如 `REQUIRES_NEW`、下游 DB 调用）。
- 保守起点可先取“并发槽位数 + 监听额外连接需求 + 少量后台余量”，但不套用固定公式；**压测基线 `20` 只是已实测的一个点**，不是对所有业务的最优值。上线前检查 `hikaricp_connections_pending`、连接获取超时日志、数据库 CPU/锁等待与续租失败日志，按实测调整。连接池配置是接入方职责，Starter 不自报连接池指标（需应用自身开启 HikariCP 指标）。
- 不建议配置 `worker.concurrency` 大于所在副本连接池的可用连接数，也不建议把多副本 `concurrency` 总和调到超过下游并发能力；默认 `concurrency=4`，多副本合计槽位须核对。

### 2.4 `cleanup.interval` 调优区间与劝退场景

**现状与内部上限（源码核对基线 `DeferXCleanup`）**

- 单批删除上限 `INTERNAL_BATCH_LIMIT = 100` 行；单轮跨 `SUCCESS`/`CANCELLED`/`FAILED` 合计最多扫描 `INTERNAL_ROUND_LIMIT = 5,000` 行（内部参数，不新增第 20 项公开配置）。
- 默认 `interval=1h`：每轮结束后等待 1 小时再扫；理论上限 `5,000 × 24 = 120,000 行/天/副本`。
- 实测 `E2`（单副本，测试时显式设 `interval=5s`、`retention=1s`，每 2.5s 采样）：`1,500` 条终态 `1` 轮 `[1500]` 清空（观测跨度 `4.2s`）；`6,000` 条终态精确两轮 `[5000, 1000]` 清空（观测跨度 `8.3s`/`8.4s`）。**这些耗时是测试间隔与采样设置下的观测结果，不等价于默认 `1h` 间隔下每轮耗时，也不是清理吞吐承诺**；它们验证了单轮 `5,000` 预算与批量生效。
- 清理只删各终态中 `finished_at < DB当前时间 - 该状态保留期` 的行；`failed-retention=never` 时永不查询/删除 `status=4`；`PENDING`/`PROCESSING` 永不清理。多个副本同时清理是幂等的（可能重复扫描同一批候选，零行删除不是失败），但保留策略须一致，只在一台关闭不能阻止其他实例清理。

**调优建议区间（基于理论上限的经验区间，需以实际终态日量 `D` 核算）**

| 日均终态行数 `D`（全库合计，按单副本清理计） | 理论所需最少轮次/日 `D / 5,000` | 建议 `cleanup.interval` |
| --- | --- | --- |
| `≤ 60,000`（理论余量 ≥ 2×） | ≤ 12 | 保持默认 `1h`（24 轮理论 12 万行） |
| `~120,000`（接近理论上限） | ~24 | 维持 `1h` 并监控清理积压，或缩至 `45m～1h` |
| `~240,000` | ~48 | `30m`（48 轮理论 24 万行，无余量）；建议 `20m～30m` 并压测 |
| `~480,000` | ~96 | `15m` 左右，且需评估 DB 负载；建议 `15m～20m` |
| `> 480,000` 且为单副本清理 | > 96 | 低于 `15m` 继续缩短间隔的收益有限、扫描与 DB 争用上升；应增加开启清理的副本数（每副本独立获得 `5,000/轮` 预算，理论能力随副本线性放大，但共享 DB 负载也上升）或推进冷热归档，不建议继续压缩到分钟级以下 |
| 首次启用时存在大量历史终态积压 | 一次性追赶 | 可在低峰临时缩短间隔或由 DBA 评估离线清理；即使 `D` 很小，100 万历史行按默认 `1h` 也需约 200 轮（约 8 天以上）才追平，之后恢复默认 `1h` |

- 一般建议运行区间：**默认 `1h` 为基线；按终态日量在 `15m～6h` 间调整**；`6h` 适合日终态量很小（如 `< 2 万/日`）且希望减少扫描的接入；不建议低于 `5m`（全天 288 次扫描，收益仅对超大日量成立且会与业务争 DB），更不应设为秒级（仅测试用）。`interval` 合法下限是 `>= 1ms`，但合法不等于运维上合适。
- 缩短间隔只提高“每天可扫描的候选总量”；保留期越长稳态行数越多，首次上线/调大保留期时需按历史量另行估算追赶时间。`retention` 变更影响历史行是否符合清理条件，且清理删除不可恢复；多副本务必同步策略后再滚动变更。

**劝退场景（不适合用 DeferX 或需先改方案）**

- 需要 Cron 表达式、自然日零点定时、精确毫秒级 SLA 或替代通用消息队列/高吞吐流处理；
- 跨应用共享同一队列或跨应用投递（V1 仅同应用内消费，每应用独立数据库）；
- 持续业务量远超实测排空能力、单秒百万级洪峰且无削峰/限流方案，或指望靠调大 `concurrency` 线性扩展（受 DB 行锁与连接池限制）；
- 业务监听非幂等、无法做 DB 最新状态条件更新/幂等台账（可能重复执行）；
- 单次执行长时间超过 `max-duration` 又无法按应用调优租约与执行上限，或任务必须“绝不重复执行”；
- 要求每条最终失败 100% 可靠送达下游工单/MQ（通知为 at-most-once，需另设持久化通道/Outbox）；
- 需要动态破坏性修改事件字段/业务标识的滚动发布，或希望 Starter 自动建表/迁移；
- 千万级历史行长期保留且不接受归档，或在业务库高负载实例上与核心交易争抢资源又无独立评估。

## 3. Redis 灰度、降级与恢复

**灰度启用步骤**

1. 确认基线稳定：先以默认 `deferx.redis.enabled=false` 纯 DB 运行，记录吞吐、积压、`EXPLICIT_REFUSAL` 与 DB 水位。
2. 准备 Redis（6.2.x 为最低验收目标，共享实例必须按应用+环境隔离前缀），确认应用内只有一个可用的 `RedisConnectionFactory`（多候选需 `@Primary`，否则启动失败）。
3. 配置前缀：显式 `deferx.redis.prefix`（推荐）或确保 `spring.application.name` 与唯一激活 profile 可可靠解析；同组所有副本前缀完全一致，滚动发布期间不变更。
4. 灰度开启：先把一个副本设为 `deferx.redis.enabled=true`，其余副本保持纯 DB 或逐个切为同前缀；注意 `scan-interval` 未显式配置时该副本默认从 `1s` 切为 `10s`。观察 `deferx_worker_discovery_total{source=~"REDIS_WAKE_OR_RECHECK|REDIS_HEAD_DUE|DB_FALLBACK"}`、写回/领取结果与业务积压。
5. 全量开启并保留 DB 兜底扫描（正常模式仍每 `scan-interval` 查一次 DB；Redis 只是加速）。

**降级与恢复行为**

- 启动时 Redis 暂时离线不会阻断应用启动或 DB 调度；若前缀错误、缺依赖、缺唯一连接工厂则在启动阶段直接失败（不静默降级）。
- 运行中断连/暂停：自动回退 DB 路径（发现来源计入 `DB_FALLBACK`），任务不丢失；`#26`/`#27` 实测断网期间 200 条可于约 `13～14s` 排空，恢复后约 `1.1s` 完成剩余排空（同机压测口径）。PG 断网期间偶发 `discovery_source=UNKNOWN` 是既有有意归类逻辑，不影响正确性。
- 恢复：先恢复订阅，再主动重查队头（`REDIS_HEAD_DUE`）；断网期间提交后同步失败的索引会由 DB 兜底补齐。Worker 领取时始终按 DB 状态与租约裁决，Redis 中陈旧/幻影线索会被安全拒绝，不需要人工清 ZSET。
- 应用关闭 Redis 加速：滚动将各副本改回 `deferx.redis.enabled=false`（需重启生效，不支持热更新）。相关 Redis 键（`<prefix>:queue`、`<prefix>:wake`）不承载任务事实；Redis 不可用时也无需人工干预。
- 灰度期观测同步失败：`WARN` 日志关键字 `DeferX Redis 索引同步失败，DB 任务已提交`（DB 结果已提交，仅索引同步失败，不影响任务正确性）；`DeferX Redis 对账队列已满，已交由 DB 兜底` 表示外层事务提交后的异步对账队列满，仍由 DB 兜底，排查高写入并发与 Redis 延迟。

## 4. `status=4` 人工复核与业务补偿（非编辑状态）

**边界（ADR-0014/0019）**：`status=4 (FAILED)` 是最终失败事实记录（逻辑死信），只保留脱敏 `last_error`，**不包含 payload 的完整排查入口**，也不证明业务动作没有发生（例如旧进程可能已发出外部请求后才失权/耗尽）。DB 是精确账本；日志/指标/通知是 at-most-once，可能漏报。

**复核步骤（全程只读任务表，禁止编辑 `deferx_task`）**

1. 从告警/日志/指标拿到 `taskId` 与 `eventType`，用 [观测资产包](observability/README.md) 的单行只读查询核对 DB 当前行：`status=4`、`event_type`、`attempts`/`max_attempts`、`finished_at`、`last_error` 前缀。若 `status` 不是 `4`（如仍在 `0 PENDING` 等待重试），则尚未最终失败，不要按最终失败补偿。保留期内 `status=4` 行可能在到期后被清理（默认 30 天，`failed-retention=never` 则永久保留）。
2. 到**业务库**核实对应业务记录的当前状态与最新截止时间，并核对所有外部副作用的实际结果（是否已关单、已支付、已退款、已发短信等）。`last_error` 只是脱敏分类摘要，不是根因全文；需要根因时结合应用日志（`event=deferx.task.terminal_failed`）与业务侧日志排查。
3. 判断是否仍需补偿：
   - 业务目标已达成或条件不再成立 → **不补偿**；记录复核结论即可。
   - 仍需执行 → 通过**经授权的业务入口**执行补偿动作，或使用该业务当前数据走正常 `schedule()` 创建新任务（新任务获得新 `taskId`）。
4. 防重：
   - 新任务与旧任务的 `taskId`/`executionId` 不同，**不能只靠新的任务 ID 挡住旧任务已经完成的副作用**；跨任务防重应使用业务操作标识或带原子状态条件的业务写入。
   - 若同事件类型 + 同一业务标识已有活跃任务，`schedule()` 会返回 `AlreadyExists` 而不覆盖；此时由业务判断是复用/改期现有活跃任务还是等待，不要强改表。
   - 同一旧任务的重试幂等键（`executionId`）只适用于仍活跃的同一任务；任务已 `FAILED` 后不再自动重试。
5. 观察新任务/补偿结果；确认旧 `status=4` 记录保留符合策略。若同类失败反复出现，按[第 5 节](#5-积压应急)与观测面板排查根因，而不是批量手工重放。

**明确禁止**

- 直接 `UPDATE deferx_task SET status=0`、清空 `attempts`/`finished_at`/`last_error`、把 `status=4` 改回 `PENDING` 或 `PROCESSING`；
- 复制旧 `payload` 批量重新 `INSERT` 绕过 `schedule()` 与事件契约校验，或向 Redis ZSET 手工加成员“重放”；
- 把“未收到通知回调”当成“没有最终失败”；未收到通知应改为按 DB `status=4` 对账补查。

## 5. 积压应急

**识别信号**

- 只读 SQL（[MySQL 版本](observability/mysql-readonly-queries.sql) / [PostgreSQL 版本](observability/postgresql-readonly-queries.sql)）：`due_backlog`（到期未领取数）上升、`oldest_due_lag_sec` 持续增大。积压主查询按 `idx_deferx_task_execute (status, execute_at, id)` 设计，数据分布变化时优化器可能选择其他 status 前导索引或顺序扫描，具体计划以 `EXPLAIN` 为准（实测记录见[观测资产包](observability/README.md#6-只读-sql查询范围索引与实跑验证)）。
- 指标：`deferx_worker_claim_total{outcome!="COMMITTED"}` 增加、`EXPLICIT_REFUSAL` 占比升高、`deferx_worker_handoff_total{outcome="SKIPPED_OWNERSHIP_LOST"}` 增加、`deferx_worker_writeback_total{outcome!="COMMITTED"}` 增加、`deferx_worker_listener_seconds` 变慢、`deferx_worker_discovery_total{source="DB_FALLBACK"}` 升高、终态失败 `LEASE_EXPIRED_EXHAUSTED` 增加。
- 日志关键字：`DeferX 领取任务失败`、`DeferX 过期恢复未确认成功`、`DeferX 监听执行失败`、`DeferX 成功回写未获执行权`、`DeferX 续租失败`、`DeferX Redis 发现失败，回退 DB`。
- 说明：Starter 本身不导出积压深度 gauge（不新增第 20 项配置、不自报 backlog）；积压水位由外部只读 SQL 或数据库指标采集。

**处置顺序（先止血再定位，避免把 DB 压垮）**

1. **确认真相与范围**：运行只读 SQL 看 `status=0` 到期积压与最老延迟、`status=1` 且 `lease_until` 已过期的行；查看是否有副本 `deferx.worker.enabled=false`（关停副本不消费不恢复，需确认其他副本在线）。若积压但所有副本都不消费，先恢复副本。
2. **检查基础设施瓶颈**：DB CPU/锁等待/慢查询、连接池 `pending` 与获取超时、`scan-interval` 是否被误配过大、Redis 是否离线（离线会走 `DB_FALLBACK`）、是否存在长时间运行的业务监听（`listener` 慢或卡住占满槽位）。
3. **可用的缓解手段**（按影响从小到大、逐项验证）：
   - 业务监听变慢或下游限流：先修业务/下游；避免此时继续调大并发导致雪崩。
   - 多副本 + 集中同秒到期 + 纯 DB：按[第 3 节](#3-redis-灰度降级与恢复)灰度启用 Redis 加速（冲突率可大幅下降），并保留 DB 兜底。
   - DB 有余量且连接池足够：经评估后适度提高 `worker.concurrency`（同步核对连接池与下游容量），或增加读同库的副本数；满载时新增副本只增加冲突与 DB 压力，需先确认 DB 尚有余量。
   - DB 成为瓶颈：可暂时关闭部分非关键实例的 `cleanup.enabled` 减少删除负载（注意多副本中只要还有一台开启清理仍会清理；全部关闭后历史不再自动清除），或临时调大 `cleanup.interval`；不要通过删活跃行来降积压。
   - 重试风暴：大量普通失败导致退避重试叠加，先修根因；若确需临时缓解，可调大 `initial-backoff`/`max-backoff`（只影响后续重试计算，不重算已写入的 `execute_at`），不要改成负值或零。
   - 租约恢复慢：确认至少一个副本启用 Worker 且 `recovery-interval` 未被调得过大；不要手工把 `PROCESSING` 改回 `PENDING`，DB 租约到期后由恢复循环按尝试次数与退避裁决（次数耗尽会进入 `FAILED`，需按第 4 节复核补偿）。
4. **应急后复盘**：核对 `due_backlog` 归零、`status=1` 过期行消失、`terminal_failed` 是否异常升高；将临时改动恢复为常规配置并补压测依据。禁止用 `UPDATE`/`DELETE` 活跃任务行或直接操作 Redis 来“清积压”。

## 6. 运行日志与告警入口

可观测资产（可选 Micrometer 桥接的精确指标名/标签、无数据限制、示例阈值、Prometheus 告警规则、Grafana 面板、双库只读 SQL）统一在 [docs/guides/observability/README.md](observability/README.md)，此处不重复。要点：

- 指标与告警阈值**不是 SLO**，示例阈值需按业务与压测结果调整；指标是内存累计、按副本分散、重启清零，无数据不等于零失败；精确计数以 DB 只读 SQL 为准。
- 最终失败结构化日志行：`event=deferx.task.terminal_failed taskId=... eventType=... attempts=... maxAttempts=... category=... subReason=... lastError=... finishedAt=...`（脱敏字段；不含载荷、业务标识、备注、领取标识）。
- Starter 不自带钉钉/邮件/Webhook 发送器；告警路由、聚合、静默与升级由接入方现有观测平台负责。`DeferXTerminalFailureNotifier` 是同步调用、at-most-once，接入方须自行外移到有界异步线程池并承担丢弃后的 DB 对账。

## 7. 启动快失败排查

以下错误均在启动阶段抛 `IllegalStateException`（或监听注册相关异常），不会静默跳过或降级；按日志错误文本直接定位：

| 现象/错误关键字 | 原因 | 处置 |
| --- | --- | --- |
| `DeferX 已启用 (deferx.enabled=true)，但当前类路径缺少必需的 Spring JDBC / DataSource 依赖` | 启用了 Starter 但类路径缺 `spring-jdbc` / `DataSourceTransactionManager` 等 | 引入 `spring-boot-starter-jdbc`（或业务自备 spring-jdbc），或显式 `deferx.enabled=false` |
| `未找到可用的 DataSource Bean` / `未找到可用的 PlatformTransactionManager Bean` | 没有数据源或本地事务管理器 | 配置唯一数据源与事务管理器，或 `deferx.enabled=false` |
| `找到多个候选 DataSource Bean [...] 无法唯一确定` / 多个 `PlatformTransactionManager` | 存在多个候选且没有唯一 `@Primary` | 将目标数据源/事务管理器标 `@Primary` 或合并 Bean；V1 不支持动态数据源路由 |
| `DeferX 不支持非 JDBC 本地事务管理器 Bean` / `资源工厂不是 DataSource` / `DataSource [...] 与事务管理器 [...] 绑定的 DataSource 引用不一致` | 事务管理器不是绑定该 DataSource 的本地 JDBC 事务管理器，或额外包装导致引用不一致 | 使用绑定同一 DataSource 的 `DataSourceTransactionManager`（仅允许同实例或 `TransactionAwareDataSourceProxy` 包装） |
| `不支持的数据库方言 [...]` | 数据库产品不是 MySQL / PostgreSQL | V1 仅支持 MySQL 5.7.44+ 与 PostgreSQL 15+（已验收） |
| `初始化探测 DataSource [...] 失败` / `校验任务表 deferx_task 失败` | 连接失败、未执行 DDL 或缺列/表名不符 | 先执行权威 DDL（MySQL / PostgreSQL 脚本），检查账号权限与连接配置；Starter 不会自动建表 |
| `DeferX 已启用 (deferx.enabled=true)...` 但无表（连到错误 schema/数据库） | 数据源指向的库未建表 | 核对 JDBC URL/当前 schema；确认同一数据源上建表 |
| `DeferX 事件类型 [X] 重复注册监听` | 同一应用内同 `@DeferXType` 名称出现多个监听方法 | 每个事件类型只保留一个监听方法；不同应用才可复用同一名称 |
| `DeferX 监听方法 [...] 必须为 public` / `不能为 static` / `返回类型必须为 void` / `参数签名非法` / `第二个参数必须为 DeferXContext` | 监听方法签名不符合契约 | 改为公开非静态同步 `void` 方法，参数 `(Event)` 或 `(Event, DeferXContext)` |
| `DeferX 不支持异步监听方法 [...]（@Async）` | 监听方法或类上标了 `@Async` | 移除 `@Async`；外部耗时操作需在业务方法内自行评估（仍须同步返回完成业务结果） |
| `DeferX 监听方法 [...] 无法通过当前 Spring 代理调用` / `事件类 ... 必须声明唯一的 @DeferXType` / 多个 `@DeferXKey` / 不支持的标识类型 | JDK 动态代理未暴露方法、事件类未标 `@DeferXType`、多个标识或标识类型不受支持 | 暴露接口方法/调整代理；事件类仅标一个 `@DeferXType`；最多一个 `@DeferXKey`，类型限 `String`/`int`/`Integer`/`long`/`Long`/`UUID` |
| `deferx.retry.max-attempts 必须为正整数` / `initial-backoff` / `max-backoff` / `initial-backoff 不得大于 max-backoff` | 全局或监听级重试配置非法、为 0/负或初始大于上限 | 修改为合法正时长并保证 `initialBackoff <= maxBackoff` |
| `deferx.worker.concurrency 必须 >= 1` / `scan-interval 必须为正时长` / `shutdown-timeout 必须为非负时长` / `max-duration (...) 不得小于 lease-duration` / `recovery-interval/lease-duration/renew-interval 必须至少为 1ms` | 运行参数越界 | 按使用手册第 3 节约束修正配置 |
| `deferx.cleanup.interval` / `success-retention` / `cancelled-retention` 等 `必须至少为 1ms`；`deferx.cleanup.failed-retention 必须为至少 1ms 的时长或 never` | 清理配置非法、为空或小于 1ms | 使用正时长（如 `30d`），失败保留期可为 `never`；不要填 `0`/负值 |
| `DeferX Redis 加速已启用 (deferx.redis.enabled=true)，但当前类路径缺少必需的 Spring Data Redis 依赖` | 开了 Redis 但缺 `spring-boot-starter-data-redis` 或依赖被排除 | 引入 Redis 依赖，或设 `deferx.redis.enabled=false` 保持纯 DB |
| `deferx.redis.enabled=true 需要唯一可选的 RedisConnectionFactory；候选：[...]` | 没有或有多个 `RedisConnectionFactory` Bean | 提供唯一工厂/标 `@Primary`，或关闭 Redis 加速 |
| `Redis 加速需要有效的 deferx.redis.prefix，或明确的应用名和唯一激活环境` | 启用 Redis 时既未显式配置前缀，又无法从 `spring.application.name` + 唯一 profile 可靠生成 | 显式配置同组一致的 `deferx.redis.prefix`，或规范应用名与唯一环境标识 |
| `DeferX 检测到多个非 @Primary MeterRegistry Bean，已跳过自动指标桥接`（`WARN`，不阻断启动） | 存在多个未标 `@Primary` 的 `MeterRegistry` | 如需要指标，保留唯一 `MeterRegistry` 或标 `@Primary`；否则忽略但会没有指标输出（非启动失败） |
| 应用启动正常但所有 `DeferXScheduler` 调用都抛 `IllegalStateException` 含 `deferx.enabled=false` | 本实例全局关闭 | 设计如此：禁用分支保留可注入 Bean 但拒绝所有调用（含 `find`），不探测 DB/Redis；按需调整 `deferx.enabled` |
| `IllegalArgumentException`（调用期，非启动期） | 未注册事件、错误标识类型、无键事件按键操作、非法时间（超公共窗口）、标识为空/超 512 字节/含 `U+0000` 等 | 按使用手册核对事件类型、标识类型/长度/字符与时间窗口；参数错误不写表 |

> 若表存在但列缺失/旧版本 DDL，启动探测同样失败并提示 `校验任务表 deferx_task 失败...请先执行仓库权威 DDL 脚本`；不要用 `CREATE TABLE IF NOT EXISTS` 掩盖结构差异。`deferx.enabled=false` 时不探测表与 Redis、不注册监听、不启动领取/恢复/续租/清理线程。

## 8. 验证记录与未验证边界

- **已实测依据（来自仓库评审报告，本文不重跑压测）**：双库容量/冲突/Redis 断网恢复/清理步长数字来自 [`2026-12-26-x86-64-backlog-and-chaos-benchmark.md`](../reviews/2026-12-26-x86-64-backlog-and-chaos-benchmark.md) 与 [`2026-12-26-issue27-backlog-optimization-and-rebenchmark.md`](../reviews/2026-12-26-issue27-backlog-optimization-and-rebenchmark.md)；历史 P0 已由 `#27` 修复，不再作为现状描述。
- **VERIFIED（本次文档交付验证）**：只读 SQL 在隔离临时容器（MySQL 8.0.45 / PostgreSQL 15.20，加载仓内权威 DDL，合成夹具）真实执行与 `EXPLAIN` 索引核对；文档链接与锚点检查；19 项配置与配置清单/源码/metadata 对照；Prometheus 规则语法与代表性单测、Grafana JSON 解析；详见 [观测资产包 README](observability/README.md#7-验证状态清单)。
- **NOT VERIFIED**：真实业务监听器下的日容量与延迟、生产级 Redis 集群/高可用拓扑（实测为单机 Redis 6.2.24）、跨版本滚动发布中的 C1 破坏性变更演练、人工补偿流程的实际业务演练；这些需接入方按自身系统验证后再上线。
