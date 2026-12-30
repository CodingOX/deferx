# DeferX 运维排障手册

- **文档日期**：2026-12-30
- **适用版本**：`0.2.0+`
- **代码基线**：`245378433202bdb1b2cabdbc472119547828cfe6`（tag `v0.2.0`）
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
- 数据来源：[`#26` 双库高压积压与混沌实测](https://github.com/CodingOX/deferx/blob/v0.2.0/docs/reviews/2026-12-26-x86-64-backlog-and-chaos-benchmark.md)（历史基线，**其中 P0 Redis 写入自死锁已由 `#27` 修复**，不得再当作现状）、[`#27` 双库定向优化与同口径复测](https://github.com/CodingOX/deferx/blob/v0.2.0/docs/reviews/2026-12-26-issue27-backlog-optimization-and-rebenchmark.md)（当前行为）。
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
| Redis 暂停期间（`docker pause`，200 条 keyed）经 DB 兜底排空 | `13.74s`，`200/200` 成功、零丢失 | `13.59s`，`200/200` 成功、零丢失 |
| 取消暂停并等待 `6s` 后**另测** 200 条（Redis 恢复路径） | `1.11s`，`200/200` | `1.08s`，`200/200` |

> Redis 场景口径（数据取自 `#27` 复测）：暂停期间那 200 条任务已经通过 DB 兜底全部排空（`13.74s` / `13.59s`，`200/200`、零丢失）；取消暂停并等待 `6s` 后的 `1.11s` / `1.08s` 是**另测一批 200 条**在 Redis 恢复路径下的排空耗时，不能当作“故障切换到 Redis 的耗时”，也不是“清空暂停期剩余积压的耗时”（暂停期那批已排空）。Redis 断连/暂停期间的到期发现与处理由 DB 兜底完成，**不保证把缺失或未写入的索引回填进 ZSET**。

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

- 单批删除上限 `INTERNAL_BATCH_LIMIT = 100` 行；单轮跨 `SUCCESS`/`CANCELLED`/`FAILED` 合计最多扫描 `INTERNAL_ROUND_LIMIT = 5,000` 行（内部参数，不新增第 20 项公开配置）。单轮预算按**扫描到的候选数**扣减，实际删除行数受并发清理/候选已被删等影响可能小于扫描数。
- **每轮有执行耗时**：一轮扫描/删除耗时记为 `T_round`（对目标 DB 实测，受行宽、索引、并发、锁等待影响），轮与轮之间还要等 `cleanup.interval`（记为 `I`）。因此单副本理论上限不是简单的 `24h / I × 5,000`，而是“每天至多 `floor(86,400 / (I + T_round))` 轮 × 每轮实际有效删除行数（≤ 5,000）”。下面的表格只在**零执行耗时、每轮都能满额删除 5,000 行、单副本独占无重叠**的假想上限下做算术比较，**不是容量承诺或推荐值**。
- 默认 `interval=1h`：每轮结束后等待 1 小时再扫；零执行耗时假想上限 `5,000 × 24 = 120,000 行/天/副本`，实际有效删除量低于此值。
- 实测 `E2`（单副本，测试时显式设 `interval=5s`、`retention=1s`，每 2.5s 采样）：`1,500` 条终态 `1` 轮 `[1500]` 清空（观测跨度 `4.2s`）；`6,000` 条终态精确两轮 `[5000, 1000]` 清空（观测跨度 `8.3s`/`8.4s`）。**这些观测跨度包含测试用 5s 间隔与 2.5s 采样粒度，`#27` 没有单独隔离出纯执行耗时 `T_round`，不能当作默认 `1h` 间隔下每轮耗时，也不能当作生产清理吞吐**；它们只验证了单轮 `5,000` 预算与批量生效。
- 清理只删各终态中 `finished_at < DB当前时间 - 该状态保留期` 的行；`failed-retention=never` 时永不查询/删除 `status=4`；`PENDING`/`PROCESSING` 永不清理。

**按实际有效删除率与余量核算（而非按间隔拍脑袋）**

1. 在目标库（贴近真实行宽与业务并发）测量单轮执行耗时 `T_round` 与“每轮实际删除行数”（包括与业务争抢时的锁等待）；结合 `cleanup.interval=I` 计算单清理器的**实测日有效清理量** `R_eff ≈ floor(86,400 / (I + T_round)) × 每轮实际删除行数`。`5,000` 只是扫描预算上限，不是实测删除速率。
2. 规划必须覆盖“日均新增终态行数 `D` + 积压回欠账速度”，并保留安全余量（建议至少覆盖 `1.5～2 × D` 的有效清理能力，具体按保留期、突发峰值和运维容忍度确定）：要求 **`R_eff ≥ 余量系数 × D`**。若不足，先增加实际清理能力（见下）或推进归档/业务侧调整保留策略；**缩短保留期不会提高清理吞吐**，反而会让更多历史行提前符合条件、扩大待清理工作量与 DB 峰值，可能加重欠账，不能当作追赶手段；也不能只看 `I` 的理论轮数。
3. **用实际值监控欠账（Q11 解读）**：`Q11` 只返回各终态最老的 `finished_at` 原始值，不能机械地拿它和“当前时间 − 保留期”一比就判故障：
   - **排除 `never`**：若某状态配置为永久保留（如 `failed-retention=never`），该状态永不清理，Q11 中该状态的最老值持续变老属预期，不是欠账，应忽略该行（多副本策略不一致时以仍会删除该状态副本的策略为准）。
   - **给正常间隔留余量**：即使有限保留期，清理器只在每轮执行并等待 `I` 后再次扫描，且每轮有执行耗时 `T_round`；记录超过保留期后仍可合法多保留约 `I + T_round`，并受轮次/候选预算影响。欠账信号应是 `oldest_finished_at` **持续**早于“DB 当前时间 − 对应保留期 − `I` − `T_round`（再留观察余量）”，或在有效清理能力不足时持续变老/趋势上升，而不是瞬时超过保留期就判定清理异常。

| 日均新增终态行数 `D`（全库合计） | 零执行耗时理论最少满额轮次 `D / 5,000` | 按 `24h / I` 的零耗时假想上限对比 | 结论（须再用实测 `R_eff` 与余量复核） |
| --- | ---: | --- | --- |
| `≤ 60,000` | ≤ 12 | 默认 `1h` 有 24 轮假想容量（≥ 2× 假想余量） | 可作为默认 `1h` 的起点；仍会因 `T_round`、实际删除率与业务争用降低余量，需监控 Q11 欠账 |
| `~120,000` | ~24 | `1h` 的 24 轮假想容量刚好等于 `D`，**余量为 0** | 不能仅凭公式认定安全；需实测 `R_eff`（含 `T_round`），若不足应扩实际清理能力或归档，不能假设默认 `1h` 必然跟上 |
| `~240,000` | ~48 | `30m` 假想 48 轮 = 24 万/日，**零余量**；`20m` 假想 72 轮 = 36 万/日（1.5× 假想） | `30m` 无余量、`20m` 也只在零执行耗时的假想下成立；只有实测 `R_eff ≥ 余量系数 × D`（含 `T_round` 与真实删除率）后才可缩短到对应间隔，否则扩清理器/归档 |
| `~480,000` | ~96 | `20m` 假想 72 轮 × 5,000 = **36 万/日 < 48 万/日，必然不足**；`15m` 假想 96 轮 = 48 万/日，**零余量、零执行耗时假设**，实际 `T_round > 0` 即低于 `D`（如假想 `T_round=5s` 仅约 95 轮 ≈ 47.5 万/日，示例算术非实测） | **单清理器 `20m` 理论即不足；`15m` 无执行/安全余量，不能作为推荐。** 需先实测实际有效删除率，若单副本无法覆盖则扩容清理副本（须实测聚合有效吞吐，见下）或推进冷热归档/离线清理 |
| `> 480,000` 且单副本清理 | > 96 | 即使 `15m` 假想上限也不足或有零余量；继续压缩到个位数分钟会与业务争 DB | 不应仅靠继续缩短单副本 `cleanup.interval`；应基于实测有效吞吐与欠账决定扩容清理副本（非线性）、归档或调整保留策略 |
| 首次启用时存在大量历史终态积压（回欠账） | 额外一次性行数 `B` | 例：100 万历史行至少需 `200` 轮满额扫描；默认 `1h` 下即使 `T_round≈0`、每轮满额删除也要约 `200` 小时（8 天以上），真实更久 | 新流量 `D` 与历史回欠账叠加时余量更小；可在低峰实测后临时缩短间隔或由 DBA 评估离线归档清理；若长期跟不上，必须改变清理能力/保留策略，不能把临时缩短当常态 |

- **一般建议**：默认 `1h` 只作为基线起点；`6h` 仅适合日终态量很小且确认实测有效清理能力覆盖 `D` 的接入（减少扫描频率）。任何短于默认值的间隔（如分钟级）都必须先实测 `T_round`、每轮实际删除量与有效日清理量 `R_eff`，确认在含业务负载时仍满足余量要求并监控 Q11 欠账；`interval` 的合法下限 `>= 1ms` 只是配置校验，不是运维建议。
- **多清理器不线性**：多个副本开启清理不会分区或协调——它们各自独立按相同的最旧优先顺序扫描，可能拿到同一批候选；一方删除后其他方删除影响 0 行，但仍消耗单轮扫描预算、共享 DB 的 CPU/IO/锁等待。因此“每多一个副本就多 5,000/轮”只是假想上限，不能把单副本实测吞吐 × 副本数当承诺；扩容清理副本前必须实测聚合有效删除量与业务影响，并观察 Q11 欠账是否真正下降。
- **保留期变更的滚动风险（旧副本仍按旧策略清理）**：清理策略按实例配置生效。延长成功/取消/失败保留期，或把 `failed-retention` 改为 `never` 时，尚未更新的旧副本仍可能按旧的较短/有限保留期继续扫描并删除历史，导致你期望保留的记录提前消失；上线前应先在低峰暂停所有副本清理（或确认没有旧清理器），全部副本更新到同一新策略后再统一启用。反过来**缩短保留期**会让既有历史更早符合删除条件，可能一次删除大量历史且不可恢复；更重要的是**缩短保留期不会提高每轮扫描/删除的吞吐或内部上限**，只会扩大待清理工作量、可能延长回欠账并抬高 DB 峰值，不能用来解决清理能力不足；变更前应预先评估清理能力与审计需求。多副本保留策略必须一致，只在一台关闭不能阻止其他实例清理。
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
2. 准备 Redis（6.2.x 为最低验收目标，共享实例必须按应用+环境隔离前缀）。三档接入（[ADR-0021](../adr/0021-redis-isolation-and-native-accelerator-spi.md)）：默认确认应用内只有一个可用的 `RedisConnectionFactory`（多候选需 `@Primary`，否则启动失败）；要物理隔离时注册唯一 `DeferXRedisConnectionProvider`（`shared`/`managed`），不要把隔离工厂再注册成 `RedisConnectionFactory` Bean；无 Spring Data Redis 时注册唯一 `DeferXRedisAcceleratorFactory`。Factory/Provider 多于 1 个或两类并存一律快失败，**禁止用 `@Primary` 消歧 SPI**。客户端兼容性：单机 Redis 6.2 下已验证 Lettuce 与 Redisson（`redisson-spring-data-30/35:3.52.0`）；当容器内唯一工厂为 `RedissonConnectionFactory` 时，DeferX 仍经 `StringRedisTemplate` 执行 ZSET/Lua 索引，但唤醒订阅自动切换为原生 `RedissonClient.getTopic(<prefix>:wake, StringCodec.INSTANCE)`，避免经 `RedissonConnectionFactory` 使用 `RedisMessageListenerContainer`；Jedis 及 Redis 集群/哨兵拓扑尚未实测。无 Spring Data 的 `redisun` 示范见 `examples/redisun-accelerator-demo/`，不是主矩阵门禁。
3. 配置前缀：显式 `deferx.redis.prefix`（推荐）或确保 `spring.application.name` 与唯一激活 profile 可可靠解析；同组所有副本前缀完全一致，滚动发布期间不变更。
4. 灰度开启：先把一个副本设为 `deferx.redis.enabled=true`，其余副本保持纯 DB 或逐个切为同前缀；注意 `scan-interval` 未显式配置时该副本默认从 `1s` 切为 `10s`。观察 `deferx_worker_discovery_total{source=~"REDIS_WAKE_OR_RECHECK|REDIS_HEAD_DUE|DB_FALLBACK"}`、写回/领取结果与业务积压。
5. 全量开启并保留 DB 兜底扫描（正常模式仍每 `scan-interval` 查一次 DB；Redis 只是加速）。

**降级与恢复行为**

- 启动时 Redis 暂时离线不会阻断应用启动或 DB 调度；若前缀错误、缺依赖、三档都解析不到、Factory/Provider 冲突或 `managed()` 入参已是容器 Bean，则在启动阶段直接失败（不静默降级）。
- 运行中断连/暂停：自动回退 DB 路径（发现来源计入 `DB_FALLBACK`），由 DB 到期发现与处理兜底，任务不丢失；`#27` 复测实测暂停期间 200 条通过 DB 兜底分别在 `13.74s`（MySQL）/ `13.59s`（PG）内全部排空（`200/200`、零丢失；`#26` 历史值为 `13.68s`/`13.10s`，此处采用 `#27` 口径）。取消暂停并等 `6s` 后的 `1.11s`/`1.08s` 是另测一批 200 条在 Redis 恢复路径下的排空耗时，**不是切换耗时，也不是清空暂停期剩余积压的耗时**（暂停期该批已排空）。PG 断网期间偶发 `discovery_source=UNKNOWN` 是既有有意归类逻辑，不影响正确性。
- 恢复与指标来源口径：订阅恢复确认（`signalRedisSubscribed`）与唤醒消息（`signalRedisWake`）都会把待发现来源标为 **`REDIS_WAKE_OR_RECHECK`** 并唤醒 Worker 重查；**`REDIS_HEAD_DUE`** 只用于空闲等待被非空 ZSET 队头分数截断、等待真正到期且无外部唤醒时的队头到期重查。恢复时先恢复订阅再等 Worker 被唤醒重查；断连/暂停期间的发现与处理由 DB 兜底（到期发现/`DB_FALLBACK`）承担，**不保证把缺失或未写入的索引回填进 ZSET**，但到期的 DB 行仍可由兜底路径处理。Worker 领取时始终按 DB 状态与租约裁决，Redis 中陈旧/幻影线索会被安全拒绝，不需要人工清 ZSET。
- 应用关闭 Redis 加速：滚动将各副本改回 `deferx.redis.enabled=false`（需重启生效，不支持热更新）。相关 Redis 键（`<prefix>:queue`、`<prefix>:wake`）不承载任务事实；Redis 不可用时也无需人工干预。
- 灰度期观测同步失败：`WARN` 日志关键字 `DeferX Redis 索引同步失败，DB 任务已提交`（DB 结果已提交，仅索引同步失败，不影响任务正确性）；`DeferX Redis 对账队列已满，已交由 DB 兜底` 表示外层事务提交后的异步对账队列满，仍由 DB 兜底，排查高写入并发与 Redis 延迟。**这些 `WARN` 由 `log.warn(message, ex)` 带 `taskId` 直接拼接异常对象/堆栈输出，可能含 Redis 连接地址、键名或客户端异常文本，框架不承诺脱敏**；应按受控日志渠道限制访问、避免整段外发，并依赖 DB `status` 判断任务事实。

## 4. `status=4` 人工复核与业务补偿（非编辑状态）

**边界（ADR-0014/0019）**：`status=4 (FAILED)` 是最终失败事实记录（逻辑死信），只保留脱敏 `last_error`，**不包含 payload 的完整排查入口**，也不证明业务动作没有发生（例如旧进程可能已发出外部请求后才失权/耗尽）。DB 是精确账本；日志/指标/通知是 at-most-once，可能漏报。

**复核步骤（全程只读任务表，禁止编辑 `deferx_task`）**

1. **确定逐条定位来源，再核对 DB 当前行**：
   - 若来自**结构化最终失败日志**（`event=deferx.task.terminal_failed taskId=... eventType=... finishedAt=...`）或 **`DeferXTerminalFailureNotifier` 回调事件**：它们带 `taskId`（内部任务 ID），用 [观测资产包](observability/README.md) 中的单条任务只读定位模板核对 DB：`status=4`、`event_type`、`attempts`/`max_attempts`、`finished_at`、`last_error` 前缀。若 `status` 不是 `4`（如仍在 `0 PENDING` 等待重试），则尚未最终失败，不要按最终失败补偿。保留期内 `status=4` 行可能在到期后被清理（默认 30 天，`failed-retention=never` 则永久保留）。注意日志/通知都是 at-most-once，可能漏报；未被通知不代表无失败。
   - 若只收到**聚合告警**（如 `DeferXTerminalFailureBurst` / `DeferXLeaseExpiredExhausted`）：指标与告警出于低基数红线只带 `event_type`、`category`、`sub_reason` 等，不含 `taskId` 或业务标识。**不要直接用 Q8/Q10 的原始结果再在客户端按告警筛选**：Q8 是最近 24h 全类型 Top 50，若较新的其他类型失败超过 50 条，较早的目标类型会被挤出；Q10 也只是各类型 Top 20 的聚合概览。请使用 [观测资产包](observability/README.md#告警候选模板mysql--postgresql)中的**可复制告警候选模板**：WHERE 中先按告警 `event_type` 与**具体 UTC 起止时间**（`[from, to)` 半开窗口，取告警评估窗口 + 允许迟到/时钟偏差，并保持有界）过滤，再 `ORDER BY finished_at DESC, id DESC LIMIT 50`；模板只投影脱敏字段。若返回满 `LIMIT` 行则结果不完整，应缩窄窗口或按键集分页，不能当完整候选集。再结合同一时间窗内带 `taskId` 的最终失败 ERROR 日志/通知事件逐条对应；**如果候选为空、满 LIMIT、不能唯一匹配到一条已确认的 `status=4` 记录（例如窗口内多条同类型失败、日志缺失/迟到、数量与 DB 不一致、已过保留期被清理），不得据此执行补偿**；只能继续只读、有界地扩大核查（或等待日志对齐）。禁止为方便定位而给指标/告警新增 `taskId`、业务标识或异常原文等高基数敏感标签。
2. 到**业务库**核实对应业务记录的当前状态与最新截止时间，并核对所有外部副作用的实际结果（是否已关单、已支付、已退款、已发短信等）。`last_error` 只是脱敏分类摘要，不是根因全文；需要根因时结合应用日志（`event=deferx.task.terminal_failed`）与业务侧日志排查。
3. 判断是否仍需补偿：
   - 业务目标已达成或条件不再成立 → **不补偿**；记录复核结论即可。
   - 仍需执行 → 通过**经授权的业务入口**执行补偿动作，或使用该业务当前数据走正常 `schedule()` 创建新任务（新任务获得新 `taskId`）。
4. 防重：
   - 新任务与旧任务的 `taskId` 不同，**不能只靠新的任务 ID 挡住旧任务已经完成的副作用**；跨任务防重应使用业务操作标识或带原子状态条件的业务写入。
   - 若同事件类型 + 同一业务标识已有活跃任务，`schedule()` 会返回 `AlreadyExists` 而不覆盖；此时由业务判断是复用/改期现有活跃任务还是等待，不要强改表。
   - 同一旧任务的重试幂等键（`DeferXContext.taskId()`）只适用于仍活跃的同一任务；任务已 `FAILED` 后不再自动重试。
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

- 指标与告警阈值**不是 SLO**，示例阈值需按业务与压测结果调整；指标是内存累计、按副本分散、重启清零，无数据不等于零失败；**NoData/序列消失（进程停止、重启、抓取丢失、桥接失效）可能让已触发告警退出 firing，这是无数据而不是故障恢复**，需另配抓取/存活告警与 DB `status=4` 对账。首条真实失败可能因首样本无可计算增量而不触发指标告警，以带 `taskId` 的脱敏 ERROR 日志与 DB 为准；精确计数以 DB 只读 SQL 为准。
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
| `DeferX Redis 加速已启用 (deferx.redis.enabled=true)，但当前类路径缺少必需的 Spring Data Redis 依赖（RedisConnectionFactory）` | 开了 Redis 但类路径无 `RedisConnectionFactory`，也没有 `DeferXRedisAcceleratorFactory` | 引入 `spring-boot-starter-data-redis`、提供自定义 `DeferXRedisAcceleratorFactory` Bean，或设 `deferx.redis.enabled=false` |
| `deferx.redis.enabled=true 需要唯一 DeferXRedisAcceleratorFactory；候选：[...]` | Tier 1 Factory 不是恰好 1 个 | 只保留一个 Factory Bean；不要用 `@Primary` 消歧 |
| `deferx.redis.enabled=true 需要唯一 DeferXRedisConnectionProvider；候选：[...]` | Tier 2 Provider 不是恰好 1 个 | 只保留一个 Provider；不要用 `@Primary` 消歧 |
| `不能同时注册 DeferXRedisAcceleratorFactory 与 DeferXRedisConnectionProvider` | 两类 SPI 并存 | 三档互斥，删掉其中一类 |
| `DeferXRedisConnectionProvider.managed(...) 的工厂不得再注册为容器 Bean` | `managed()` 入参已是容器 Bean | 改用 `shared(...)`，或不要把该工厂注册成 Bean |
| `deferx.redis.enabled=true 需要唯一可选的 RedisConnectionFactory；候选：[...]` | Tier 3 没有或有多个 `RedisConnectionFactory` Bean 且无 `@Primary` | 提供唯一工厂/标 `@Primary`，或改注册 Provider / Factory，或关闭 Redis 加速 |
| `检测到 RedissonConnectionFactory，但无法获取底层 RedissonClient` / `提取底层 RedissonClient 失败` | 注入了 `RedissonConnectionFactory` 但未初始化或无法取得底层 `RedissonClient`（拒绝静默回退至 Spring Data Pub/Sub） | 确认 `RedissonConnectionFactory` 已完成初始化并绑定有效 `RedissonClient`，且类路径存在 `org.redisson.api.RedissonClient` |
| `Redis 加速需要有效的 deferx.redis.prefix，或明确的应用名和唯一激活环境` | 启用 Redis 时既未显式配置前缀，又无法从 `spring.application.name` + 唯一 profile 可靠生成 | 显式配置同组一致的 `deferx.redis.prefix`，或规范应用名与唯一环境标识 |
| `DeferX 检测到多个非 @Primary MeterRegistry Bean，已跳过自动指标桥接`（`WARN`，不阻断启动） | 存在多个未标 `@Primary` 的 `MeterRegistry` | 如需要指标，保留唯一 `MeterRegistry` 或标 `@Primary`；否则忽略但会没有指标输出（非启动失败） |
| 应用启动正常但所有 `DeferXScheduler` 调用都抛 `IllegalStateException` 含 `deferx.enabled=false` | 本实例全局关闭 | 设计如此：禁用分支保留可注入 Bean 但拒绝所有调用（含 `find`），不探测 DB/Redis；按需调整 `deferx.enabled` |
| `IllegalArgumentException`（调用期，非启动期） | 未注册事件、错误标识类型、无键事件按键操作、非法时间（超公共窗口）、显式声明的业务标识为 `null`/超 512 UTF-8 字节/含 `U+0000`、`remark` 含 `U+0000` 等；参数错误不写表。注意：`remark=null` 合法（无备注），超长 `remark` 按 Unicode 码点截断到前 255 个而不是报错；空串 `@DeferXKey` 是合法键，无 `@DeferXKey` 才表示无键 | 按使用手册核对事件类型、标识类型/长度/字符、备注与时间窗口 |
| `IllegalStateException`（调用期，非启动期；调用方可见） | `schedule` 的事件 JSON 序列化失败等：`事件 JSON 序列化失败: <异常简单类名>`（原始 cause 保留）；与参数错误 `IllegalArgumentException` 区分；外层事务捕获时注意是否回滚。**不包含** Worker 消费侧的 `事件业务标识编码失败`（见下行） | 查事件字段是否可被私有 Jackson 序列化；以 cause 定位根因；数据库异常同样原样传播不伪装成业务结果 |
| Worker 消费侧解码失败（`事件 JSON 反序列化失败: ...` / `事件业务标识编码失败: ...` / 业务标识与任务行 `business_key` 不一致等，**不是调用方错误**） | `DeferXEventCodec.decode` 将这类问题包装为 `IllegalStateException`，由领取后的 Worker 按有界重试处理（计入 `SKIPPED_DECODE_FAILED` / `DECODE`），不会回抛给 `schedule` 调用方；常见于 C1 不兼容的滚动发布、事件字段或键声明变化 | 按 C1 契约核对事件字段/业务标识与发布/回滚顺序；查 `deferx_worker_handoff_total{outcome="SKIPPED_DECODE_FAILED"}`、任务 `last_error` 与 `status=4` |

> 若表存在但列缺失/旧版本 DDL，启动探测同样失败并提示 `校验任务表 deferx_task 失败...请先执行仓库权威 DDL 脚本`；不要用 `CREATE TABLE IF NOT EXISTS` 掩盖结构差异。`deferx.enabled=false` 时不探测表与 Redis、不注册监听、不启动领取/恢复/续租/清理线程。

## 8. 验证记录与未验证边界

- **已实测依据（来自仓库评审报告，本文不重跑压测）**：双库容量/冲突/Redis 断网恢复/清理步长数字来自 [`2026-12-26-x86-64-backlog-and-chaos-benchmark.md`](https://github.com/CodingOX/deferx/blob/v0.2.0/docs/reviews/2026-12-26-x86-64-backlog-and-chaos-benchmark.md) 与 [`2026-12-26-issue27-backlog-optimization-and-rebenchmark.md`](https://github.com/CodingOX/deferx/blob/v0.2.0/docs/reviews/2026-12-26-issue27-backlog-optimization-and-rebenchmark.md)；历史 P0 已由 `#27` 修复，不再作为现状描述。
- **VERIFIED（本次文档交付验证）**：只读 SQL 在隔离临时容器（MySQL 8.0.45 / PostgreSQL 15.20，加载仓内权威 DDL，合成夹具）真实执行与 `EXPLAIN` 索引核对；文档链接与锚点检查；19 项配置与配置清单/源码/metadata 对照；Prometheus 规则语法与代表性单测、Grafana JSON 解析；详见 [观测资产包 README](observability/README.md#7-验证状态清单)。
- **NOT VERIFIED**：真实业务监听器下的日容量与延迟、Jedis 客户端及生产级 Redis 集群/哨兵高可用拓扑（实测为单机 Redis 6.2.24 搭配 Lettuce 与 Redisson 3.52.0）、跨版本滚动发布中的 C1 破坏性变更演练、人工补偿流程的实际业务演练；这些需接入方按自身系统验证后再上线。
