# DeferX 观测资产包（可选指标、告警、面板与只读 SQL）

- **文档日期**：2026-12-26
- **适用基线**：`0.1.0-SNAPSHOT`，代码基线 `6c41ef81a25391ff8e4e8e2d1b24750385bf2b57`
- **配套文档**：[使用手册](../usage-guide.md) · [运维排障手册](../operations-guide.md) · [仓库 README](../../../README.md)
- **契约依据**：[ADR-0019 可选指标桥接与失败通知回调](../../adr/0019-observability-bridge-and-failure-notifier.md) · [设计草案（已确认并实测）](../../reviews/2026-12-25-observability-and-failure-notifier-draft.md) · [最终失败运维边界](../../reviews/2026-12-23-v1-failure-operations.md)

> **先读边界**：本目录是可直接拷贝使用/按需裁剪的**示例资产**，不是 SLO 承诺。Starter 不内置告警发送器、阈值、静默规则、Prometheus registry 或抓取端点；告警路由与阈值由接入方按自身业务和压测结果确定。DB `deferx_task` 是精确账本，指标/日志/通知是 at-most-once 观测结果。

## 0. 资产清单

| 文件 | 用途 | 本次验证 |
| --- | --- | --- |
| [mysql-readonly-queries.sql](mysql-readonly-queries.sql) | MySQL 5.7/8.0 只读运维 SQL（11 条 SELECT，`READ ONLY` 事务） | 已在隔离 MySQL 8.0.45 容器加载仓内权威 DDL 实跑 + `EXPLAIN` |
| [postgresql-readonly-queries.sql](postgresql-readonly-queries.sql) | PostgreSQL 15 只读运维 SQL（11 条 SELECT，`READ ONLY` 事务） | 已在隔离 PostgreSQL 15.20 容器加载仓内权威 DDL 实跑 + `EXPLAIN` |
| [prometheus-alert-rules.yml](prometheus-alert-rules.yml) | 8 条示例告警规则（阈值/窗口均为示例，非 SLO） | `promtool check rules` 通过（`8 rules found`） |
| [prometheus-alert-rules.test.yml](prometheus-alert-rules.test.yml) | 4 个代表性 `promtool test rules` 用例 | `promtool test rules` 通过（`SUCCESS`） |
| [grafana-dashboard.json](grafana-dashboard.json) | Grafana 11 风格示例面板（schemaVersion 39，10 个 timeseries + 说明面板） | JSON 解析/结构检查通过；**未**在真实 Grafana 中导入渲染 |

## 1. 可选 Micrometer 指标桥接如何生效

代码路径：`deferx-spring-boot-autoconfigure` 的 `MicrometerDeferXMetricsBridge`（内部 `MetricsSink` 实现）与 `DeferXAutoConfiguration.MicrometerMetricsConfiguration`。

- **按需依赖**：`micrometer-core` 在 autoconfigure 模块中是 Maven `optional`，`deferx-spring-boot-starter` 不传递引入 Micrometer；`deferx-core` 零 Micrometer 依赖。
- **装配条件**：`deferx.enabled=true`、应用类路径存在 `io.micrometer.core.instrument.MeterRegistry`，且容器里能通过 `getBeanProvider(MeterRegistry.class).getIfUnique()` 取得唯一注册表（显式 `@Primary` 可消除多候选歧义）。
- **多注册表行为**：存在多个非 `@Primary` `MeterRegistry` 时**不阻断启动**，框架记录一条 `WARN`（`DeferX 检测到多个非 @Primary MeterRegistry Bean，已跳过自动指标桥接: [...]`）并回退 `NO_OP`，此时不会有 DeferX 指标。
- **需要应用自行提供端点**：指标只有经应用的 Prometheus 端点（例如 Spring Boot Actuator + `micrometer-registry-prometheus` 暴露 `/actuator/prometheus`）被抓取才可见。没有 Spring Boot 应用装配的 registry、或未开启抓取时，本目录规则/面板不会有数据；Starter 不会启动任何 registry 或 HTTP 端点。
- **桥接方式**：事件驱动增量 `MetricsSink`，直接复用 `WorkerObservability` 已有五阶段/终态计数，不基于 `snapshot()` 轮询，不新增第二套采样口径；指标出口异常被隔离，不影响任务结果。
- **不导出什么**：Starter 不自报当前到期积压数、待执行/处理中水位、HikariCP 连接池、JVM 或业务指标；积压与精确失败计数用只读 SQL，连接池指标由应用自身 HikariCP + Micrometer 集成提供。

## 2. 确切指标名、类型与标签

下表按源码核对；“Prometheus 导出名”已与仓库既有压测面板 [deferx-bench.json](../../../examples/bench-lab-demo/observability/grafana/dashboards/deferx-bench.json) 使用的指标名核对一致。Micrometer 的计数器注册为 Counter，Timer 以 `seconds` 为基础单位；不同 registry 的命名转换可能不同（例如 StatsD 与 Prometheus），本例按 Prometheus 命名。

| Micrometer 指标名 | Prometheus 导出名（示例约定） | 类型 | 标签（全部取值来自低基数枚举/稳定事件名） | 记录时机与口径 |
| --- | --- | --- | --- | --- |
| `deferx.worker.discovery` | `deferx_worker_discovery_total{source}` | Counter | `source`：`DB`、`DB_FALLBACK`、`REDIS_HEAD_DUE`、`REDIS_WAKE_OR_RECHECK`、`UNKNOWN` | Worker 每轮选择候选发现来源；`DB_FALLBACK` 表示 Redis 不可用/异常回退或兜底；无精确归类时 `UNKNOWN` |
| `deferx.worker.claim` | `deferx_worker_claim_total{event_type,source,outcome}` | Counter | `event_type`；`source` 同上；`outcome`：`COMMITTED`、`EXPLICIT_REFUSAL`、`CONNECTION_ACQUISITION_FAILED`、`DB_LOCK_OR_SQL_FAILED`、`COMMIT_UNKNOWN` | 领取阶段 DB 调用结果。`COMMITTED` 为成功领取；`EXPLICIT_REFUSAL` 为并发竞争下 DB 条件更新零行的预期拒绝；其余为基础设施/提交未知类失败 |
| `deferx.worker.handoff` | `deferx_worker_handoff_total{event_type,outcome}` | Counter | `event_type`；`outcome`：`ENTERED`、`SKIPPED_SHUTDOWN`、`SKIPPED_ROUTE_MISSING`、`SKIPPED_DECODE_FAILED`、`SKIPPED_OWNERSHIP_LOST` | 领取提交后至监听入口的交接结果。`SKIPPED_ROUTE_MISSING` / `SKIPPED_DECODE_FAILED` 表示当前副本没有路由或载荷解码/业务标识校验失败，不调用业务方法（按剩余额度重试/耗尽后终态失败） |
| `deferx.worker.listener` | `deferx_worker_listener_seconds_{count,sum,max}`（Timer） | Timer | `event_type`；`outcome`：`SUCCESS`、`EXCEPTION` | 仅在真正进入并退出监听方法后按单调时钟记录耗时；`EXCEPTION` 表示业务方法抛出异常（可能仍会重试，不等于最终失败）。阻塞或崩溃未退出的调用不会发射 |
| `deferx.worker.writeback` | `deferx_worker_writeback_total{event_type,operation,outcome}` | Counter | `event_type`；`operation`：`DISCOVER_DUE`、`CLAIM`、`RENEW`、`DISCOVER_EXPIRED`、`RECOVER`、`COMPLETE_SUCCESS`、`COMPLETE_RETRY_PENDING`、`COMPLETE_TERMINAL_FAILED`；`outcome` 同 claim 的 `outcome` | 结果回写、续租与恢复阶段 DB 调用结果；同轮多次重试逐次记录，不重复计入监听 |
| `deferx.task.success` | `deferx_task_success_total{event_type}` | Counter | `event_type` | 仅在 `COMPLETE_SUCCESS` 确认 DB 提交 `status=2 (SUCCESS)` 后累计 |
| `deferx.task.scheduled_to_finished` | `deferx_task_scheduled_to_finished_seconds_{count,sum,max}`（Timer） | Timer | `event_type` | 仅成功且时延非空（正常均有）的终态记录 `finished_at - scheduled_at` 毫秒值，负时钟差截断为 `0` 以保持计数一致；**不是监听耗时**，包含排队/重试退避等全部等待 |
| `deferx.task.terminal_failed` | `deferx_task_terminal_failed_total{event_type,category,sub_reason}` | Counter | `event_type`；`category`：`NON_RETRYABLE`、`ATTEMPTS_EXHAUSTED`、`LEASE_EXPIRED_EXHAUSTED`；`sub_reason`：`LISTENER`、`DECODE`、`ROUTE_MISSING`、`LEASE_EXPIRED` | 仅在 `COMPLETE_TERMINAL_FAILED` 或过期恢复写 `status=4 (FAILED)` 且 DB **确认提交**后累计；等待重试、失权被拒、连接/锁失败、`COMMIT_UNKNOWN` 都不计入 |

补充：

- `event_type` 标签是 `@DeferXType` 的稳定事件名；缺失/空白时回退为 `UNKNOWN`，未知枚举值同样回退 `UNKNOWN`。作为维度前应确认事件类型数量可控（不要用每单/每用户动态事件名）。
- 标签中**绝不包含** `taskId`、业务标识、`claimToken`、异常原文、`payload` 或 `remark`。
- `worker.listener` 与 `task.scheduled_to_finished` 默认是 Micrometer 的 Timer。仓库既有压测面板按 `_sum`/`_count`/`_max` 计算平均值与最大值（见上述 bench dashboard），**默认没有配置 histogram buckets，不要使用 `histogram_quantile`**；如应用侧自行配置了发布分位数/histogram，按其实际生成序列解读。

## 3. 无数据限制与统计口径红线

1. **懒创建序列**：Counter/Timer 只有第一次发生对应标签组合的事件时才注册并导出序列。某 `event_type` 没有 `deferx_task_terminal_failed_total` 序列不等于它从未失败，可能是从未失败、失败尚未发生、进程刚重启尚未产生新事件、未启用 Micrometer/registry 或抓取未覆盖该副本。
2. **内存、按副本、重启清零**：所有计数/耗时聚合都在进程内存中；多副本需用 `sum`/`avg` 等聚合，重启后计数从 0 重新开始。`increase()`/`rate()` 跨重启可能重置或丢失，告警窗口应结合 `for` 并使用可容忍重启的窗口与阈值。
3. **at-most-once 观测**：DB 提交后若进程崩溃，日志、指标与通知回调都可能缺失对应记录；反之失权/竞争/重试不会计入 `terminal_failed`。精确最终失败集合与计数以 DB `status=4` 只读 SQL 为准（保留期内）；超出保留期或 `failed-retention=never` 的长期审计需接入方另行归档。
4. **`scheduled_to_finished` 不是业务耗时**：只统计成功终态，从业务 `scheduled_at` 到 `finished_at`，包含首次等待、重试退避、调度与执行时间；不能代表监听执行耗时（用 `listener` Timer），也不能代表端到端业务动作耗时。
5. **保护隐私**：不要新增 `taskId`/业务标识/异常原文/载荷作为标签或日志字段；`deferx.task.terminal_failed` 结构化日志仅含 `taskId`、事件类型、次数、分类、子原因、脱敏 `lastError`、`finishedAt` 等脱敏字段。负载/业务标识/备注只能通过业务库和授权的只读渠道核对。
6. **没有的指标**：到期积压深度、当前处理中数、租约过期存量、HikariCP、JVM、通知发送成功/丢弃数均不在 Starter 输出范围内（压测靶场里的 `bench_terminal_failure_notified_total` 是 `examples/bench-lab-demo` 自己的计数，不是 Starter 契约指标）。积压用只读 SQL；连接池/通知投递结果由接入方观测。

## 4. 示例告警规则（8 条）与验证

[prometheus-alert-rules.yml](prometheus-alert-rules.yml) 中的规则均作为**起始模板**；阈值与 `for` 为示例，不是 SLO，也未针对真实业务流量校准：

| 告警名 | 示例触发条件（摘要） | 建议排查 |
| --- | --- | --- |
| `DeferXTerminalFailureBurst` | 某 `event_type/category/sub_reason` 5 分钟内 `increase(terminal_failed) > 5` | 按运维手册第 4 节查 DB `status=4` 行与业务事实 |
| `DeferXLeaseExpiredExhausted` | 10 分钟内出现 `category=LEASE_EXPIRED_EXHAUSTED` 增量 `> 0`（示例：一次即报） | 实例被杀/长时间停顿/监听超执行期限；旧进程可能仍在执行，先人工复核 |
| `DeferXHandoffDecodeOrRouteSkipped` | 10 分钟内 `SKIPPED_DECODE_FAILED` 或 `SKIPPED_ROUTE_MISSING` 增量 `> 0` | 检查发布顺序、事件字段/业务标识 C1 契约、副本是否缺监听路由 |
| `DeferXListenerExceptionRatio` | 某事件类型 `EXCEPTION / 全部监听退出` 比例 5 分钟窗口内持续 `> 20%` 达 5 分钟 | 业务监听异常（可能仍在重试，不等于最终失败），查应用日志与业务 SQL |
| `DeferXWritebackNonCommitted` | `DB_LOCK_OR_SQL_FAILED`/`CONNECTION_ACQUISITION_FAILED`/`COMMIT_UNKNOWN` 回写速率持续 `> 0.05/s` 达 5 分钟 | DB 锁等待、连接池、SQL 故障；`COMMIT_UNKNOWN` 不会触发立即重投，勿当最终失败计数 |
| `DeferXClaimRefusalRatio` | 某事件类型 `EXPLICIT_REFUSAL / 全部领取` 持续 `> 30%` 达 10 分钟 | 纯 DB 多副本集中到期争抢；评估 Redis 加速、降低并发或检查到期分布 |
| `DeferXRedisFallbackRateElevated` | `DB_FALLBACK` 发现速率持续 `> 1/s` 达 5 分钟 | Redis 离线/暂停/同步失败；任务仍由 DB 兜底，查 Redis 客户端与前缀配置 |
| `DeferXListenerAverageDurationHigh` | 某事件类型监听平均耗时持续 `> 20s` 达 10 分钟 | 长耗时/阻塞；接近租约或最大执行期限会抬高失权与过期恢复风险 |

规则注意事项：

- 所有表达式基于 `rate(...[5m])` 或 `increase(...[5m/10m])`。**缺失序列不会触发告警**（不是告警解除）；对关键 `event_type` 如需“从未有事件”检测，请结合业务量指标或 DB SQL 另行设计。
- `EXPLICIT_REFUSAL` 是预期竞争结果，未纳入 `DeferXWritebackNonCommitted`；测试文件第 4 个用例专门断言它不会触发该告警。
- 建议 `severity`、路由、接收人、分组/静默由接入方在 Alertmanager/观测平台配置；`category=LEASE_EXPIRED_EXHAUSTED` 与 `NON_RETRYABLE` 可按业务关键度采用“单次即报”。

**promtool 验证（真实命令与结果，2026-12-26）**：

```bash
# 语法校验：SUCCESS: 8 rules found
docker run --rm --network none --entrypoint /bin/promtool \
  -v "$PWD/docs/guides/observability:/work:ro" -w /work \
  prom/prometheus:v2.55.1 check rules prometheus-alert-rules.yml

# 规则单测：SUCCESS（4 个用例：阈值触发、监听异常比例、领取拒绝比例、EXPLICIT_REFUSAL 不触发非提交写回告警）
docker run --rm --network none --entrypoint /bin/promtool \
  -v "$PWD/docs/guides/observability:/work:ro" -w /work \
  prom/prometheus:v2.55.1 test rules prometheus-alert-rules.test.yml
```

> 本机 `prom/prometheus:v2.55.1` 镜像为 `linux/amd64`，在 `linux/arm64` 宿主经模拟运行，promtool 输出正常；仅验证规则语法与表达式求值，不代表已在生产 Prometheus 抓取真实指标上验证阈值。

## 5. Grafana 面板

[grafana-dashboard.json](grafana-dashboard.json)（UID `deferx-guide-overview`，标题 `DeferX Guide Overview (示例)`）是可直接导入 Grafana 11.x 的示例面板：

- 模板变量：`DS_PROMETHEUS`（选择 Prometheus 数据源）与 `event_type`（从 `deferx_worker_claim_total` 的 `event_type` 标签枚举，可多选/All）。
- 面板覆盖：发现来源速率、领取结果速率、领取拒绝比例、交接结果速率、监听平均/最大耗时、回写结果速率、成功速率、计划到成功平均时延、最终失败速率（按 category/sub_reason），以及一块 Markdown 说明面板。
- 面板刻意不使用 `histogram_quantile`（默认 Timer 无 buckets），也不展示 DB backlog/HikariCP（非 Starter 指标）。
- 若指标序列尚未出现（新接入未启用桥接、无事件、抓取配置未加上），面板所有面板都会显示无数据；先确认 `/actuator/prometheus` 中能看到 `deferx_worker_claim_total` 等序列。
- JSON 已通过解析与结构检查（12 个 panel、唯一 ID、目标表达式齐全、变量引用一致）；**未在真实 Grafana 容器中导入渲染**，导入后请按自身 Grafana 版本微调 datasource UID。

## 6. 只读 SQL：查询范围、索引与实跑验证

两份脚本均为可直接交给客户端执行的只读脚本（MySQL 用 `START TRANSACTION READ ONLY`，PostgreSQL 用 `BEGIN TRANSACTION READ ONLY ... COMMIT`），只含 SELECT，**不返回 `payload`、`business_key`、`remark`、`claim_token` 或原始异常**；`last_error` 仅输出前 200 字符（框架写入前已脱敏并限长 ≤1000 码点）。明细均有 `LIMIT`，摘要只按终态/到期索引范围聚合。大表上 COUNT/GROUP BY 仍可能较重：请用只读账号、设置 `max_execution_time`（MySQL）/`statement_timeout`（PG）并低频率执行或指向只读实例。

| 查询 | 内容 | 预期使用索引（以 `docs/sql/` 权威 DDL 为准） |
| --- | --- | --- |
| Q1 | 到期未领取积压数 + 最老到期延迟秒数 | `idx_deferx_task_execute (status, execute_at, id)` |
| Q2 | 积压老化分桶（>1m / >5m / >30m） | `idx_deferx_task_execute` |
| Q3 | 到期积压按事件类型 Top 20 | `idx_deferx_task_execute` 范围（小结果集时优化器可能选其它 status 前导索引，避免全表） |
| Q4 | 未来 5 分钟内到期量 | `idx_deferx_task_execute` 范围 |
| Q5 | 已过租约的 `PROCESSING` 行数与最久过期秒数 | `idx_deferx_task_lease (status, lease_until, id)` |
| Q6 | 已过期租约明细 Top 20 | `idx_deferx_task_lease`（按 `lease_until, id` 排序） |
| Q7 | 当前处理中任务 Top 20 | `idx_deferx_task_lease` |
| Q8 | 最近 24h 最终失败明细 Top 50 | `idx_deferx_task_finished (status, finished_at, id)`（倒序扫描） |
| Q9 | 最近 24h 三种终态数量 | `idx_deferx_task_finished` 范围 |
| Q10 | 最近 24h 最终失败按事件类型 Top 20 | `idx_deferx_task_finished` 范围 |
| Q11 | 各终态最老 `finished_at`（判断清理滞后） | `idx_deferx_task_finished`（分组最小值/松散索引） |

**时间与字段方言**

- MySQL：`DATETIME(3)` 存 UTC 墙钟，统一用 `UTC_TIMESTAMP(3)` 比较（不受会话 `time_zone` 影响）；`event_type` 是 `VARBINARY`，展示时 `CONVERT(event_type USING utf8mb4)`；`task_id_hex` 为 `LOWER(HEX(id))`（MySQL 8 也可 `BIN_TO_UUID(id)` 显示带连字符 UUID；模板保持 5.7 兼容）。
- PostgreSQL：`TIMESTAMPTZ(3)` 用事务内稳定且可索引的 `statement_timestamp()`（等价 `NOW()`），**不用** volatile 的 `clock_timestamp()`；`event_type` 是 `BYTEA`，展示时 `convert_from(event_type, 'UTF8')`；`task_id` 直接输出 UUID。
- **索引命名差异提示**：历史报告 `#27` §1.1 注释把积压查询依赖索引写作 `idx_deferx_task_due`；当前权威 DDL 实际为 `idx_deferx_task_execute (status, execute_at, id)`，且 PostgreSQL 侧 `idx_deferx_task_execute`、`idx_deferx_task_lease`、`idx_deferx_task_finished` 均为普通复合 B-tree 索引，**不是 partial index**。以 DDL 为准。

**隔离容器实跑记录（2026-12-26，仅本次文档验证）**

- 环境：本机 Docker 启两个**独立临时容器**（`--network none`，无端口对外暴露；未连接任何既有环境），容器内确认 `MySQL 8.0.45`（`@@time_zone` 默认 `SYSTEM`，SQL 不依赖它）与 `PostgreSQL 15.20`；直接加载仓库未修改的 `docs/sql/deferx-mysql.sql` 与 `docs/sql/deferx-postgresql.sql`（MySQL 核对建出 19 列、四个二级/唯一索引；PG 核对 19 列、`uk_deferx_task_active` 与三个 `idx_deferx_task_*`）。
- 数据：仅临时容器内的合成夹具（英文/ASCII 假标识 `fixture-key-*` 与合成时间，不入仓、不写仓库 TSV）：先 13 条覆盖各状态/边界，再各批量追加 20,000 条合成行以观察索引选择；`ANALYZE` 后重跑。两份 SQL 文件用 `mysql` / `psql -v ON_ERROR_STOP=1` 整文件执行退出码均为 `0`，无错误列。
- 13 条小夹具结果核对：`due_backlog=2`、`overdue_gt_30m=1`、`due_within_next_5m=1`、`expired_lease_backlog=2`、`Q8` 最近 24h 最终失败 2 行、`Q9` `status=2/3/4` 分别为 1/1/2、`Q11` 最老终态分别约 35 天前/2 小时前/40 天前（与夹具预期一致）。
- `EXPLAIN` 关键证据：
  - MySQL（13 条夹具）：Q1/Q2 `range` on `idx_deferx_task_execute`，`Extra: Using where; Using index`；Q6 `range` on `idx_deferx_task_lease`；Q8 `range` on `idx_deferx_task_finished` + `Backward index scan`；Q9 `range` on `idx_deferx_task_finished` + `Using index`；Q11 `Using index for group-by`。批量后当到期行占比很高时，MySQL 优化器对 Q1/Q2 改选 `ref` on `idx_deferx_task_lease (status=0)` 再过滤 `execute_at`（仍是 status 前导索引，非全表；数据分布影响计划）。
  - PostgreSQL：批量后 Q6 `Index Scan using idx_deferx_task_lease`；Q8 `Index Scan Backward using idx_deferx_task_finished`；Q5 `Bitmap Index Scan on idx_deferx_task_lease`；Q9 `Bitmap Index Scan on idx_deferx_task_finished`（小夹具时曾走 seq scan，属成本模型选择）；Q1 在到期行占比高时自然计划为 Seq Scan，执行 `SET enable_seqscan=off` 验证可走 `Index Only Scan using idx_deferx_task_execute`；Q3 同法验证可走该索引的 Bitmap Index Scan。
- 局限：仅实跑 MySQL 8.0.45 与 PostgreSQL 15.20，**未**在 MySQL 5.7.44（脚本按 5.7 兼容语法编写但未实测）、生产数据规模或只读副本上验证；未在真实生产库执行任何查询。

**单条任务只读定位模板（不随脚本自动执行；`task_id` 为 UUID 文本绑定变量）**

```sql
-- MySQL：按任务 ID 查一行；只取脱敏字段，不取 payload / business_key / remark
SELECT LOWER(HEX(id)) AS task_id_hex, `status`, CONVERT(event_type USING utf8mb4) AS event_type,
       attempts, max_attempts, scheduled_at, execute_at, claimed_at, lease_until,
       finished_at, LEFT(last_error, 1000) AS last_error_prefix
FROM deferx_task
WHERE id = UNHEX(REPLACE(:task_id, '-', ''))
LIMIT 1;

-- PostgreSQL：同上（UUID 绑定变量）
SELECT id AS task_id, status, convert_from(event_type, 'UTF8') AS event_type,
       attempts, max_attempts, scheduled_at, execute_at, claimed_at, lease_until,
       finished_at, LEFT(last_error, 1000) AS last_error_prefix
FROM deferx_task
WHERE id = :'task_id'::uuid
LIMIT 1;
```

> 模板以等价常量 ID 在隔离容器分别实跑验证过：MySQL `WHERE id = UNHEX('01900000000070008000000000000012')` 与 PostgreSQL `WHERE id = '01900000-0000-7000-8000-000000000012'::uuid` 均返回 1 行（`status=4`、脱敏 `last_error` 前缀），不含 `payload`/`business_key`/`remark`/`claim_token`。`task_id` 为内部任务 ID，不是业务标识；仍按内部运维数据控制访问。

## 7. 验证状态清单

| 项目 | 状态 | 证据 |
| --- | --- | --- |
| 指标名/标签/类型与源码一致 | `VERIFIED` | 对照 `MicrometerDeferXMetricsBridge`、`WorkerDiagnostics` 枚举与 `DeferXAutoConfiguration`；Prometheus 名与既有 `examples/bench-lab-demo` Grafana 面板查询逐项对照 |
| Prometheus 规则语法与代表性求值 | `VERIFIED` | `promtool check rules`：`SUCCESS: 8 rules found`；`promtool test rules`：`SUCCESS`（4 用例） |
| Grafana JSON 可解析、结构完整 | `VERIFIED` | `python3 -m json.tool` 解析通过；自检 12 个面板唯一 ID、全部 target expr 非空、变量引用 `DS_PROMETHEUS`/`event_type` 与模板一致 |
| MySQL 只读 SQL 在真实 DDL 上可执行、索引可用 | `VERIFIED`（MySQL 8.0.45 隔离容器） | 权威 DDL 加载 + 13 条夹具 + 20k 合成行整文件执行退出 0；`EXPLAIN` 见上 |
| PostgreSQL 只读 SQL 在真实 DDL 上可执行、索引可用 | `VERIFIED`（PostgreSQL 15.20 隔离容器） | 同上；`statement_timestamp()` 可索引路径已核对 |
| 真实 Prometheus 抓取应用指标、告警路由/通知送达 | `NOT VERIFIED` | 未启动 Spring Boot 应用或 Prometheus server 端到端抓取；规则仅 promtool 离线求值 |
| 在真实 Grafana 导入并渲染面板 | `NOT VERIFIED` | 仅校验 JSON 结构与表达式；未启动 Grafana |
| MySQL 5.7.44 实跑 SQL、生产规模性能、只读副本行为 | `NOT VERIFIED` | 本轮 SQL 仅在 MySQL 8.0.45 / PG 15.20 隔离容器的小夹具与 20k 合成行执行 |
| 告警阈值/SLO 是否适合实际业务 | `NOT VERIFIED` | 所有阈值/窗口都是示例，需接入方按真实压测与业务容忍度校准 |
