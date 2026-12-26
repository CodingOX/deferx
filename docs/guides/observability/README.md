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
| [prometheus-alert-rules.yml](prometheus-alert-rules.yml) | 8 条示例告警规则（阈值/窗口均为示例，非 SLO；只对可观测增量生效） | `promtool check rules` 通过（`8 rules found`） |
| [prometheus-alert-rules.test.yml](prometheus-alert-rules.test.yml) | 9 个代表性 `promtool test rules` 用例（含首样本=1、缺失序列、重启后首样本=1 漏报、已有 0 基线正例与 NoData 退出 firing） | `promtool test rules` 通过（`SUCCESS`） |
| [grafana-dashboard.json](grafana-dashboard.json) | Grafana 11 风格示例面板（schemaVersion 39，10 个 timeseries + 说明面板；`event_type` 的 All 显式 `allValue: ".*"`） | JSON 解析/结构检查通过；Grafana 11.3.0 隔离容器（`--network none`）API 导入并回读通过（12 panels、event_type All value `'.*'`）；**未**验证真实 Prometheus 抓取或面板渲染 |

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
| `deferx.worker.discovery` | `deferx_worker_discovery_total{source}` | Counter | `source`：`DB`、`DB_FALLBACK`、`REDIS_HEAD_DUE`、`REDIS_WAKE_OR_RECHECK`、`UNKNOWN` | Worker 每轮选择候选发现来源。`DB`：纯 DB 扫描；`DB_FALLBACK`：Redis 启用时 Redis 不可用/异常回退或周期 DB 兜底；`REDIS_WAKE_OR_RECHECK`：收到 Redis 唤醒消息、订阅恢复确认（`signalRedisSubscribed`）或槽位/复查唤醒后的重查；`REDIS_HEAD_DUE`：仅空闲等待被非空 ZSET 队头分数截断、等待到期且无外部唤醒时的队头到期重查（不要把订阅恢复归为它）；`UNKNOWN`：无精确归类 |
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
2. **内存、按副本、重启清零**：所有计数/耗时聚合都在进程内存中；多副本需用 `sum`/`avg` 等聚合，重启后计数从 0 重新开始。`rate()`/`increase()` 在**首样本即为非零、序列缺失或重启后首样本非零**时可能算不出增量而漏报；计数器重置也可能被 Prometheus 按 reset 处理，具体取决于样本间隔与窗口设定。告警窗口应结合 `for` 并使用可容忍重启的阈值，但不能把指标当作逐条必达账本。
3. **at-most-once 观测**：DB 提交后若进程崩溃，日志、指标与通知回调都可能缺失对应记录；反之失权/竞争/重试不会计入 `terminal_failed`。精确最终失败集合与计数以 DB `status=4` 只读 SQL 为准（保留期内）；超出保留期或 `failed-retention=never` 的长期审计需接入方另行归档。
4. **`scheduled_to_finished` 不是业务耗时**：只统计成功终态，从业务 `scheduled_at` 到 `finished_at`，包含首次等待、重试退避、调度与执行时间；不能代表监听执行耗时（用 `listener` Timer），也不能代表端到端业务动作耗时。
5. **保护隐私与逐条定位入口**：不要新增 `taskId`/业务标识/异常原文/载荷作为指标标签或告警标签；聚合指标/告警故意只带 `event_type`/枚举值，不含 `taskId`。逐条定位入口是带 `taskId` 的脱敏最终失败 ERROR 日志行（`event=deferx.task.terminal_failed taskId=... eventType=... finishedAt=...`）与 `DeferXTerminalFailureNotifier` 事件（at-most-once，含 `taskId`）。仅收到聚合告警时，**不要用 Q8/Q10 原样输出再按告警筛选**（Q8 最近 24h 全类型 Top 50 会被较新的其他类型挤掉目标；Q10 仅 Top 20 聚合概览），应使用下方[告警候选模板](#告警候选模板mysql--postgresql)按告警 `event_type` 与具体 UTC `[from, to)` 窗口先过滤，再与带 `taskId` 的日志或通知事件核对；若返回空、满 `LIMIT`、多行或不能唯一匹配到一条 `status=4` 记录，**不得据此执行补偿**，先只读、有界地扩大核查。`last_error` 为脱敏摘要；载荷/业务标识/备注只能通过业务库和授权只读渠道核对。
6. **没有的指标**：到期积压深度、当前处理中数、租约过期存量、HikariCP、JVM、通知发送成功/丢弃数均不在 Starter 输出范围内（压测靶场里的 `bench_terminal_failure_notified_total` 是 `examples/bench-lab-demo` 自己的计数，不是 Starter 契约指标）。积压用只读 SQL；连接池/通知投递结果由接入方观测。
7. **首条真实失败不能依赖指标“必达”**：`increase()`/`rate()` 需要窗口内有可比较的前序样本。某 `event_type` 的最终失败序列首次出现时首样本就是 1（或重启/抓取缺失后的首个样本即为 1），可能没有任何可计算增量，告警不会触发；已有可见的 0 基线后首次真实递增到 1 才可能按预期触发。因此本目录不承诺“一次即告警/单次即报必达”；**首条真实失败靠带 `taskId` 的脱敏 ERROR 日志与 DB `status=4` 对账发现**，指标仅作已有时间序列上的可观测增量告警。
8. **NoData 可能让已触发告警退出 firing，不是故障恢复**：告警进入 firing 后，若序列因进程停止、重启、抓取丢失或指标桥接失效而消失，Prometheus 规则可能因求值无结果而从 firing 变为 inactive/resolved（`promtool` 用例 9 已复现：样本消失后同一规则退出 firing）。这只证明“没有数据”，不代表故障恢复、失败已处置或积压已清；需另配 scrape/up、应用存活/健康与 DB `status=4`/积压对账，数据恢复后重新评估。反过来，未处于 firing 也可能只是无数据，不能用“告警消失”当作恢复确认。

## 4. 示例告警规则（8 条）与验证

[prometheus-alert-rules.yml](prometheus-alert-rules.yml) 中的规则均作为**起始模板**；阈值与 `for` 为示例，不是 SLO，也未针对真实业务流量校准：

| 告警名 | 示例触发条件（摘要） | 建议排查 |
| --- | --- | --- |
| `DeferXTerminalFailureBurst` | 某 `event_type/category/sub_reason` 5 分钟内 `increase(terminal_failed) > 5` | 按运维手册第 4 节查 DB `status=4` 行与业务事实 |
| `DeferXLeaseExpiredExhausted` | 10 分钟窗口内**可观测到** `category=LEASE_EXPIRED_EXHAUSTED` 的已确认最终失败可计算增量 `> 0`（示例阈值，非 SLO；首样本/重启/缺失可能漏报） | 实例被杀/长时间停顿/监听超执行期限；旧进程可能仍在执行，先按日志/DB 人工复核 |
| `DeferXHandoffDecodeOrRouteSkipped` | 10 分钟窗口内可观测到 `SKIPPED_DECODE_FAILED` 或 `SKIPPED_ROUTE_MISSING` 的可计算增量 `> 0`（首样本可能漏报） | 检查发布顺序、事件字段/业务标识 C1 契约、副本是否缺监听路由 |
| `DeferXListenerExceptionRatio` | 某事件类型 `EXCEPTION / 全部监听退出` 比例 5 分钟窗口内持续 `> 20%` 达 5 分钟 | 业务监听异常（可能仍在重试，不等于最终失败），查应用日志与业务 SQL |
| `DeferXWritebackNonCommitted` | `DB_LOCK_OR_SQL_FAILED`/`CONNECTION_ACQUISITION_FAILED`/`COMMIT_UNKNOWN` 回写速率持续 `> 0.05/s` 达 5 分钟 | DB 锁等待、连接池、SQL 故障；`COMMIT_UNKNOWN` 不会触发立即重投，勿当最终失败计数 |
| `DeferXClaimRefusalRatio` | 某事件类型 `EXPLICIT_REFUSAL / 全部领取` 持续 `> 30%` 达 10 分钟 | 纯 DB 多副本集中到期争抢；评估 Redis 加速、降低并发或检查到期分布 |
| `DeferXRedisFallbackRateElevated` | `DB_FALLBACK` 发现速率持续 `> 1/s` 达 5 分钟 | Redis 离线/暂停/同步失败；任务仍由 DB 兜底，查 Redis 客户端与前缀配置 |
| `DeferXListenerAverageDurationHigh` | 某事件类型监听平均耗时持续 `> 20s` 达 10 分钟 | 长耗时/阻塞；接近租约或最大执行期限会抬高失权与过期恢复风险 |

规则注意事项：

- 所有表达式基于 `rate(...[5m])` 或 `increase(...[5m/10m])`。**缺失序列不会触发告警**（不是告警解除），无数据也不代表没有失败；对关键 `event_type` 如需“从未有事件”检测，请结合业务量指标或 DB SQL 另行设计。
- **只对可观测增量生效，不承诺“一次即告警”**：`DeferXLeaseExpiredExhausted`、`DeferXHandoffDecodeOrRouteSkipped` 的阈值是 `> 0`，但 `increase()`/`rate()` 在序列首样本即为 1、序列缺失或重启/抓取缺失后首样本即为 1 时可能没有可计算增量而不触发；已有可见 0 基线后首次真实递增到 1 才可能触发。`prometheus-alert-rules.test.yml` 用例 5–8 分别覆盖：首样本=1 不触发、缺失序列不触发、重启间隙后首样本=1 不触发、已有 0 基线后首次递增到 1 触发（promtool 实际求值通过）。**首条真实失败以带 `taskId` 的脱敏 ERROR 日志（`event=deferx.task.terminal_failed`）与 DB `status=4` 为准**；不要以“聚合告警未触发”推断没有最终失败。
- **NoData / 序列消失会退出 firing，不是故障恢复**：用例 9 先在可见 0 基线上触发 `DeferXLeaseExpiredExhausted`，随后样本消失，在同一规则上验证后续求值变为无告警（退出 firing）。这是缺少可求值数据，不代表故障恢复或失败已处理；必须另配 `up`/抓取/应用存活告警与 DB 对账（`promtool` 已实跑通过，见下）。
- `EXPLICIT_REFUSAL` 是预期竞争结果，未纳入 `DeferXWritebackNonCommitted`；测试文件第 4 个用例专门断言它不会触发该告警。
- 建议 `severity`、路由、接收人、分组/静默由接入方在 Alertmanager/观测平台配置；是否对 `LEASE_EXPIRED_EXHAUSTED` / `NON_RETRYABLE` 提高路由等级由业务决定，但指标的上述首样本/重启/缺失限制同样适用，不能把规则当成逐条可靠的“单次即报”通道。

**promtool 验证（真实命令与结果，2026-12-26 修订复验）**：

```bash
# 语法校验：SUCCESS: 8 rules found
docker run --rm --network none --entrypoint /bin/promtool \
  -v "$PWD/docs/guides/observability:/work:ro" -w /work \
  prom/prometheus:v2.55.1 check rules prometheus-alert-rules.yml

# 规则单测：SUCCESS（9 个用例：阈值触发、监听异常比例、领取拒绝比例、EXPLICIT_REFUSAL 不触发非提交写回告警；
# 租约耗尽告警的首样本=1 不触发/缺失不触发/重启间隙后首样本=1 不触发/已有 0 基线首次递增触发；
# 以及 NoData 退出 firing（不是故障恢复）——用例 9）
docker run --rm --network none --entrypoint /bin/promtool \
  -v "$PWD/docs/guides/observability:/work:ro" -w /work \
  prom/prometheus:v2.55.1 test rules prometheus-alert-rules.test.yml
```

> 本机 `prom/prometheus:v2.55.1` 镜像为 `linux/amd64`，在 `linux/arm64` 宿主经模拟运行，promtool 输出正常；仅验证规则语法与表达式离线求值，不代表已在生产 Prometheus 抓取真实指标上验证阈值。

## 5. Grafana 面板

[grafana-dashboard.json](grafana-dashboard.json)（UID `deferx-guide-overview`，标题 `DeferX Guide Overview (示例)`）是可直接导入 Grafana 11.x 的示例面板：

- 模板变量：`DS_PROMETHEUS`（选择 Prometheus 数据源）与 `event_type`（从 `deferx_worker_claim_total` 的 `event_type` 标签枚举，可多选；`includeAll: true` 且显式 **`allValue: ".*"`**，选 All 时按正则 `.*` 匹配）。
- **只有终态指标、尚无领取指标时**：变量枚举查询依赖 `deferx_worker_claim_total` 的标签值，若该指标序列尚未出现（例如只跑过最终失败、没有领取/发现指标序列），变量下拉列表可能为空；但显式 `allValue: ".*"` 让 All 仍解析为 `.*`，`deferx_task_terminal_failed_total{event_type=~".*"}` 等终态/成功面板不会被过滤掉。若要选择某个具体 `event_type`，需相应的 `deferx_worker_claim_total` 序列已出现；否则保持 All 并用标签/图例查看终态指标。`deferx_worker_discovery_total` 本身不带 `event_type` 过滤，不受影响。
- 面板覆盖：发现来源速率、领取结果速率、领取拒绝比例、交接结果速率、监听平均/最大耗时、回写结果速率、成功速率、计划到成功平均时延、最终失败速率（按 category/sub_reason），以及一块 Markdown 说明面板。
- 面板刻意不使用 `histogram_quantile`（默认 Timer 无 buckets），也不展示 DB backlog/HikariCP（非 Starter 指标）。
- 若指标序列尚未出现（新接入未启用桥接、无事件、抓取配置未加上），面板会显示无数据；先确认 `/actuator/prometheus` 中能看到相应 `deferx_*` 序列。
- **已做的导入验证**：修订后的 JSON 在隔离 Grafana 11.3.0 容器（`--network none`）中通过 HTTP API 导入并回读成功：`uid=deferx-guide-overview`、12 个面板、`event_type` 的 All value 回读为 `'.*'`；同时把所有面板的 `$event_type` 替换为 `.*` 后用 promtool 校验 PromQL 语法，并验证仅存在 `deferx_task_terminal_failed_total`（无领取指标）时终态速率表达式仍能求值出告警（见 remediation 证据）。**未验证**真实 Prometheus 抓取与面板在浏览器中的渲染效果。

## 6. 只读 SQL：查询范围、索引与实跑验证

两份脚本均为可直接交给客户端执行的只读脚本（MySQL 用 `START TRANSACTION READ ONLY`，PostgreSQL 用 `BEGIN TRANSACTION READ ONLY ... COMMIT`），只含 SELECT，**不返回 `payload`、`business_key`、`remark`、`claim_token` 或原始异常**；`last_error` 仅输出前 200 字符（框架写入前已脱敏并限长 ≤1000 码点）。明细均有 `LIMIT`，摘要只按终态/到期索引范围聚合。大表上 COUNT/GROUP BY 仍可能较重：请用只读账号、设置 `max_execution_time`（MySQL）/`statement_timeout`（PG）并低频率执行或指向只读实例。

| 查询 | 内容 | 预期使用索引（以 `docs/sql/` 权威 DDL 为准） |
| --- | --- | --- |
| Q1 | 到期未领取积压数 + 最老到期延迟秒数 | `idx_deferx_task_execute (status, execute_at, id)` |
| Q2 | 积压老化分桶（>1m / >5m / >30m） | `idx_deferx_task_execute` |
| Q3 | 到期积压按事件类型 Top 20；`oldest_due_at_utc` 为显式转换后的 UTC 时间（不带时区后缀） | `idx_deferx_task_execute` 范围（小结果集时优化器可能选其它 status 前导索引，避免全表） |
| Q4 | 未来 5 分钟内到期量 | `idx_deferx_task_execute` 范围 |
| Q5 | 已过租约的 `PROCESSING` 行数与**最久**过期秒数（`oldest_expired_for_sec` 取 `MIN(lease_until)`，与 Q6 第一行一致；无过期行时为 `0`） | `idx_deferx_task_lease (status, lease_until, id)` |
| Q6 | 已过期租约明细 Top 20 | `idx_deferx_task_lease`（按 `lease_until, id` 排序） |
| Q7 | 当前处理中任务 Top 20 | `idx_deferx_task_lease` |
| Q8 | 最近 24h 全类型最终失败明细概览 Top 50（**不是聚合告警的候选集来源**：较新的其他类型超过 50 条会把目标类型挤出，见下方模板） | `idx_deferx_task_finished (status, finished_at, id)`（倒序扫描） |
| Q9 | 最近 24h 三种终态数量 | `idx_deferx_task_finished` 范围 |
| Q10 | 最近 24h 最终失败按事件类型 Top 20 聚合概览（只作计数佐证；不替代逐行候选） | `idx_deferx_task_finished` 范围 |
| Q11 | 各终态最老 `finished_at` 原始值（仅欠账线索，不是直接故障判定；`never` 状态排除、正常间隔 `I + T_round` 容差见下） | `idx_deferx_task_finished`（分组最小值/松散索引） |

**时间与字段方言**

- MySQL：`DATETIME(3)` 存 UTC 墙钟，统一用 `UTC_TIMESTAMP(3)` 比较（不受会话 `time_zone` 影响；已在非 UTC 会话 `+08:00` 下实跑验证）；`event_type` 是 `VARBINARY`，展示时 `CONVERT(event_type USING utf8mb4)`；`task_id_hex` 为 `LOWER(HEX(id))`（MySQL 8 也可 `BIN_TO_UUID(id)` 显示带连字符 UUID；模板保持 5.7 兼容）。
- PostgreSQL：`TIMESTAMPTZ(3)` 用可索引的 `statement_timestamp()` 比较——它只在**同一条语句内**一致，不是事务级固定值（不要与事务级 `now()`/`transaction_timestamp()` 混同，多语句事务中每条语句开始时间不同）；**不用** volatile 的 `clock_timestamp()`。`event_type` 是 `BYTEA`，展示时 `convert_from(event_type, 'UTF8')`；`task_id` 直接输出 UUID。`oldest_due_at_utc` 用 `MIN(execute_at) AT TIME ZONE 'UTC'` 输出 UTC 墙钟时间且不带 `+00`/`+08` 后缀（已在会话 `Asia/Shanghai` 下实跑验证不随会话变化）。
- **索引命名差异提示**：历史报告 `#27` §1.1 注释把积压查询依赖索引写作 `idx_deferx_task_due`；当前权威 DDL 实际为 `idx_deferx_task_execute (status, execute_at, id)`，且 PostgreSQL 侧 `idx_deferx_task_execute`、`idx_deferx_task_lease`、`idx_deferx_task_finished` 均为普通复合 B-tree 索引，**不是 partial index**。以 DDL 为准。

**Q8 / Q10 / Q11 使用边界**

- **Q8/Q10 不能直接充当聚合告警的候选集**：Q8 是最近 24h 全类型 Top 50 概览，若较新的其他 `event_type` 失败超过 50 条，目标类型较早的失败会被挤出；先取 Q8 行再在客户端按告警 `event_type` 过滤会漏掉目标。Q10 只是各类型 Top 20 的聚合概览，也不提供逐行候选。仅收到聚合告警时请使用下方模板（`WHERE` 先按 `event_type` 与具体 UTC `[from, to)` 窗口过滤，再排序/限制）。
- **Q11 不是直接故障判定**：Q11 返回各终态最老 `finished_at` 原始值。某状态配置为永久保留（如 `failed-retention=never`）时该状态永不清理，其最老值持续变老属预期，**应排除该行**；有限保留期下，正常 `cleanup.interval=I` 与执行耗时 `T_round` 允许记录超过保留期后继续保留约 `I + T_round`（及轮次预算影响），应以**持续**早于“当前时间 − 保留期 − `I` − `T_round`（留观察余量）”或趋势持续上升作为欠账信号，而非瞬时超过保留期就判故障。缩短保留期不会提高清理吞吐，只会扩大待清理工作量，可能加重欠账（详见[运维排障手册](../operations-guide.md#24-cleanupinterval-调优区间与劝退场景)）。

### 告警候选模板（MySQL / PostgreSQL）

仅收到聚合告警（如 `DeferXTerminalFailureBurst` / `DeferXLeaseExpiredExhausted`）时，用下面两份可直接复制的模板按告警的 `event_type` 与具体时间窗口找 `status=4` 候选。要求：**先 `WHERE` 过滤 `event_type` 与具体起止时间 `[from, to)`，再 `ORDER BY finished_at DESC, id DESC LIMIT 50`**；模板均可只读执行（仅 SELECT，请使用只读账号或 `READ ONLY` 事务），只投影脱敏字段（内部 `task_id`、事件类型、尝试次数、终态时间、`LEFT(last_error, 200)` 前缀），**不返回 `payload`、`business_key`、`remark`、`claim_token`**。时间窗口必须有界且紧贴本次告警（告警评估窗口 + 抓取/告警延迟与允许迟到，建议不超过 24 小时；两端都写上界），不要改成开放范围或无限扩大 `LIMIT`。

> **示例值**：下面模板以 `event_type = 'order.timeout.close'`、UTC 窗口 `[2026-12-26 10:00:00Z, 2026-12-26 10:15:00Z)` 为例，可原样复制执行；**用于真实告警时必须把事件名与两个起止时间替换为该次告警的实际值**。边界语义为 `finished_at >= from AND finished_at < to`（含起点、不含终点）。

**MySQL（5.7.44 / 8.0；`DATETIME(3)` 按 UTC 墙钟存储）**

```sql
SELECT LOWER(HEX(id)) AS task_id_hex,
       CONVERT(event_type USING utf8mb4) AS event_type,
       attempts,
       max_attempts,
       finished_at,
       LEFT(last_error, 200) AS last_error_prefix
FROM deferx_task
WHERE status = 4
  AND event_type = CAST('order.timeout.close' AS BINARY)
  AND finished_at >= '2026-12-26 10:00:00.000'
  AND finished_at <  '2026-12-26 10:15:00.000'
ORDER BY finished_at DESC, id DESC
LIMIT 50;
```

- MySQL 时间参数按 **UTC 墙钟**填写（不能用本地时间或带偏移的字符串）；`DATETIME(3)` 与字符串字面量比较不做会话时区转换，已在 `+08:00` 会话验证。`event_type` 是 `VARBINARY`，用 `CAST('...' AS BINARY)` 做精确字节比较。
- 若改用 JDBC 预编译绑定：`event_type = CAST(? AS BINARY)`，`finished_at >= CAST(? AS DATETIME(3)) AND finished_at < CAST(? AS DATETIME(3))`；两个时间参数须绑定 UTC 墙钟值（如 `LocalDateTime`/`"yyyy-MM-dd HH:mm:ss.SSS"` 字符串，按 UTC 填写，不要先按会话时区转换）。

**PostgreSQL（15；`TIMESTAMPTZ(3)`）**

```sql
SELECT id AS task_id,
       convert_from(event_type, 'UTF8') AS event_type,
       attempts,
       max_attempts,
       finished_at AT TIME ZONE 'UTC' AS finished_at_utc,
       LEFT(last_error, 200) AS last_error_prefix
FROM deferx_task
WHERE status = 4
  AND event_type = convert_to('order.timeout.close', 'UTF8')
  AND finished_at >= '2026-12-26 10:00:00+00'::timestamptz
  AND finished_at <  '2026-12-26 10:15:00+00'::timestamptz
ORDER BY finished_at DESC, id DESC
LIMIT 50;
```

- PostgreSQL `event_type` 是 `BYTEA`，用 `convert_to('...', 'UTF8')` 做 UTF-8 字节精确比较；时间字面量显式带 `+00` 再 `::timestamptz` 表示绝对 UTC 瞬时，已在 `Asia/Shanghai` 会话验证不受会话 `TimeZone` 影响。投影中 `finished_at AT TIME ZONE 'UTC' AS finished_at_utc` 将终态时间显示为 UTC 墙钟且不带时区后缀（`timestamptz` 原始列若直接投影会按会话时区显示偏移，容易与 MySQL 的 UTC 墙钟混淆；过滤条件本身不随会话时区改变）。
- 若改用绑定参数：`event_type = convert_to($1::text, 'UTF8')`（或绑定原始 UTF-8 字节用 `$1::bytea`）；若 `$2`/`$3` 是 UTC 墙钟 `timestamp without time zone`，必须显式写 `finished_at >= ($2::timestamp AT TIME ZONE 'UTC') AND finished_at < ($3::timestamp AT TIME ZONE 'UTC')`（或直接绑定带偏移的 `$2::timestamptz`/`$3::timestamptz`）；**不要**把无时区 `timestamp` 参数直接与 `timestamptz` 比较而依赖会话时区。

**候选结果使用规则（禁止越界补偿）**

- 返回 `0` 行：该 `event_type` 在窗口内无已确认 `status=4` 行；可能是窗口选错/告警迟到超窗，或记录已过保留期被清理；不得推断“没有失败”或补偿。可在只读、有界前提下小幅调整窗口复核。
- 返回**恰好 1 行**且与同一窗口内带 `taskId` 的最终失败 ERROR 日志/通知事件对应同一记录：才可作为该条最终失败的候选，继续运维手册 §4 的业务事实复核。
- 返回**多行**、日志缺失/与返回行不匹配、或只有聚合告警无逐条证据：**候选不唯一，不得补偿**；继续只读、有界地缩小/扩大核查（若日志/SPI 已给出 `taskId`，改用下方单条任务只读定位模板按 ID 精确查）。
- 返回行数**达到 `LIMIT 50`**：结果可能被截断、不是完整候选集；必须缩窄时间窗口或按 `(finished_at, id)` 键集分页继续有界读取，不得直接视为唯一候选。
- 不要为方便定位而给指标/告警新增 `taskId`、业务标识或异常原文等高基数敏感标签；`taskId` 只来自脱敏 ERROR 日志/SPI 事件，或从 DB 候选行只读取用。

**隔离容器实跑记录（2026-12-26；含独立评审后的修订复验）**

- 环境：本机 Docker 启独立临时容器（`--network none`，无端口对外暴露；未连接任何既有环境），确认 `MySQL 8.0.45` 与 `PostgreSQL 15.20`，直接加载仓库未修改的 `docs/sql/deferx-mysql.sql` 与 `docs/sql/deferx-postgresql.sql`（两库均核对 19 列；MySQL 另有 PRIMARY、`uk_deferx_task_active` 与三个 `idx_deferx_task_*`，PG 为 `uk_deferx_task_active`、主键与三个 `idx_deferx_task_*`）。
- **修订轮 Q5/Q3 精确复验（`remediation/verify_sql_remediation.py`，从真实 SQL 文件提取未改写的 SELECT 语句执行）**：
  - 空表：两份未修改的完整 SQL 文件执行退出 `0`；Q5 空样本两库均为 `expired_lease_backlog=0, oldest_expired_for_sec=0`。
  - 合成夹具（仅在临时容器内，不入仓）：两条已过期 `PROCESSING` 行的 `lease_until` 分别为 `30` 分钟前与 `2` 分钟前，另有 1 条未过期 `PROCESSING` 与两条到期 `PENDING`；在**非 UTC 会话**中执行——MySQL 客户端 `--init-command=SET time_zone='+08:00'`（会话值核对为 `+08:00`），PostgreSQL 会话 `Asia/Shanghai`（`SET TIME ZONE`/`SHOW TimeZone` 核对）。
  - Q5 结果两库精确为 `expired_lease_backlog=2, oldest_expired_for_sec=1800`（取 `MIN(lease_until)` 的 30 分钟前那一行，不再是最新过期的约 120 秒）；Q6 第一行均为 30 分钟前夹具的 ID（MySQL `019000000000700080000000000000a1`，PG `01900000-0000-7000-8000-0000000000a1`）、第二行为 2 分钟前 ID，未过期的 `PROCESSING` 行被排除——`Q5.oldest_expired_for_sec` 与 `Q6` 首行方向一致。
  - Q3 在非 UTC 会话下：夹具插入 UTC 到期时间 `2026-12-26 10:00:00Z` / `10:05:00Z`，两库 `oldest_due_at_utc` 输出分别为 `2026-12-26 10:00:00.000`（MySQL）与 `2026-12-26 10:00:00`（PG，显式 `AT TIME ZONE 'UTC'`、无时区后缀），未被会话 `+08:00`/`Asia/Shanghai` 偏移成 `18:00` 或 `+08`。两库完整 SQL 文件在同一非 UTC 会话下整文件执行退出 `0`。
  - 同一轮还运行了主代理提供的 `run-sql-check.sh`（空表 + 一次性夹具整文件执行退出 `0`）与 `verify_guides.py`（本地 Markdown 链接 103 个解析通过、19 项配置表与 metadata 对照、Grafana JSON/PromQL targets 解析通过）。
- **首轮索引选择观察（行/索引条件未因 Q5/Q3 修改而改变）**：临时容器内曾以 13 条多状态夹具 + 各 20,000 条合成行 `ANALYZE` 后观察 `EXPLAIN`：
  - MySQL（13 条夹具）：Q1/Q2 `range` on `idx_deferx_task_execute`，`Extra: Using where; Using index`；Q6 `range` on `idx_deferx_task_lease`；Q8 `range` on `idx_deferx_task_finished` + `Backward index scan`；Q9 `range` on `idx_deferx_task_finished` + `Using index`；Q11 `Using index for group-by`。批量后当到期行占比很高时，MySQL 优化器对 Q1/Q2 改选 `ref` on `idx_deferx_task_lease (status=0)` 再过滤 `execute_at`（仍是 status 前导索引，非全表；数据分布影响计划）。
  - PostgreSQL：批量后 Q6 `Index Scan using idx_deferx_task_lease`；Q8 `Index Scan Backward using idx_deferx_task_finished`；Q5 `Bitmap Index Scan on idx_deferx_task_lease`；Q9 `Bitmap Index Scan on idx_deferx_task_finished`（小夹具时曾走 seq scan，属成本模型选择）；Q1 在到期行占比高时自然计划为 Seq Scan，执行 `SET enable_seqscan=off` 验证可走 `Index Only Scan using idx_deferx_task_execute`；Q3 同法验证可走该索引的 Bitmap Index Scan。
- **告警候选模板复验（followup，脚本从 README 原文提取两个 SQL 模板，不改写即执行）**：隔离 `--network none` MySQL 8.0.45 / PostgreSQL 15.20，原样加载仓内 DDL，在非 UTC 会话（MySQL `+08:00`、PG `Asia/Shanghai`）下：
  - 夹具：1 条较早目标失败 `order.timeout.close`（`finished_at=2026-12-26 10:00:00Z`，`status=4`、`attempts=5`）+ 55 条较新其他类型失败 `payment.remind`（`finished_at=10:20:01Z～10:20:55Z`），共 56 条 `status=4`；
  - 未修改 SQL 资产中的 Q8（最近 24h 全类型 Top 50）两库均返回 50 行、全部为 `payment.remind`，**目标 `order.timeout.close` 行被挤出（absent）**；
  - README 告警候选模板（`WHERE` 先限定 `status=4`、`event_type`、UTC `[10:00,10:15)` 半开窗口，再 `ORDER BY finished_at DESC, id DESC LIMIT 50`）两库均返回**恰好 1 行目标**：`task_id` 为目标 ID、`event_type=order.timeout.close`、`attempts=5`、`max_attempts=5`、MySQL `finished_at=2026-12-26 10:00:00.000`、PG `finished_at_utc=2026-12-26 10:00:00`（显式 UTC 无后缀）；未投影 `payload` 或 55 条其他类型行；
  - **空/时间错不误中**：空表两库 0 行；错窗口 `[10:20,10:21)`（区间内正有 55 条其他类型行、但不含目标类型）0 行；错 `event_type='inventory.sync'` 于目标窗口 0 行；半开上界 `finished_at < '10:00:00'`（窗口 `[09:45,10:00)`，目标恰在 10:00）0 行；
  - 证据：`/tmp/deferx-tickets-28-29.AZw6k1/28/remediation/followup/logs/candidate-summary.log`、`mysql-default-q8.out`、`pg-default-q8.out`、`mysql-readme-candidate-template.out`、`pg-readme-candidate-template.out`、`negative-variants.out`、提取的 SQL 模板文件与 `verify_alert_candidates.py`。SQL 资产仍为每库 11 条 SELECT（模板只增于 README，不改原 11 条验收查询）。
- 局限：仅实跑 MySQL 8.0.45 与 PostgreSQL 15.20，**未**在 MySQL 5.7.44（脚本按 5.7 兼容语法编写但未实测）、生产数据规模或只读副本上验证；未在真实生产库执行任何查询。小夹具的 `EXPLAIN` 只说明索引可用性与计划形态，不代表生产性能；告警候选模板的夹具也只验证语法/过滤语义与防挤出，不代表生产查询延迟。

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
| Prometheus 规则语法与代表性求值 | `VERIFIED` | `promtool check rules`：`SUCCESS: 8 rules found`；`promtool test rules`：`SUCCESS`（9 用例：含阈值/比例告警正例、`EXPLICIT_REFUSAL` 不触发；租约耗尽首样本=1/缺失序列/重启间隙后首样本=1 不触发与已有 0 基线首次递增触发；以及用例 9 证明 NoData/序列消失后从 firing 退出，属于无数据而非故障恢复） |
| Grafana JSON 可解析、结构完整、All 配置正确 | `VERIFIED` | `python3 -m json.tool` 通过；自检 10 个 timeseries 唯一 ID、全部 target expr 非空、变量引用完整；`event_type` `includeAll=true` 且 `allValue=".*"`；替换 `$event_type`→`.*` 后 10 条 PromQL 经 `promtool check rules` 通过；仅输入 `deferx_task_terminal_failed_total`（无领取指标序列）时终态速率面板表达式经 `promtool test rules` 求值出预期探针告警 |
| Grafana 11.3.0 隔离容器 API 导入并回读 | `VERIFIED` | `run-grafana-import.sh`（`--network none`，Grafana 11.3.0）退出 0：`deferx-guide-overview` 12 个 panel 接受，回读 `event_type` 的 All value 为 `'.*'` |
| 告警候选模板（MySQL / PostgreSQL，README 原文提取）防挤出与负例 | `VERIFIED`（MySQL 8.0.45 / PostgreSQL 15.20 隔离容器） | 原样 DDL；夹具 1 条较早目标 `order.timeout.close` + 55 条较新 `payment.remind`；未改 Q8 两库丢失目标（Top 50 全为其他类型），模板两库各返回恰好 1 行目标且只投影脱敏字段；空表/错窗口（含 55 条其他类型）/错 event_type/上界等于目标时刻均 0 行；`+08:00`/`Asia/Shanghai` 会话验证 UTC 过滤与 PG `finished_at_utc` 无后缀输出 |
| MySQL 只读 SQL 在真实 DDL 上可执行、Q5/Q3 修订正确 | `VERIFIED`（MySQL 8.0.45 隔离容器） | 权威 DDL 原样加载；SQL 资产保持 11 条 SELECT（本轮仅更新 Q11 解读注释）；空表 Q5 `(0,0)`；30m/2m 过期夹具在 `+08:00` 非 UTC 会话 Q5 `(2,1800)`、Q6 首行为 30m 行；Q3 `oldest_due_at_utc` 保持 UTC；完整文件与主代理 `run-sql-check.sh` 退出 0；索引观察见上 |
| PostgreSQL 只读 SQL 在真实 DDL 上可执行、Q5/Q3 修订正确 | `VERIFIED`（PostgreSQL 15.20 隔离容器） | 权威 DDL 原样加载；SQL 资产保持 11 条 SELECT（仅 Q11 注释变更）；空表 Q5 `(0,0)`；30m/2m 过期夹具在 `Asia/Shanghai` 非 UTC 会话 Q5 `(2,1800)`、Q6 首行为 30m 行；Q3 输出 UTC 时间 `2026-12-26 10:00:00`（无时区后缀、未被 `+08` 偏移）；完整文件与主代理 `run-sql-check.sh` 退出 0；`statement_timestamp()` 可索引路径已核对 |
| 真实 Prometheus 抓取应用指标、告警路由/通知送达 | `NOT VERIFIED` | 未启动 Spring Boot 应用或 Prometheus server 端到端抓取；规则仅 promtool 离线求值，dashboard PromQL 仅离线语法/终态单序列探针，无真实数据抓取 |
| Grafana 面板在浏览器中的真实渲染效果 | `NOT VERIFIED` | 已做 Grafana 11.3.0 API 导入/回读与 PromQL 离线校验；未在浏览器打开面板核对像素渲染，也未连真实 Prometheus 数据源 |
| MySQL 5.7.44 实跑 SQL、生产规模性能、只读副本行为 | `NOT VERIFIED` | 本轮 SQL 仅在 MySQL 8.0.45 / PG 15.20 隔离容器的小夹具与首轮 20k 合成行执行；未测 5.7.44 与生产规模 |
| 告警阈值/SLO 是否适合实际业务、首条失败能否由指标覆盖 | `NOT VERIFIED` | 所有阈值/窗口都是示例；已明确首样本/缺失/重启可漏报，首条失败需日志/DB；阈值需接入方按真实压测与业务容忍度校准 |
