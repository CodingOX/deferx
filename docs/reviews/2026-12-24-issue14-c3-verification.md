# DeferX V1 · 分阶段运行观测与最终失败诊断核验记录（#14 / C3）

2026-12-24 · 对应 GitHub Issue `#14`「[V1 13] 分阶段运行观测与最终失败诊断（C3）」。本文记录隔离工作树 `feat/issue-14-c3-observability` 的三切片 TDD 实现、双库（MySQL 5.7.44 / PostgreSQL 15.20）与 Redis 6.2.24 实测证据、脱敏结构化日志样本与明确未验证边界；不宣称 V1 整体发布通过。

## 结论

三条验收标准已在 **MySQL 5.7.44/InnoDB** 与 **PostgreSQL 15.20**（直接加载 `docs/sql/deferx-mysql.sql`、`docs/sql/deferx-postgresql.sql` 权威 DDL）上完成实测；发现来源区分与漏索引拾回另在 **Redis 6.2.24** 路径实测。未新增运行时依赖、未改动 `deferx-core`（严格保持既有 11 个公开契约）、未改动 `DeferXProperties`（严格保持 V1 19 项公开配置）、未改动 SQL DDL、未改动 `DeferXScheduler.find()`。

- **AC 1 · C3 五阶段归因、漏索引兜底、竞争/未知提交与回写重试不重复记监听（切片 1，RED → GREEN）**：扩展内部 `WorkerDiagnostics`（保留 `#13` 全部既有类型与 6 参 `DiscoveryEvent` 构造重载），新增内部 `WorkerObservability` 低基数聚合器。在 `DeferXWorker` 的发现、领取、交接、监听、回写五阶段完成埋点：精确区分 `DB` / `DB_FALLBACK` / `REDIS_HEAD_DUE` / `REDIS_WAKE_OR_RECHECK` / `UNKNOWN`；行锁等待仅归 `CLAIM`；`onBeforeHandoff` 注入等待仅归 `HANDOFF`；慢监听与慢回写各自独立归因；交接跳过（`SKIPPED_SHUTDOWN` / `SKIPPED_ROUTE_MISSING` / `SKIPPED_DECODE_FAILED` / `SKIPPED_OWNERSHIP_LOST`）的 `durationNanos` 严格为 `null`；监听未退出前无完成样本；同轮成功回写重试 2 次记 2 条 `WritebackEvent` 且 `ListenerEvent` / 实际监听执行严格为 1 次。
- **AC 2 · 最终失败三分类日志/计数、只读 DB 定位、脱敏低基数与出口故障隔离（切片 2，RED → GREEN）**：在 `DeferXTaskRepository` 新增内部只读 `findTerminalFailedById(UUID)`（仅查 `status = 4`，不选 `payload` / `business_key` / `remark`，不影响公开 `DeferXScheduler.find()`）。`completeTerminalFailure` 与 `recoverOne` 的 `markExpiredFailed` 仅在 DB 确认 `COMMITTED` 后发射 `TerminalFailureEvent`（主分类 `NON_RETRYABLE` / `ATTEMPTS_EXHAUSTED` / `LEASE_EXPIRED_EXHAUSTED`，子原因 `LISTENER` / `DECODE` / `ROUTE_MISSING` / `LEASE_EXPIRED`）与单行脱敏结构化日志；`COMMIT_UNKNOWN` / `EXPLICIT_REFUSAL` / `PENDING` 重试期间零误报；观测出口与日志出口均独立 `try/catch (RuntimeException)` 隔离。
- **AC 3 · 成功计划到终态时延 vs 单调时钟监听耗时与边界护栏（切片 3，RED → GREEN）**：在 `DeferXTaskRepository` 补充 `LockedTaskRow.scheduledAt`，`completeSuccess` 仅在 DB 确认 `COMMITTED` 后发射 `TaskSuccessEvent`；`scheduledToFinishedMillis` 严格按纯 DB 时钟 `Duration.between(scheduledAt, finishedAt).toMillis()` 计算，与同进程单调时钟 `ListenerEvent.durationNanos` 清晰分离；重试不改写初始 `scheduled_at`；`CANCELLED`、`FAILED` 与回滚任务不产生 `TaskSuccessEvent`、不混入成功时延统计。L1 架构护栏锁定 `deferx-core` 11 个公开契约与 `DeferXProperties` 19 项配置。

## 三切片与归档证据（JDK 17.0.15）

| 切片 | 公共接缝与验证范围 | RED 归档 | GREEN 归档 | 结果 |
| --- | --- | --- | --- | --- |
| 切片 1 | 五阶段归因、Redis 来源区分、跳过零值禁止、未退出无样本、回写重试不重计监听 | [slice1-red](artifacts/2026-12-24-issue14-slice1-red/)（L1 `exit=1`，4 Run / 3 Fail / 0 Err；容器 `exit=1`，14 Run / 14 Fail / 0 Err） | [slice1-green](artifacts/2026-12-24-issue14-slice1-green/)（L1 `exit=0`，23/0/0；容器 `exit=0`，14/0/0） | `VERIFIED` |
| 切片 2 | 最终失败三分类、只读 DB 定位、脱敏低基数、提交未知边界与出口故障隔离 | [slice2-red](artifacts/2026-12-24-issue14-slice2-red/)（L1 `exit=1`，2 Run / 1 Fail / 0 Err；容器 `exit=1`，6 Run / 6 Fail / 0 Err） | [slice2-green](artifacts/2026-12-24-issue14-slice2-green/)（L1 `exit=0`，2/0/0；容器 `exit=0`，6/0/0） | `VERIFIED` |
| 切片 3 | 成功计划到终态时延（纯 DB）vs 单调监听耗时、非成功边界与架构护栏 | [slice3-red](artifacts/2026-12-24-issue14-slice3-red/)（L1 架构护栏 `exit=0`，2/0/0；容器 `exit=1`，4 Run / 4 Fail / 0 Err） | [slice3-green](artifacts/2026-12-24-issue14-slice3-green/)（全量 L1 `exit=0`，101/0/0；容器 `exit=0`，4/0/0） | `VERIFIED` |

全量决策日志见 [2026-12-24-issue14-decision-log.tsv](artifacts/2026-12-24-issue14-decision-log.tsv)。

## C3 五阶段实测样本

| 数据库 | 场景 | `discoverySource` | `claimMs` | `handoffMs` | `listenerMs` | `writebackMs` |
| --- | --- | --- | --- | --- | --- | --- |
| PostgreSQL 15.20 | 行锁等待（持锁 ~420ms） | `DB` | `433` | `0` | `0` | — |
| PostgreSQL 15.20 | `onBeforeHandoff` 注入等待（350ms） | `DB` | `7` | `360` | `0` | — |
| PostgreSQL 15.20 | 慢监听（350ms）+ 慢回写（350ms） | `DB` | `8` | `0` | `360` | `367` |
| MySQL 5.7.44 | 行锁等待（持锁 ~420ms） | `DB` | `439` | `0` | `0` | — |
| MySQL 5.7.44 | `onBeforeHandoff` 注入等待（350ms） | `DB` | `9` | `361` | `0` | — |
| MySQL 5.7.44 | 慢监听（350ms）+ 慢回写（350ms） | `DB` | `10` | `0` | `352` | `377` |

Redis 6.2.24 发现来源样本（双库均通过）：
- PostgreSQL 15.20：`fallback=DB_FALLBACK`、`wake=REDIS_WAKE_OR_RECHECK`、`headDue=REDIS_HEAD_DUE`（`counts={REDIS_HEAD_DUE=1, DB_FALLBACK=6, REDIS_WAKE_OR_RECHECK=1}`）
- MySQL 5.7.44：`fallback=DB_FALLBACK`、`wake=REDIS_WAKE_OR_RECHECK`、`headDue=REDIS_HEAD_DUE`（`counts={REDIS_HEAD_DUE=1, DB_FALLBACK=5, REDIS_WAKE_OR_RECHECK=1}`）

## 最终失败脱敏结构化日志样本

均不含测试注入的 `SECRET_PAYLOAD_999`、`BIZ_KEY_SECRET_888`、`REMARK_SECRET_777`、`RAW_EX_MSG_SECRET_666` 与控制字符 `\r`/`\n`/`\u0000`：

```text
# PostgreSQL 15.20
event=deferx.task.terminal_failed taskId=01a2a89e-9b72-785a-a5ce-66c17884873c eventType=C3_DIAG_EVENT attempts=2 maxAttempts=2 category=ATTEMPTS_EXHAUSTED subReason=LISTENER lastError=LISTENER:IllegalStateException finishedAt=2026-12-24T15:14:56.761Z
event=deferx.task.terminal_failed taskId=01a2a89e-9c89-7045-a20a-0a64a145d553 eventType=C3_DIAG_EVENT attempts=1 maxAttempts=2 category=NON_RETRYABLE subReason=LISTENER lastError=LISTENER:NonRetryableDeferXException finishedAt=2026-12-24T15:14:56.882Z
event=deferx.task.terminal_failed taskId=83238f1c-5b4a-4de1-bc3a-fdea35d896c0 eventType=C3_DIAG_EVENT attempts=3 maxAttempts=3 category=LEASE_EXPIRED_EXHAUSTED subReason=LEASE_EXPIRED lastError=LEASE:expired finishedAt=2026-12-24T15:14:57.131Z

# MySQL 5.7.44
event=deferx.task.terminal_failed taskId=01a2a89e-ca1d-7e5a-8470-27a645598646 eventType=C3_DIAG_EVENT attempts=2 maxAttempts=2 category=ATTEMPTS_EXHAUSTED subReason=LISTENER lastError=LISTENER:IllegalStateException finishedAt=2026-12-24T15:15:08.723Z
event=deferx.task.terminal_failed taskId=01a2a89e-cb3c-77b6-b596-6764f47b3668 eventType=C3_DIAG_EVENT attempts=1 maxAttempts=2 category=NON_RETRYABLE subReason=LISTENER lastError=LISTENER:NonRetryableDeferXException finishedAt=2026-12-24T15:15:08.855Z
event=deferx.task.terminal_failed taskId=be53d181-d82f-450d-9286-f04c5cc4eda9 eventType=C3_DIAG_EVENT attempts=3 maxAttempts=3 category=LEASE_EXPIRED_EXHAUSTED subReason=LEASE_EXPIRED lastError=LEASE:expired finishedAt=2026-12-24T15:15:09.084Z
```

## 成功计划到终态时延 vs 单调时钟监听耗时样本

带 1 次 `500ms` 退避重试后快速成功（`attempts=2`，`scheduled_at` 未被重试改写）：

| 数据库 | `scheduledToFinishedMs`（纯 DB `finished_at - scheduled_at`） | `listenerMaxMs`（同进程单调时钟） | `attempts` |
| --- | --- | --- | --- |
| PostgreSQL 15.20 | `728` | `2` | `2` |
| MySQL 5.7.44 | `725` | `0` | `2` |

## 全量 L1 回归

- 命令：`JAVA_HOME=$(/usr/libexec/java_home -v 17.0.15) mvn -B test`
- 结果：`exit=0`、`BUILD SUCCESS`，**101/101 通过**（`deferx-core` 1/1、`deferx-spring-boot-autoconfigure` 96/96（含 `DeferXWorkerUnitTest` 19/19、`DeferXWorkerC3ObservabilityUnitTest` 4/4、`DeferXWorkerTerminalFailureDiagnosticsUnitTest` 2/2、`DeferXIssue14ArchitectureGuardUnitTest` 2/2）、`deferx-spring-boot-starter` 4/4）。

## 容器镜像与 DDL

- `docker.io/library/mysql:5.7.44@sha256:4bc6bc963e6d8443453676cae56536f4b8156d78bae03c0145cbe47c2aad73bb`（`linux/amd64`，驱动 `mysql-connector-j-8.0.33`，`docs/sql/deferx-mysql.sql`）
- `docker.io/library/postgres:15@sha256:dc4093953f104054d485ef4829eb20b7e72d7aec8851de75408333d4002f9dcd`（`linux/arm64`，驱动 `42.5.4`，`docs/sql/deferx-postgresql.sql`）
- `docker.io/library/redis:6.2@sha256:c1198c5ef10fbd0fefe26662bf27eec3fec17dbae77b025e1a45aeb6b9a4f231`（`redis_version:6.2.24`）

## 明确未验证边界

- 未接入外部 Micrometer / Prometheus / OpenTelemetry 后端，也未配置真实告警路由、阈值或值班通道（留待首个接入应用约定）。
- `ATTEMPTS_EXHAUSTED` 下的 `DECODE` 与 `ROUTE_MISSING` 子原因由 L1 单测覆盖；双库容器重点覆盖 `NON_RETRYABLE`、`ATTEMPTS_EXHAUSTED(LISTENER)` 与 `LEASE_EXPIRED_EXHAUSTED(LEASE_EXPIRED)` 三类主路径。
- `WorkerObservability` 为进程内内存低基数聚合，不承诺进程崩溃前的无损计数或日志投递；最终失败真相仍以 DB `deferx_task`（`status = 4`）为准。
- 业务补偿幂等防重（使用同一业务动作幂等键或原子状态条件）与 V1 整体验收矩阵仍待后续独立验收。
- 本轮切片 3 测试中的「回滚保持 `finished_at` 为 NULL」通过 `CommitFaultDataSource.UNCOMMITTED_DROPPED` 注入故障后即刻核查，未单独禁用后续重试线程。
