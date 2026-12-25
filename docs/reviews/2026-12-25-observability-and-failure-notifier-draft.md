# DeferX · 可选指标桥接与尽力而为通知回调设计草案

2026-12-25 · **已确认并实测**（L1 132/132 + MySQL 5.7.44 / PostgreSQL 15.20 双库 L2 14/14，含 C3 回归）。配套决策见 [ADR-0019](../adr/0019-observability-bridge-and-failure-notifier.md)；延续 [ADR-0004](../adr/0004-single-table-active-key.md)、[ADR-0014](../adr/0014-final-failure-and-compensation.md) 与 [ADR-0015](../adr/0015-starter-switches-and-retention.md)。

## 1. 目标与非目标

- **目标**：
  1. 将 `WorkerObservability` 已有的低基数五阶段与终态统计，通过**可选** Micrometer 自动配置暴露给接入方监控平台。
  2. 在 `deferx-core` 提供**可选**「尽力而为」的最终失败通知回调 SPI，方便接入方桥接现有告警或审计管道，无需解析文本日志。
  3. 明确**不引入物理死信队列**，维持单表 `deferx_task` 与现有清理语义。
- **非目标（刻意不做）**：
  - 不修改双库 DDL（`deferx-mysql.sql` / `deferx-postgresql.sql`）、五态模型与公开配置清单（**0 新增必填配置项**）。
  - 不强制聚合 Starter 引入 Micrometer 或任何告警 SDK（`deferx-core` 维持零 Spring / 零 Micrometer / 零 Redis / 零 Kotlin 运行时依赖）。
  - 不内置钉钉/企微/邮件/Webhook 发送器，不在应用内存做滑动窗口阈值告警，不承诺 at-least-once / 可靠投递。
  - 不新增 `deferx_dlq` 表、自动补偿或通用重放 API。

## 2. 清理与「无死信队列」边界提醒

| 状态 | 语义 | 自动清理器（`DeferXCleanup`）是否会删除 |
| --- | --- | --- |
| `0` `PENDING` | 待执行或等待重试（活跃任务） | **永不清理** |
| `1` `PROCESSING` | 处理中（活跃任务） | **永不清理** |
| `2` `SUCCESS` | 已成功（终态） | 默认按 `finished_at` 满 `30d` 分批清理 |
| `3` `CANCELLED` | 已取消（终态） | 默认按 `finished_at` 满 `30d` 分批清理 |
| `4` `FAILED` | 最终失败（终态，无重试额度/不可重试） | 默认按 `finished_at` 满 `30d` 分批清理；可设 `deferx.cleanup.failed-retention=never` 永久保留 |

单表 `status=4` + `idx_deferx_task_finished (status, finished_at, id)` + 终态释放 `active_key` 已形成逻辑死信集。若后续确实出现千万级历史压主表或必须 100% 可靠外发工单，再分别评估**冷热归档**或**持久化投递游标 / Outbox**。

## 3. 公开通知回调 SPI 草案（`deferx-core`）

包路径：`io.github.codingox.deferx`（与现有 11 个公开契约同包，零额外运行时依赖）。

```java
package io.github.codingox.deferx;

/**
 * 最终失败的尽力而为通知回调（at-most-once）。
 *
 * <p>仅在 DB 确认提交 FAILED 终态后触发；进程提交后崩溃或回调异常均可能漏报，
 * 精确事实仍以 DB status=4 为准。请勿在回调内直接做耗时阻塞或重放外部副作用。</p>
 */
@FunctionalInterface
public interface DeferXTerminalFailureNotifier {

    void onTerminalFailure(DeferXTerminalFailureEvent event);
}
```

事件载体（最小脱敏载荷，不包含 `payload`、`businessKey`、`remark`、`claimToken` 或原始异常对象）：

```java
package io.github.codingox.deferx;

import java.time.Instant;
import java.util.UUID;

public enum TerminalFailureCategory {
    NON_RETRYABLE,
    ATTEMPTS_EXHAUSTED,
    LEASE_EXPIRED_EXHAUSTED
}

public enum TerminalFailureSubReason {
    LISTENER,
    DECODE,
    ROUTE_MISSING,
    LEASE_EXPIRED
}

public record DeferXTerminalFailureEvent(
        UUID taskId,
        String eventType,
        int attempts,
        int maxAttempts,
        TerminalFailureCategory category,
        TerminalFailureSubReason subReason,
        String sanitizedLastError,
        Instant finishedAt
) {
}
```

> 说明：公开枚举位于 `deferx-core`，与内部 `WorkerDiagnostics` 同名枚举一一映射，避免内部包泄漏至公开契约。

- **装配与隔离规则**（`deferx-spring-boot-autoconfigure`）：
  - 通过 `ObjectProvider<DeferXTerminalFailureNotifier>` 按顺序获取所有已注册 Bean；无 Bean 时不增加额外分配。
  - 在 Worker 收尾线程**同步调用**（`DeferXWorker.emitTerminalFailureSafely(...)` 中，于 `observability.recordTerminalFailure(event)` 与 `diagnosticObserver.onTerminalFailure(event)` 之后逐个触发）。框架不内置异步队列或额外线程池；是否阻塞、是否异步投递外部渠道，全部由接入方实现自行决定。
  - 每个 Bean 独立 `try/catch (RuntimeException)`，记录脱敏告警日志并隔离故障；单个回调失败不得影响后续回调 Bean、不得影响任务终态、不得阻断执行槽释放。
  - 仅在 `COMPLETE_TERMINAL_FAILED` 或过期恢复写 `FAILED` 返回 `COMMITTED` 后触发；`deferx.enabled=false` 或 `deferx.worker.enabled=false` 时该实例不消费、自然不触发。

## 4. 可选 Micrometer 指标桥接草案（`deferx-spring-boot-autoconfigure`）

- **依赖声明**：在 `deferx-spring-boot-autoconfigure/pom.xml` 新增 `io.micrometer:micrometer-core`（版本跟随 Spring Boot BOM）并标记 `<optional>true</optional>`；`deferx-starter` 依赖树不传递引入。
- **装配条件**：`@ConditionalOnClass(MeterRegistry.class)` + `@ConditionalOnBean(MeterRegistry.class)`，且仅在 `deferx.enabled=true` 且 Worker 可用（存在 `DeferXWorker`）时注册。
- **映射清单**（全部来自现有 `WorkerObservability`，统一前缀拟定 `deferx.task.*` / `deferx.worker.*`）：

| 指标名（拟定） | 类型 | 低基数标签 | 来源与说明 |
| --- | --- | --- | --- |
| `deferx.worker.discovery` | Counter | `source` | `DiscoverySource`：`DB` / `DB_FALLBACK` / `REDIS_HEAD_DUE` / `REDIS_WAKE_OR_RECHECK` / `UNKNOWN` |
| `deferx.worker.claim` | Counter | `event_type`, `source`, `outcome` | 领取尝试按 `DbOutcomeKind` 统计 |
| `deferx.worker.handoff` | Counter | `event_type`, `outcome` | `HandoffOutcome`：`ENTERED` / `SKIPPED_*` |
| `deferx.worker.listener` | `Timer` | `event_type`, `outcome` | `ListenerOutcome`：`SUCCESS` / `EXCEPTION`；含耗时统计 |
| `deferx.worker.writeback` | `Counter` | `event_type`, `operation`, `outcome` | 按 `DbOperation` × `DbOutcomeKind` 区分 DB 故障与业务失败 |
| `deferx.task.success` | `Counter` | `event_type` | `COMPLETE_SUCCESS` 确认 `COMMITTED` 后累计 |
| `deferx.task.scheduled_to_finished` | `Timer` | `event_type` | 成功任务计划到终态时延（按 `event_type` 拆分；`millis < 0` 在 Micrometer `Timer` 中截断为 `0L` 以保证计数一致） |
| `deferx.task.terminal_failed` | `Counter` | `event_type`, `category`, `sub_reason` | 最终失败确认 `COMMITTED` 后累计，最适合配业务侧「一次即告警 / 窗口增量告警」 |

> 实现方式：采用事件驱动增量 `MetricsSink` 桥接（而非每次抓取时基于 `snapshot()` 轮询增量写入），避免计数翻倍或漏计。

### 三条统计口径红线

1. **只把确认提交的 `FAILED` 算作最终失败**：等待重试、失权被拒、连接获取失败、锁超时、SQL 异常和 `COMMIT_UNKNOWN` 均归入各自诊断计数，不得混入 `deferx.task.terminal_failed`。
2. **禁止高基数与敏感标签**：严禁在任何 Meter Tag 中放入 `taskId`、`businessKey`、`claimToken`、异常原文、`payload` 或 `remark`。
3. **区分业务失败与平台健康度**：业务值班通常关注 `deferx.task.terminal_failed`；平台同事关注 `deferx.worker.writeback` 中的非 `COMMITTED` 计数、`deferx.worker.listener{outcome=EXCEPTION}` 与 `LEASE_EXPIRED_EXHAUSTED`。

## 5. 最小验收计划（已实测）

- **依赖树回归**：核验 `deferx-core` 与 `deferx-spring-boot-starter` 运行时不传递 Micrometer。
- **L1 单元测试**：
  - `DeferXTerminalFailureNotifier` 多 Bean 顺序调用、某 Bean 抛异常不阻断后续 Bean 与槽位释放、事件不包含敏感字段。
  - 无 `MeterRegistry` 时自动装配正常启动且零报错；有 `SimpleMeterRegistry` 时各指标计数/标签准确且不重复累加。
  - 回写 `EXPLICIT_REFUSAL` / `COMMIT_UNKNOWN` / 连接失败时，不触发通知回调，不递增 `deferx.task.terminal_failed`。
- **L2 双库容器测试**（MySQL 5.7.44 + PostgreSQL 15）：
  - 分别触发 `NON_RETRYABLE`、`ATTEMPTS_EXHAUSTED`、`LEASE_EXPIRED_EXHAUSTED` 三类最终失败，核对 DB 终态、回调载荷与 Micrometer `deferx.task.terminal_failed` 计数一致。
  - 覆盖普通失败进入重试（`PENDING`）场景：确认 `listener{outcome=EXCEPTION}` 递增，但回调不触发、`terminal_failed` 不递增。

## 6. 决策状态（全部已确认）

1. **回调执行模型（已确认）**：在 Worker 收尾线程**同步调用**，框架不内置异步队列或额外线程池；是否阻塞或自行异步投递完全交由接入方实现负责。
2. **`category` / `subReason` 类型（已确认）**：在 `deferx-core` 新增公开枚举 `TerminalFailureCategory` 与 `TerminalFailureSubReason`，与内部 `WorkerDiagnostics` 枚举一一映射。
3. **成功时延指标维度（已确认）**：`deferx.task.scheduled_to_finished` 按 **`event_type`** 拆分（`event_type` 属低基数稳定标签，同时保留内部全局 `scheduledToFinishedStats` 以兼容既有测试）。
