# DeferX

**Transactional delayed task scheduling for Spring Boot 3** — your relational database is the single source of truth, Redis is recommended for near-real-time wake-up when you already run it, and no extra message broker is required.

**English** | [简体中文](README.zh-CN.md)

[![Maven Central](https://img.shields.io/maven-central/v/io.github.codingox/deferx-spring-boot-starter?label=Maven%20Central)](https://repo1.maven.org/maven2/io/github/codingox/deferx-spring-boot-starter/)
[![GitHub Release](https://img.shields.io/github/v/release/CodingOX/deferx)](https://github.com/CodingOX/deferx/releases/latest)
[![Java](https://img.shields.io/badge/Java-17%2B-orange)](#5-minute-quick-start)
[![Spring Boot](https://img.shields.io/badge/Spring%20Boot-3.0%20--%203.5-brightgreen)](#5-minute-quick-start)
[![License](https://img.shields.io/badge/License-MITNC--1.1-lightgrey)](LICENSE)

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/deferx-architecture-dark.svg" />
    <source media="(prefers-color-scheme: light)" srcset="docs/assets/deferx-architecture-light.svg" />
    <img alt="DeferX Architecture: Same-Transaction DB Source of Truth, Leaderless In-App Workers, Optional Redis Wake-Up" src="docs/assets/deferx-architecture-light.svg" width="100%" />
  </picture>
</p>

---

- **Quick Start**: [5-Minute Setup](#5-minute-quick-start) · [Run Order Timeout Demo (Docker)](examples/order-timeout-demo/README.md#前置步骤)
- **Advanced Configuration**: [Enable Redis & Verify Fallback](docs/guides/operations-guide.md#3-redis-灰度降级与恢复) · [Capacity & Pool Tuning](docs/guides/operations-guide.md#2-容量与选型实测边界) · [19 Properties Reference](docs/guides/usage-guide.md#3-19-项配置逐项速查)
- **[FAQ](docs/guides/faq.md)**: [Does `schedule()` block checkout?](docs/guides/faq.md#schedule-失败会不会让下单失败) · [Why duplicate execution?](docs/guides/faq.md#为什么监听器可能重复执行) · [What if Redis goes down?](docs/guides/faq.md#redis-掉线后任务还会执行吗) · [Why didn't a due task run?](docs/guides/faq.md#任务到期了为什么还没执行) · [How to compensate terminal failures?](docs/guides/faq.md#最终失败后怎么补偿)

> [!NOTE]
> Core behavior is verified on MySQL 5.7/8.0, PostgreSQL 15, and standalone Redis 6.2. See the [V1 Acceptance Report](docs/reviews/2026-12-25-issue16-v1-acceptance.md) for the exact test matrix and disclosed `NOT VERIFIED` boundaries.
> Deep-dive guides, ADRs, and review records under `docs/` are currently written in Chinese.

---

## Key Features

- **Transactional by Design**: Schedule delayed tasks inside the same local database transaction as your business write — commit together or roll back together.
- **Strongly Typed Events & Active-Only Deduplication**:
  - Bind events with explicit, stable `@DeferXType` names (never Java fully qualified class names) and handle them in-app via `@DeferXListener`.
  - Mark a field with `@DeferXKey` to allow **at most one active task** per `(eventType, businessKey)`. Once the task reaches a terminal state (succeeded, cancelled, or terminally failed), the key is automatically released for future tasks.
- **Leaderless Multi-Instance Scheduling on Plain SQL**:
  - Single table (`deferx_task`) with a consistent contract across MySQL and PostgreSQL.
  - No leader election, no `SKIP LOCKED`, and no separate pending queue — every app instance participates equally in claiming, lease renewal, and expired-lease recovery.
- **Bounded Retries & Lease Fencing**:
  - Global and listener-level retry policies (`maxAttempts` is fixed at creation; backoff is computed by the executing instance).
  - Throw `NonRetryableDeferXException` to terminate immediately without further retries.
  - Graceful shutdown keeps renewing leases for in-flight tasks instead of releasing ownership prematurely.
- **Recommended Redis Low-Latency Wake-Up** (pure DB still works):
  - If the app already has Redis, turn on `deferx.redis.enabled=true` for near-real-time due wake-up and a wider scan interval (`1s` → `10s`). Without Redis — or if Redis goes down — DeferX falls back to DB polling and tasks still run. Redis carries wake-up signals only, never payload or durability.
  - Verified with Lettuce and Redisson (auto-switches wake-up subscription to native `RTopic` when `RedissonConnectionFactory` is detected, with no extra config).
  - Since `0.2.0`, supports [ADR-0021](docs/adr/0021-redis-isolation-and-native-accelerator-spi.md) 3-tier acceleration: custom `DeferXRedisAcceleratorFactory` (no Spring Data Redis required; see [redisun demo](examples/redisun-accelerator-demo/)), dedicated `DeferXRedisConnectionProvider` (`shared` / `managed`), or default `RedisConnectionFactory`.
- **Optional Metrics & Terminal Failure SPI**:
  - Auto-bridges low-cardinality Micrometer metrics (`deferx.worker.*`, `deferx.task.*`) whenever a `MeterRegistry` bean is present.
  - Register a `DeferXTerminalFailureNotifier` bean to receive sanitized callbacks after a terminal failure (`status=4`) commits to the database.

---

## When to Use & Boundaries

### Best Fit vs. Non-Goals

**Good fit**: Short-lived, idempotent delayed tasks coupled to a business transaction within the same service — such as order timeout cancellation, delayed webhook/notification retries, and scheduled state reconciliation across multiple app replicas.

**Explicitly NOT built for**:

- **No auto-DDL**: The starter never creates or migrates tables; run the authoritative SQL scripts through your own migration pipeline.
- **Not a cross-application MQ**: Tasks are produced and consumed within the same application (across any of its replicas).
- **Not a high-throughput queue**: Scheduling writes one extra row in your business DB, and claiming uses row locks without `SKIP LOCKED`. Do not use it to replace a dedicated MQ/stream processor or handle routine 10k+/sec bursts. See [Capacity & Sizing Boundaries](docs/guides/operations-guide.md#2-容量与选型实测边界).
- **No physical DLQ or one-click replay**: Terminal failures stay in `deferx_task` (`status=4`, optionally retained forever via `failed-retention=never`). Alert routing and business compensation remain the application's responsibility.
- **Best-effort failure notifications**: `DeferXTerminalFailureNotifier` is a synchronous, at-most-once callback; the authoritative ledger is DB `status=4`.
- **No Cron or strict millisecond SLA**: Designed for delayed execution; actual latency depends on scan interval, database load, and connection pool headroom.

### Transactional Reliability ("Intent Never Lost")

A delayed task row represents a business **intent** that lives or dies with your business write — not a post-commit message. `schedule()` joins your active local transaction so the business row cannot succeed if the intent fails to persist. Workers and Redis act strictly *after* commit: they can lag or fail without ever rolling back committed business data.

| What Happens | Rolls Back Your Business Transaction? |
| --- | --- |
| DB connection, lock, or event serialization failure | **Yes** — creation throws, rolling back the outer transaction |
| Active task already exists for the same key | **No** — returns `ScheduleResult.AlreadyExists` cleanly |
| Redis wake-up index sync fails | **No** — DB is already committed; DB scan picks it up |
| Worker claim or listener execution fails later | **No** — only that task is retried or marked terminally failed |

See [FAQ: Does `schedule()` failure roll back order creation?](docs/guides/faq.md#schedule-失败会不会让下单失败) for full edge cases.

### Responsibility Boundary

DeferX bounds worker concurrency, fences stale executions by rejecting write-back after lease expiry, and surfaces metrics and failure diagnostics. However, **it cannot undo external side effects already dispatched by a slow listener**. Applications must set timeouts on outbound calls and make listeners idempotent against the latest database state. See [Usage Guide §6](docs/guides/usage-guide.md#6-失败重试同步通知外移与丢弃语义).

---

## 5-Minute Quick Start

**Requirements**: Java 17+, Spring Boot `3.0.x`–`3.5.x`, and **MySQL 5.7+ (InnoDB)** or **PostgreSQL 15+** *(minimum supported versions; V1 acceptance verified on MySQL 5.7/8.0 and PostgreSQL 15)*.

### 1. Add the Starter Dependency

```xml
<dependency>
    <groupId>io.github.codingox</groupId>
    <artifactId>deferx-spring-boot-starter</artifactId>
    <version>0.2.0</version>
</dependency>
```

> The starter does **not** pull in `spring-jdbc`, `spring-data-redis`, `redisson`, or `micrometer-core` transitively. Provide your own `DataSource` and transaction manager (e.g. `spring-boot-starter-jdbc`), and only add Redis or Micrometer dependencies if you enable those features.

### 2. Initialize the Database Table

Apply the authoritative DDL script via your migration tool (do **not** alter index or unique constraint semantics):

- MySQL: [docs/sql/deferx-mysql.sql](docs/sql/deferx-mysql.sql)
- PostgreSQL: [docs/sql/deferx-postgresql.sql](docs/sql/deferx-postgresql.sql)
- Schema & cleanup contract: [docs/sql/2026-12-23-deferx-schema.md](docs/sql/2026-12-23-deferx-schema.md)

### 3. Define a Strongly Typed Event

```java
import io.github.codingox.deferx.DeferXKey;
import io.github.codingox.deferx.DeferXType;

@DeferXType("order.timeout.close")
public record OrderTimeoutEvent(
        @DeferXKey String orderNo
) {
}
```

### 4. Schedule Inside Your Business Transaction

```java
import io.github.codingox.deferx.DeferXScheduler;
import io.github.codingox.deferx.ScheduleResult;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Duration;

@Service
public class OrderService {

    private final DeferXScheduler deferXScheduler;

    public OrderService(DeferXScheduler deferXScheduler) {
        this.deferXScheduler = deferXScheduler;
    }

    @Transactional
    public void createOrder(String orderNo) {
        // 1. Persist your business entity (sharing the same DataSource & TransactionManager)
        ScheduleResult result = deferXScheduler.schedule(
                new OrderTimeoutEvent(orderNo),
                Duration.ofMinutes(30)
        );
        if (result instanceof ScheduleResult.Created created) {
            // Takes effect on commit; created.taskId() is only valid after the transaction commits
        } else if (result instanceof ScheduleResult.AlreadyExists) {
            // An active task with the same (eventType, businessKey) already exists;
            // original task is preserved and the outer transaction stays healthy
        }
    }
}
```

> **Time semantics**: Relative `Duration` delays are anchored to the database clock at schedule time. For an absolute execution time, pass a UTC `java.time.Instant` (convert local wall-clock input first; do not compare directly against MySQL session time zones or `TIMESTAMP` columns). Details: [Usage Guide · Time Semantics](docs/guides/usage-guide.md#11-时间口径).

### 5. Implement an Idempotent Listener

```java
import io.github.codingox.deferx.DeferXContext;
import io.github.codingox.deferx.DeferXListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

@Component
public class OrderTimeoutListener {

    @DeferXListener(maxAttempts = 5, initialBackoff = "10s", maxBackoff = "1m")
    @Transactional
    public void onOrderTimeout(OrderTimeoutEvent event, DeferXContext context) {
        // Always re-read the latest business state from the DB and use conditional updates
        // (reschedule() updates executeAt without rewriting the stored event payload).
        // Use context.taskId() as a stable idempotency key across retries.
        // Throw NonRetryableDeferXException to terminate immediately on non-retryable errors.
    }
}
```

The five steps above are enough to run on pure DB. If the app **already has Redis**, turn on low-latency wake-up next:

```yaml
deferx:
  redis:
    enabled: true
```

Redis carries wake-up signals only — never payload. If Redis is down, DeferX falls back to DB polling. See [Operations Guide · Redis fallback](docs/guides/operations-guide.md#3-redis-灰度降级与恢复).

### 6. Optional: Micrometer Metrics & Terminal Failure Callback

- **Micrometer**: Auto-enabled when `MeterRegistry` is on the classpath and registered as a bean. Exports low-cardinality `deferx.worker.*` and `deferx.task.*` metrics (never tags `taskId`, `businessKey`, or payload).
- **Terminal Failure Callback**: Register a `DeferXTerminalFailureNotifier` bean to receive a sanitized `DeferXTerminalFailureEvent` after DB `status=4` commits. Because it is invoked **synchronously** on the worker completion thread, offload any external I/O to a bounded async executor so worker slots are not blocked:

```java
import io.github.codingox.deferx.DeferXTerminalFailureNotifier;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.concurrent.Executor;

@Configuration
public class DeferXNotifierConfig {

    @Bean
    public DeferXTerminalFailureNotifier deferXTerminalFailureNotifier(Executor alertExecutor) {
        return event -> alertExecutor.execute(() -> {
            // At-most-once best-effort notification using sanitized fields only:
            // taskId, eventType, category, subReason, lastError
        });
    }
}
```

Runnable example projects: [Java Order Timeout Demo](examples/order-timeout-demo/) · [Kotlin Dual-DB Demo](examples/kotlin-demo/README.md) · [redisun Native Accelerator Demo](examples/redisun-accelerator-demo/README.md)

---

## Configuration Overview (19 V1 Properties)

DeferX runs out of the box with zero configuration (pure DB mode, worker and cleanup enabled). IDE autocomplete is provided via `META-INF/spring-configuration-metadata.json`. Full semantics: [V1 Configuration Reference](docs/reviews/2026-12-23-v1-configuration.md).

| Group | Property | Default | Description |
| --- | --- | --- | --- |
| Global | `deferx.enabled` | `true` | Master switch; when `false`, skips all DB probes and `DeferXScheduler` throws a disabled exception |
| Redis | `deferx.redis.enabled` | `false` | Recommended when Redis is already available; default off so pure DB still runs |
| Redis | `deferx.redis.prefix` | Auto-resolved | Isolation prefix (e.g. `deferx:prod:order-service`); fails fast at startup if unresolved |
| Worker | `deferx.worker.enabled` | `true` | Whether this instance claims tasks, runs listeners, and recovers expired leases |
| Worker | `deferx.worker.concurrency` | `4` | Max concurrent execution slots per instance (`>= 1`) |
| Worker | `deferx.worker.scan-interval` | `1s` / `10s` | DB due-task scan interval (`1s` in pure DB / Redis outage; `10s` when Redis is healthy) |
| Worker | `deferx.worker.recovery-interval` | `5s` | Interval for scanning and recovering expired execution leases |
| Worker | `deferx.worker.shutdown-timeout` | `20s` | Graceful shutdown wait window (leases keep renewing during shutdown) |
| Execution | `deferx.execution.lease-duration` | `30s` | Lease duration per claim |
| Execution | `deferx.execution.renew-interval` | `10s` | Heartbeat interval to extend an active lease |
| Execution | `deferx.execution.max-duration` | `5m` | Hard cap on lease renewals per claim (must be `>= lease-duration`) |
| Retry | `deferx.retry.max-attempts` | `5` | Default max claim attempts (including the first claim) |
| Retry | `deferx.retry.initial-backoff` | `10s` | Default initial retry backoff |
| Retry | `deferx.retry.max-backoff` | `1m` | Default maximum retry backoff |
| Cleanup | `deferx.cleanup.enabled` | `true` | Whether this instance batch-deletes expired terminal history |
| Cleanup | `deferx.cleanup.interval` | `1h` | Wait interval after each cleanup pass |
| Cleanup | `deferx.cleanup.success-retention` | `30d` | Retention window for succeeded tasks |
| Cleanup | `deferx.cleanup.cancelled-retention` | `30d` | Retention window for cancelled tasks |
| Cleanup | `deferx.cleanup.failed-retention` | `30d` | Retention window for terminal failures (duration or `never` to retain indefinitely) |

---

## Agent Skill (Integration, Troubleshooting & Review)

Entry point: [DeferX Integration Skill](skills/deferx-integration/SKILL.md).

Copy the **entire** `skills/deferx-integration/` directory into your target repository's Agent Skills path (do not copy `SKILL.md` alone). It is a self-contained bundle with setup steps, pitfalls, troubleshooting playbooks, all 19 properties, public APIs, and authoritative MySQL/PostgreSQL DDL — no external link to this repo's `docs/` is needed. Never paste credentials, connection strings, or real production payloads into agent chats.

Example prompts:
- **Integrate**: *"Use `deferx-integration` to scaffold a pure-DB DeferX setup for Kotlin + PostgreSQL sharing the business transaction."* (or Java / MySQL)
- **Troubleshoot**: *"Use `deferx-integration` to diagnose startup failure / due tasks not running / `AlreadyExists` / duplicate delivery."*
- **Review**: *"Use `deferx-integration` to do a read-only review of this DeferX integration PR against all seven guardrails, listing conclusions, evidence, and release blockers."*

---

## Project Structure & Local Build

### Modules

- `deferx-core/` — 15 public contracts (11 original V1 + 4 ADR-0019 terminal failure notifier SPI); zero Spring, Micrometer, Redis, or Kotlin runtime dependencies.
- `deferx-spring-boot-autoconfigure/` — Auto-configuration, 19 properties + metadata, worker engine, MySQL/PostgreSQL JDBC dialects, optional Redis Lua index & ADR-0021 SPI, terminal cleanup, and Micrometer bridge.
- `deferx-spring-boot-starter/` — Dependency aggregator with no transitive optional dependencies.
- `examples/order-timeout-demo/` — Standalone Java order-timeout demo (outside root reactor).
- `examples/kotlin-demo/` — Standalone Kotlin dual-DB demo (outside root reactor).
- `examples/redisun-accelerator-demo/` — Standalone ADR-0021 Tier 1 native `redisun` accelerator demo (outside root reactor).

### Build & Verify Locally

To build DeferX from source, use Maven with JDK 17. No specific JDK patch version is required. From the repository root, run `mvn -v` and check that Maven reports `Java version: 17.x`. If it reports another version, select JDK 17 using your usual environment setup.

Compile and run the fast L1 tests and architecture/metadata checks (no Docker required):

```sh
mvn -B clean test
```

Optional:

- **Use your local build in an example or another app:** `mvn -B clean install` installs the artifacts into your local Maven repository. Skip this if you're using a published release.
- **Inspect the Starter dependency tree:** `mvn -B dependency:tree -pl deferx-spring-boot-starter -am`.

**Run the MySQL and PostgreSQL baseline probes** (requires a running Docker environment; uses the DDL in `docs/sql/`):

```sh
mvn test -Pcontainer-test -pl deferx-spring-boot-autoconfigure -am "-Dsurefire.failIfNoSpecifiedTests=false" -Dtest=MySqlBaselineProbeContainerTest
mvn test -Pcontainer-test -pl deferx-spring-boot-autoconfigure -am "-Dsurefire.failIfNoSpecifiedTests=false" -Dtest=PostgresBaselineProbeContainerTest
```

Check the Surefire output to make sure each named test class actually ran; a successful build alone can mean no tests matched.

---

## Documentation

*(Most linked deep-dive documents below are currently in Chinese.)*

**Guides & Operations**
- [FAQ](docs/guides/faq.md) — Startup failures, transaction rollback, deduplication, listener idempotency, Redis outages, backlog, and failure compensation
- [Usage Guide](docs/guides/usage-guide.md) — Setup, transactions & deduplication, 19 properties, reschedule/cancel, idempotent DB checks, async failure notifications, schema evolution guardrails, and public signatures
- [Operations Guide](docs/guides/operations-guide.md) — DDL permissions, capacity/burst/HikariCP/cleanup tuning, Redis canary fallback, `status=4` manual review & compensation, backlog response, and startup fail-fast troubleshooting
- [Observability Pack](docs/guides/observability/README.md) — Micrometer metrics, Prometheus alert rules, Grafana dashboard, and read-only SQL for [MySQL](docs/guides/observability/mysql-readonly-queries.sql) / [PostgreSQL](docs/guides/observability/postgresql-readonly-queries.sql)

**Contracts & Integration**
- [GLOSSARY.md](GLOSSARY.md) — Domain glossary and ubiquitous language
- [Java API Contract](docs/reviews/2026-12-23-java-api.md) — `DeferXScheduler`, result types, and disabled semantics
- [V1 Configuration Reference](docs/reviews/2026-12-23-v1-configuration.md) — All 19 properties, defaults, and multi-replica constraints
- [Dual-DB DDL Contract](docs/sql/2026-12-23-deferx-schema.md) · [MySQL DDL](docs/sql/deferx-mysql.sql) · [PostgreSQL DDL](docs/sql/deferx-postgresql.sql)
- [First App Integration Checklist](docs/reviews/2026-12-23-first-app-checklist.md) · [Failure Operations & Compensation](docs/reviews/2026-12-23-v1-failure-operations.md)

**Architecture & Specifications**
- [ADR Index](docs/adr/) — Highlights: [Event Key & Retry Evolution (ADR-0018)](docs/adr/0018-event-key-and-retry-evolution.md), [Metrics Bridge & Failure Notifier (ADR-0019)](docs/adr/0019-observability-bridge-and-failure-notifier.md), [Redis Isolation & Native Accelerator SPI (ADR-0021)](docs/adr/0021-redis-isolation-and-native-accelerator-spi.md)
- [V1 Overall Specification](docs/specs/2026-12-23-deferx-v1.md) · [Worker Specification](docs/specs/2026-12-23-deferx-v1-worker.md)
- [V1 Design Narrative](docs/2026-12-22-v1-design.md) *(narrative only, not a contract)*

**Verification & Releases**
- [V1 Acceptance Report (#16)](docs/reviews/2026-12-25-issue16-v1-acceptance.md) — Full verified test matrix and `NOT VERIFIED` boundaries
- [Redis Failure Verification](docs/reviews/2026-12-24-redis-failure-verification.md) · [All Reviews & Verification Records](docs/reviews/)
- [CHANGELOG.md](CHANGELOG.md)

---

## License

The current version of DeferX is licensed under the [MIT + No Capture License (MITNC-1.1)](LICENSE) (`LicenseRef-MITNC-1.1`), `Copyright (c) 2026 CodingOX`. This is a **source-available** license, not an OSI-approved open-source license.

Earlier revisions published under [Apache-2.0](https://github.com/CodingOX/deferx/blob/ad8e0473b21693d1bce123322e4b2885e2dc8ab8/LICENSE) remain usable under their original Apache-2.0 terms.
