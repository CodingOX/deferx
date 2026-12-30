# DeferX

**面向 Spring Boot 3 的事务型延迟任务调度 Starter** —— 以关系型数据库为唯一真相源，可配 Redis 近实时唤醒，无需额外部署消息中间件。

[English](./README.md) | **简体中文**

[![Maven Central](https://img.shields.io/maven-central/v/io.github.codingox/deferx-spring-boot-starter?label=Maven%20Central)](https://repo1.maven.org/maven2/io/github/codingox/deferx-spring-boot-starter/)
[![GitHub Release](https://img.shields.io/github/v/release/CodingOX/deferx)](https://github.com/CodingOX/deferx/releases/latest)
[![Java](https://img.shields.io/badge/Java-17%2B-orange)](#5-分钟快速接入)
[![Spring Boot](https://img.shields.io/badge/Spring%20Boot-3.0%20--%203.5-brightgreen)](#5-分钟快速接入)
[![License](https://img.shields.io/badge/License-MITNC--1.1-lightgrey)](LICENSE)

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/deferx-architecture-zh-dark.svg" />
    <source media="(prefers-color-scheme: light)" srcset="docs/assets/deferx-architecture-zh-light.svg" />
    <img alt="DeferX 架构总览：业务同事务落库、无中心多实例消费、可选 Redis 低延迟唤醒" src="docs/assets/deferx-architecture-zh-light.svg" width="100%" />
  </picture>
</p>

---

- **快速入门**：[5 分钟接入](#5-分钟快速接入) · [跑通订单超时关单示例（需 Docker）](examples/order-timeout-demo/README.md#前置步骤)
- **进阶配置**：[启用 Redis 并验证降级](docs/guides/operations-guide.md#3-redis-灰度降级与恢复) · [调整并发与连接池](docs/guides/operations-guide.md#2-容量与选型实测边界) · [19 项配置速查](docs/guides/usage-guide.md#3-19-项配置逐项速查)
- **[常见问题](docs/guides/faq.md)**：[`schedule` 失败会挡下单吗？](docs/guides/faq.md#schedule-失败会不会让下单失败) · [为什么会重复执行？](docs/guides/faq.md#为什么监听器可能重复执行) · [Redis 掉线怎么办？](docs/guides/faq.md#redis-掉线后任务还会执行吗) · [到期没跑怎么查？](docs/guides/faq.md#任务到期了为什么还没执行) · [最终失败怎么补偿？](docs/guides/faq.md#最终失败后怎么补偿)

> [!NOTE]
> 核心能力已在 MySQL 5.7/8.0、PostgreSQL 15 与单机 Redis 6.2 完成验收。完整实测范围与 `NOT VERIFIED` 边界见 [V1 验收报告](docs/reviews/2026-12-25-issue16-v1-acceptance.md)。

---

## 核心特性

- **与业务同事务，意图不丢**：`schedule()` 直接加入当前本地数据库事务——业务写入与延迟任务同提交、同回滚。
- **强类型事件与仅活跃态去重**：
  - 用 `@DeferXType` 声明稳定事件类型名（禁止用 Java 全限定类名作持久化路由键），同一应用内通过 `@DeferXListener` 绑定监听方法。
  - 标记 `@DeferXKey` 后，同一「事件类型 + 业务标识」至多存在**一条活跃任务**；任务进入终态（成功 / 取消 / 最终失败）后标识自动释放，可再次创建。
- **双库一致契约，无中心调度**：
  - 基于 MySQL 与 PostgreSQL 的共同能力构建单表 `deferx_task`。
  - 不引入 Leader、`SKIP LOCKED` 或额外待执行队列；应用所有实例平等参与领取、续租与过期恢复。
- **有界重试与执行租约保护**：
  - 支持全局与监听级重试策略（`maxAttempts` 在创建时固定，退避时间由执行副本计算）。
  - 显式抛出 `NonRetryableDeferXException` 立即进入最终失败，不再重试。
  - 优雅关停期间持续续租，不提前释放已领取任务的执行权。
- **推荐 Redis 低延迟唤醒**（纯 DB 也能跑）：
  - 应用里已有 Redis 时建议打开 `deferx.redis.enabled=true`：到期近实时唤醒，扫描间隔从 1s 放宽到 10s。没有 Redis、或 Redis 掉线：自动退回 DB 扫描，任务照样执行。Redis 只传唤醒信号，不承载载荷与可靠性。
  - 已验证 Lettuce 与 Redisson（检测到 `RedissonConnectionFactory` 时自动切换至原生 `RTopic` 订阅，对接入方透明且无需新增依赖或配置）。
  - `0.2.0` 起支持 [ADR-0021](docs/adr/0021-redis-isolation-and-native-accelerator-spi.md) 三档加速：原生 `DeferXRedisAcceleratorFactory`（可不引入 Spring Data Redis，见 [redisun 示范](examples/redisun-accelerator-demo/)）、独立连接 `DeferXRedisConnectionProvider`（`shared` / `managed`），以及默认 `RedisConnectionFactory`。
- **可选指标桥接与最终失败通知 SPI**：
  - 容器中存在 Micrometer `MeterRegistry` 时自动导出低基数指标（`deferx.worker.*`、`deferx.task.*`）。
  - 注册 `DeferXTerminalFailureNotifier` 即可在 DB 提交最终失败（`status=4`）后收到脱敏回调。

---

## 适用场景与边界

### 适合什么 / 不做什么

**适合场景**：订单超时关单、延迟回调与通知重试、定时核销与状态复核——这类与业务写入同事务、需多实例高可用且可幂等重试的短时延迟任务。

**明确不做**：

- **不自动建表**：Starter 不托管 DDL 迁移，接入方需按自身变更流程执行权威建表脚本。
- **不跨应用共享队列 / 不作通用 MQ**：同一事件的创建与消费必须位于同一应用（可跨该应用的多个实例执行）。
- **不是高吞吐队列**：创建任务会在业务库多写一行，领取依赖行锁、无 `SKIP LOCKED`。不适合替代专用 MQ/流处理，也不适合把同秒万级以上洪峰当常规负载。实测数字与劝退边界见[容量与选型](docs/guides/operations-guide.md#2-容量与选型实测边界)。
- **不提供物理死信队列或一键重放**：最终失败保留在 `deferx_task`（`status=4`），支持 `failed-retention=never` 永久保留；告警路由与业务补偿由业务方负责。
- **不承诺失败通知必达**：`DeferXTerminalFailureNotifier` 是同步调用的 at-most-once 尽力通知；精确账本始终以 DB `status=4` 为准。
- **不支持 Cron 表达式或精确毫秒级 SLA**：面向延迟调度场景，实际时延受扫描周期、数据库负载与连接池余量影响。

### 可靠性分界（意图不丢）

延迟任务行是与业务写入同生共死的**意图**，不是事务提交后再投递的消息。`schedule()` 加入同一本地事务：意图没落库，业务行也不该单独成功。Worker 与 Redis 属于提交之后的外系统——可以慢、可以失败重试，但绝不会撤掉已提交的业务数据。

| 发生了什么 | 已提交的业务会被回滚吗 |
| --- | --- |
| DB 连接 / 锁 / 事件序列化失败 | **会**（创建期抛异常，外层事务整体回滚） |
| 同键已有活跃任务 | **不会**（返回 `ScheduleResult.AlreadyExists`，不污染外层事务） |
| Redis 索引同步失败 | **不会**（DB 已提交，由 DB 扫描自动兜底） |
| Worker 领取或监听执行失败 | **不会**（仅重试或标记该任务为最终失败） |

分支细则见 [FAQ：`schedule()` 失败会不会让下单失败](docs/guides/faq.md#schedule-失败会不会让下单失败)。

### 责任边界

DeferX 负责限制并发、在租约过期后拒绝旧执行者回写任务结果，并提供运行指标与失败诊断；但**无法撤销已经发出的外部业务请求**。接入方必须为外部调用设置超时，并基于 DB 最新状态保证监听幂等。详见[使用手册 §6](docs/guides/usage-guide.md#6-失败重试同步通知外移与丢弃语义)。

---

## 5 分钟快速接入

**环境基线**：Java 17+、Spring Boot `3.0.x`～`3.5.x`、**MySQL 5.7+（InnoDB）**或 **PostgreSQL 15+**（最低支持版本；V1 已在 MySQL 5.7/8.0 与 PostgreSQL 15 完成实库验收）。

### 1. 添加依赖

```xml
<dependency>
    <groupId>io.github.codingox</groupId>
    <artifactId>deferx-spring-boot-starter</artifactId>
    <version>0.2.0</version>
</dependency>
```

> Starter **不会**强制传递引入 `spring-jdbc`、`spring-data-redis`、`redisson` 或 `micrometer-core`。请由业务侧提供数据源与事务管理器（例如 `spring-boot-starter-jdbc`）；仅在启用 Redis 加速或导出指标时按需添加对应依赖。

### 2. 初始化数据库表

从仓库获取对应方言建表脚本并纳入业务迁移流程（**严禁改动索引与唯一约束语义**）：

- MySQL：[docs/sql/deferx-mysql.sql](docs/sql/deferx-mysql.sql)
- PostgreSQL：[docs/sql/deferx-postgresql.sql](docs/sql/deferx-postgresql.sql)
- 表结构与清理契约说明：[docs/sql/2026-12-23-deferx-schema.md](docs/sql/2026-12-23-deferx-schema.md)

### 3. 定义强类型延迟事件

```java
import io.github.codingox.deferx.DeferXKey;
import io.github.codingox.deferx.DeferXType;

@DeferXType("order.timeout.close")
public record OrderTimeoutEvent(
        @DeferXKey String orderNo
) {
}
```

### 4. 在同事务中安排任务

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
        // 1. 写入业务订单（与 DeferX 共用同一 DataSource 与事务管理器）
        ScheduleResult result = deferXScheduler.schedule(
                new OrderTimeoutEvent(orderNo),
                Duration.ofMinutes(30)
        );
        if (result instanceof ScheduleResult.Created created) {
            // 事务提交后生效；created.taskId() 仅在提交成功后有效
        } else if (result instanceof ScheduleResult.AlreadyExists) {
            // 同事件类型 + 同业务标识已有活跃任务：不覆盖原任务，也不破坏外层事务
        }
    }
}
```

> **时间口径**：相对延迟 `Duration` 从调用时读到的数据库时间起算；指定绝对时刻请传 UTC 时间线的 `java.time.Instant`（前端本地墙钟须先转为 `Instant`，切勿直接与 MySQL 会话时区或 `TIMESTAMP` 字段混比）。详见[使用手册 · 时间口径](docs/guides/usage-guide.md#11-时间口径)。

### 5. 编写幂等监听（复核 DB 最新状态）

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
        // 提示：reschedule() 只更新执行时间、不改写已持久化的事件载荷，
        // 监听内务必查询数据库最新业务状态并做条件更新（可用 context.taskId() 作跨重试幂等键）。
        // 不可重试的业务终态异常可抛出 NonRetryableDeferXException 立即终止。
    }
}
```

跑通以上 5 步即可纯 DB 工作。应用里**已有 Redis** 时，建议接着打开低延迟唤醒：

```yaml
deferx:
  redis:
    enabled: true
```

Redis 只传唤醒信号，不承载载荷；掉线自动退回 DB 扫描。验证降级见[运维手册 · Redis 灰度降级](docs/guides/operations-guide.md#3-redis-灰度降级与恢复)。

### 6. 可选：Micrometer 指标与最终失败回调

- **Micrometer**：类路径存在 `MeterRegistry` 且容器中有对应 Bean 时自动装配，导出 `deferx.worker.*` 与 `deferx.task.*` 低基数指标（不含 `taskId` / `businessKey` / `payload`）。
- **最终失败回调**：注册 `DeferXTerminalFailureNotifier` Bean 即可在 DB 提交 `status=4` 后收到脱敏事件 `DeferXTerminalFailureEvent`。回调在 Worker 收尾线程**同步触发**，请务必将外部 IO 投递至有界异步线程池，避免阻塞执行槽释放：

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
            // at-most-once 尽力通知：仅使用脱敏字段（taskId / eventType / category / subReason / lastError）
        });
    }
}
```

完整可运行示例：[Java 订单超时示范](examples/order-timeout-demo/) · [Kotlin 双库兼容示范](examples/kotlin-demo/README.md) · [redisun 原生加速示范](examples/redisun-accelerator-demo/README.md)

---

## 配置概览（V1 固定 19 项）

省略全部配置即可按默认值直接运行（纯 DB、启用 Worker 与自动清理）；编译期已生成 `META-INF/spring-configuration-metadata.json` 支持 IDE 自动补全。完整语义与多副本约束见 [V1 配置清单](docs/reviews/2026-12-23-v1-configuration.md)。

| 分组 | 配置键 | 默认值 | 说明 |
| --- | --- | --- | --- |
| 全局 | `deferx.enabled` | `true` | 全局开关；关闭后零探测 DB，调用 `DeferXScheduler` 抛禁用异常 |
| Redis | `deferx.redis.enabled` | `false` | 有 Redis 时建议开启低延迟唤醒；默认关闭，纯 DB 可跑 |
| Redis | `deferx.redis.prefix` | 自动解析 | 隔离前缀（如 `deferx:prod:order-service`）；无可靠来源时启动失败 |
| Worker | `deferx.worker.enabled` | `true` | 本实例是否参与领取、执行与过期租约恢复 |
| Worker | `deferx.worker.concurrency` | `4` | 单实例并发执行槽（`>= 1`） |
| Worker | `deferx.worker.scan-interval` | `1s` / `10s` | DB 到期扫描间隔（纯 DB 或 Redis 离线 `1s`，Redis 正常 `10s`） |
| Worker | `deferx.worker.recovery-interval` | `5s` | 过期租约恢复检查间隔 |
| Worker | `deferx.worker.shutdown-timeout` | `20s` | 优雅关停等待时长（停机期间持续续租） |
| 执行 | `deferx.execution.lease-duration` | `30s` | 单次领取租约时长 |
| 执行 | `deferx.execution.renew-interval` | `10s` | 执行期续租间隔 |
| 执行 | `deferx.execution.max-duration` | `5m` | 单次领取最大续租期限（不得小于 `lease-duration`） |
| 重试 | `deferx.retry.max-attempts` | `5` | 默认最大领取次数（含首次领取） |
| 重试 | `deferx.retry.initial-backoff` | `10s` | 默认初始重试退避时长 |
| 重试 | `deferx.retry.max-backoff` | `1m` | 默认最大重试退避时长 |
| 清理 | `deferx.cleanup.enabled` | `true` | 本实例是否自动分批清理终态历史 |
| 清理 | `deferx.cleanup.interval` | `1h` | 每轮清理结束后的等待间隔 |
| 清理 | `deferx.cleanup.success-retention` | `30d` | 成功终态保留期 |
| 清理 | `deferx.cleanup.cancelled-retention` | `30d` | 取消终态保留期 |
| 清理 | `deferx.cleanup.failed-retention` | `30d` | 最终失败保留期，支持时长文本或 `never`（永久保留） |

---

## Agent Skill：接入、排障与审查

入口：[DeferX Integration Skill](skills/deferx-integration/SKILL.md)。

请把**整个** `skills/deferx-integration/` 目录复制到目标工程的 Agent Skills 路径（不要只复制 `SKILL.md`）。该目录自包含接入步骤、避坑指南、排障手册、19 项配置、公开 API 与双库权威 DDL，业务仓无需再挂本仓库的 `docs/`。请勿将数据库连接串、凭据或真实业务载荷传入对话。

常用指令示例：
- **接入**：「用 `deferx-integration` 为 Kotlin / PostgreSQL 生成纯 DB 的接入脚手架，业务写入与任务创建共用事务。」（也可指定 Java 或 MySQL）
- **排障**：「用 `deferx-integration` 排查启动失败 / 到期不执行 / `AlreadyExists` / 重复投递。」
- **审查**：「用 `deferx-integration` 只读审查这次 DeferX 接入改动，逐项给出七条护栏的结论、证据和上线阻断项。」

---

## 模块结构与本地构建

### 模块划分

- `deferx-core/`：15 个公开契约（V1 原 11 个 + ADR-0019 新增 4 个最终失败通知 SPI），零 Spring / Micrometer / Redis / Kotlin 运行时依赖。
- `deferx-spring-boot-autoconfigure/`：自动装配、19 项配置与元数据、Worker 调度引擎、MySQL/PostgreSQL JDBC 方言、可选 Redis Lua 索引与 ADR-0021 SPI、终态清理及 Micrometer 指标桥接。
- `deferx-spring-boot-starter/`：依赖聚合模块，不传递引入任何可选依赖。
- `examples/order-timeout-demo/`：独立 Java 订单超时关单示范工程（不参与根 `pom.xml` 构建）。
- `examples/kotlin-demo/`：独立 Kotlin 双库兼容示范工程（不参与根 `pom.xml` 构建）。
- `examples/redisun-accelerator-demo/`：独立 ADR-0021 Tier 1 `redisun` 原生加速示范（不参与根 `pom.xml` 构建，不进 autoconfigure 测试依赖）。

### 本地构建与验证

核心模块统一使用 JDK 17 编译（`maven.compiler.release=17`）：

```bash
# 编译并运行全仓 L1 快测与架构/配置元数据护栏（默认排除 container 标签）
JAVA_HOME=$(/usr/libexec/java_home -v 17.0.15) mvn -B clean test

# 本地安装至 ~/.m2 供业务工程或示范工程试用
JAVA_HOME=$(/usr/libexec/java_home -v 17.0.15) mvn -B clean install

# 核验 Starter 聚合依赖树（确认无可选或禁用传递依赖）
JAVA_HOME=$(/usr/libexec/java_home -v 17.0.15) mvn -B dependency:tree -pl deferx-spring-boot-starter -am

# 定向运行双库基础探针（需本机 Docker，直接加载 docs/sql/ 权威 DDL）
JAVA_HOME=$(/usr/libexec/java_home -v 17.0.15) mvn test -Pcontainer-test -pl deferx-spring-boot-autoconfigure -am -Dsurefire.failIfNoSpecifiedTests=false -Dtest=MySqlBaselineProbeContainerTest
JAVA_HOME=$(/usr/libexec/java_home -v 17.0.15) mvn test -Pcontainer-test -pl deferx-spring-boot-autoconfigure -am -Dsurefire.failIfNoSpecifiedTests=false -Dtest=PostgresBaselineProbeContainerTest
```

---

## 文档导航

**使用与运维**
- [常见问题](docs/guides/faq.md) — 启动失败、`schedule` 与下单是否同回滚、活跃去重、监听幂等、Redis 掉线、到期积压与最终失败补偿
- [使用手册](docs/guides/usage-guide.md) — 5 分钟接入、事务与活跃去重、19 项配置速查、改期/取消、DB 最新状态幂等复核、最终失败通知外移与丢弃语义、C1 字段/键演进红线、公开签名
- [运维排障手册](docs/guides/operations-guide.md) — 建表权限、容量/洪峰/Redis/HikariCP/cleanup 调优、Redis 灰度降级、`status=4` 人工复核与补偿、积压应急、启动快失败排查
- [观测资产包](docs/guides/observability/README.md) — 可选 Micrometer 指标语义、Prometheus 告警规则、Grafana 面板、[MySQL](docs/guides/observability/mysql-readonly-queries.sql) / [PostgreSQL](docs/guides/observability/postgresql-readonly-queries.sql) 只读运维 SQL

**接入与契约**
- [GLOSSARY.md](GLOSSARY.md) — 领域术语表与统一语言
- [Java API 契约](docs/reviews/2026-12-23-java-api.md) — `DeferXScheduler`、结果类型与禁用语义
- [V1 配置清单](docs/reviews/2026-12-23-v1-configuration.md) — 19 项配置、默认值与多副本约束
- [双库 DDL 说明](docs/sql/2026-12-23-deferx-schema.md) · [MySQL](docs/sql/deferx-mysql.sql) · [PostgreSQL](docs/sql/deferx-postgresql.sql)
- [首个应用接入清单](docs/reviews/2026-12-23-first-app-checklist.md) · [失败处置与补偿](docs/reviews/2026-12-23-v1-failure-operations.md)

**架构与规格**
- [ADR 决策目录](docs/adr/) — 重点：[业务标识与重试演进 (ADR-0018)](docs/adr/0018-event-key-and-retry-evolution.md)、[指标桥接与失败通知回调 (ADR-0019)](docs/adr/0019-observability-bridge-and-failure-notifier.md)、[Redis 隔离与原生加速 SPI (ADR-0021)](docs/adr/0021-redis-isolation-and-native-accelerator-spi.md)
- [V1 整体规格](docs/specs/2026-12-23-deferx-v1.md) · [Worker 实现与验收规格](docs/specs/2026-12-23-deferx-v1-worker.md)
- [V1 技术设计总览（叙事）](docs/2026-12-22-v1-design.md)

**验收与变更**
- [V1 整体验收报告 (#16)](docs/reviews/2026-12-25-issue16-v1-acceptance.md) — 全轮次实测矩阵与 `NOT VERIFIED` 边界
- [Redis 故障核验记录](docs/reviews/2026-12-24-redis-failure-verification.md) · [评审与核验记录目录](docs/reviews/)
- [CHANGELOG.md](CHANGELOG.md)

---

## 许可证

DeferX 当前版本采用 [MIT + No Capture License（MITNC-1.1）](LICENSE)，标识为 `LicenseRef-MITNC-1.1`，版权署名为 `Copyright (c) 2026 CodingOX`。这是源码可用（source-available）许可证，不是 OSI 认可的开源许可证。

此前已按 [Apache-2.0](https://github.com/CodingOX/deferx/blob/ad8e0473b21693d1bce123322e4b2885e2dc8ab8/LICENSE) 公开的修订，仍可依据当时的许可条款使用。
