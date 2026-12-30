# DeferX

DeferX 是一个基于 Spring Boot 3 与关系型数据库的延迟任务调度 Starter：以数据库为唯一任务真相源，在同一应用内完成任务创建与消费，支持多实例无中心调度；Redis 为可选的低延迟唤醒组件，不可用时自动退回 DB 兜底。

- **快速入门**：[5 分钟接入](#5-分钟快速接入) · [跑通订单超时关单示例（需 Docker）](examples/order-timeout-demo/README.md#前置步骤)。当前正式版 `0.2.0` 已发布到 [Maven Central](https://repo1.maven.org/maven2/io/github/codingox/deferx-spring-boot-starter/0.2.0/)（[GitHub Release](https://github.com/CodingOX/deferx/releases/tag/v0.2.0)）；`main` 源码仍为 `0.1.0-SNAPSHOT`。此前正式版为 `0.1.0`，候选版为 `0.1.0-RC1`。
- **进阶配置**：[启用 Redis 并验证降级](docs/guides/operations-guide.md#3-redis-灰度降级与恢复) · [调整并发与连接池](docs/guides/operations-guide.md#2-容量与选型实测边界) · [19 项配置速查](docs/guides/usage-guide.md#3-19-项配置逐项速查)
- **[常见问题](docs/guides/faq.md)**：[`schedule` 失败会挡下单吗？](docs/guides/faq.md#schedule-失败会不会让下单失败) · [为什么会重复执行？](docs/guides/faq.md#为什么监听器可能重复执行) · [Redis 掉线怎么办？](docs/guides/faq.md#redis-掉线后任务还会执行吗) · [到期没跑怎么查？](docs/guides/faq.md#任务到期了为什么还没执行) · [最终失败怎么补偿？](docs/guides/faq.md#最终失败后怎么补偿)

> [!NOTE]
> 核心能力已在 MySQL 5.7/8.0、PostgreSQL 15 与单机 Redis 6.2 完成验收，完整验证范围与 `NOT VERIFIED` 边界见 [V1 验收报告](docs/reviews/2026-12-25-issue16-v1-acceptance.md)。

## 核心特性

- **强类型事件与稳定路由**：通过 `@DeferXType` 声明显式事件类型名称（禁止使用 Java 全限定类名作持久化路由键），同一应用内通过 `@DeferXListener` 绑定消费方法。
- **仅对活跃任务去重**：标记 `@DeferXKey` 后，同一「事件类型 + 业务标识」至多存在一条活跃任务；进入终态（成功 / 取消 / 最终失败）后标识自动释放，可再次创建。
- **双库一致契约，无中心调度**：基于 MySQL 与 PostgreSQL 的共同能力实现（单表 `deferx_task`），不引入 Leader、`SKIP LOCKED` 或额外待执行队列；全实例平等参与领取、续租与过期恢复。
- **有界重试与租约保护**：支持全局与监听级重试策略（`maxAttempts` 创建时固定，退避按裁决副本计算）；显式抛出 `NonRetryableDeferXException` 直接进入最终失败；关停不提前释放已领取任务的执行权。
- **可选 Redis 低延迟唤醒**：默认关闭纯 DB 运行；显式启用 `deferx.redis.enabled=true` 后，Redis 仅传递唤醒信号，不承载业务载荷与可靠性语义。已验证 Lettuce 与 Redisson（检测到 `RedissonConnectionFactory` 时唤醒订阅自动走原生 `RTopic`，对接入方透明且不新增依赖/配置）。`0.2.0` 起另支持 [ADR-0021](docs/adr/0021-redis-isolation-and-native-accelerator-spi.md) 三档加速（原生 Accelerator / 独立连接 Provider / 默认工厂）；无 Spring Data Redis 的示范见 [redisun](examples/redisun-accelerator-demo/)。
- **可选观测桥接与最终失败通知 SPI**：存在 Micrometer `MeterRegistry` 时自动桥接低基数指标；支持注册 `DeferXTerminalFailureNotifier` 获取终态提交后的脱敏回调。

## 适用场景与边界（不做什么）

**责任边界**：DeferX 负责限制并发、校验执行权并提供运行指标和失败诊断。租约过期后，DeferX 能拒绝旧执行者回写任务结果，但不能撤销已经发出的业务请求。接入方需为外部调用设置超时，并保证重复执行不会产生重复副作用。详见[使用手册 §6](docs/guides/usage-guide.md#6-失败重试同步通知外移与丢弃语义)。

**适合**：订单超时关单、延迟通知/重试回调、定时核销/状态复核等与业务写入同事务、需多实例高可用且可幂等重试的短时延迟任务。

**可靠性分界（意图不丢）**：延迟任务行是和业务写入同生共死的意图，不是提交后再投的消息。`schedule()` 加入同一本地事务：意图没写上，业务行也不该单独成功。Worker 与 Redis 是提交之后的外系统——可以慢、可以重试，不能把已提交的业务撤掉。

| 发生了什么 | 已提交的业务会被回滚吗 |
| --- | --- |
| DB 连接 / 锁 / 序列化失败 | **会**（创建期异常，外层事务回滚） |
| 同键已有活跃任务 | **不会**（返回 `AlreadyExists`） |
| Redis 索引同步失败 | **不会**（DB 已提交，扫描兜底） |
| Worker 领取或监听失败 | **不会**（只重试或最终失败该任务） |

分支细则见 [FAQ：`schedule()` 失败会不会让下单失败](docs/guides/faq.md#schedule-失败会不会让下单失败)。

**明确不做**：
- **不自动建表**：Starter 不托管 DDL 迁移，接入方需自行执行权威建表脚本。
- **不跨应用共享队列 / 不作通用 MQ**：同一事件的生产与消费须位于同一应用。
- **不是高吞吐队列**：创建与业务同库多写一行，领取靠行锁、无 `SKIP LOCKED`。适合订单关单这类中小流量、可幂等的短时延迟；不适合替代 MQ/流处理，也不适合把同秒万级以上洪峰当常规。数字与劝退见[容量与选型](docs/guides/operations-guide.md#2-容量与选型实测边界)。
- **不提供物理死信队列或一键重放**：最终失败保留在 `deferx_task`（`status=4`），支持 `failed-retention=never` 永久保留；告警路由与业务补偿由接入方负责。
- **不承诺 Notification 必达**：`DeferXTerminalFailureNotifier` 为同步调用的 at-most-once 尽力通知；精确账本以 DB `status=4` 为准。
- **不支持 Cron 表达式或精确毫秒级 SLA**：面向延迟任务调度，具体时延受扫描周期、数据库负载与连接池余量影响。

## 5 分钟快速接入

环境基线：Java 17+、Spring Boot `3.0.x`～`3.5.x`、MySQL 5.7/8.0（InnoDB）或 PostgreSQL 15。

### 1. 添加依赖

```xml
<dependency>
    <groupId>io.github.codingox</groupId>
    <artifactId>deferx-spring-boot-starter</artifactId>
    <version>0.2.0</version>
</dependency>
```

> Starter 不强制传递引入 `spring-jdbc`、`spring-data-redis`、`redisson` 或 `micrometer-core`。业务侧需自行提供数据源与事务管理器（例如 `spring-boot-starter-jdbc`）；仅在启用 Redis 加速时再引入 Redis 依赖（Lettuce 或 Redisson），仅在需要导出指标时引入 Micrometer。

### 2. 初始化数据库表

从仓库获取对应方言脚本并由业务侧迁移流程执行（严禁改动索引与唯一约束语义）：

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
        // 1. 写入业务订单（与 DeferX 共用同一 DataSource / 事务管理器）
        ScheduleResult result = deferXScheduler.schedule(
                new OrderTimeoutEvent(orderNo),
                Duration.ofMinutes(30)
        );
        if (result instanceof ScheduleResult.Created created) {
            // 事务提交后生效；created.taskId() 仅在提交成功后有效
        } else if (result instanceof ScheduleResult.AlreadyExists) {
            // 同类型 + 同业务标识已有活跃任务，不覆盖原任务、不破坏外层事务
        }
    }
}
```

指定绝对时刻请传 `java.time.Instant`（UTC 时间线）。界面上的本地墙钟须先转成 `Instant`，不要把 MySQL 会话时区或业务表 `TIMESTAMP` 直接拿来比。细则见[使用手册 · 时间口径](docs/guides/usage-guide.md#11-时间口径)。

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
        // 提示：reschedule 仅更新调度时间而不改写已持久化的事件载荷，
        // 监听内务必查询数据库最新业务状态并做条件更新（以 context.taskId() 作副作用幂等键）。
        // 不可重试的业务终态异常可抛出 NonRetryableDeferXException 立即终止。
    }
}
```

### 6. 可选：Micrometer 指标与最终失败通知回调

- **Micrometer**：类路径存在 `MeterRegistry` 且容器中有对应 Bean 时自动装配，输出 `deferx.worker.*` 与 `deferx.task.*` 低基数指标（不含 `taskId` / `businessKey` / `payload`）。
- **最终失败回调**：注册 `DeferXTerminalFailureNotifier` Bean 即可在 DB 确认提交 `status=4` 后收到脱敏事件 `DeferXTerminalFailureEvent`。回调在 Worker 收尾线程**同步调用**，外部 IO 请务必自行提交到有界异步线程池，避免阻塞执行槽释放：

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

完整可运行的示范工程见 [examples/order-timeout-demo/](examples/order-timeout-demo/)。

## Agent Skill：接入、排障与审查

入口：[DeferX Integration Skill](skills/deferx-integration/SKILL.md)。把**整个** `skills/deferx-integration/` 目录复制到目标工程的 Agent Skills 路径（或按宿主约定引入），不要只拷 `SKILL.md`。该目录自包含接入步骤、注意点、排障手册、19 项配置、公开 API 与双库权威 DDL，业务仓不需要再挂本仓库的 `docs/`。不要把连接串、凭据或真实业务载荷传入对话。

- **接入**：「用 `deferx-integration` 为 Kotlin / PostgreSQL 生成纯 DB 的接入脚手架，业务写入与任务创建共用事务。」也可指定 Java 或 MySQL。
- **排障**：「用 `deferx-integration` 排查启动失败 / 到期不执行 / AlreadyExists / 重复投递。」
- **审查**：「用 `deferx-integration` 只读审查这次 DeferX 接入改动，逐项给出七条护栏的结论、证据和上线阻断项。」

可运行的双语参考：[Java 订单超时示范](examples/order-timeout-demo/README.md) · [Kotlin 双库兼容示范](examples/kotlin-demo/README.md) · [redisun 原生加速示范](examples/redisun-accelerator-demo/README.md)。

## 配置概览（V1 固定 19 项）

省略全部配置即可按默认值运行（纯 DB、启用 Worker 与自动清理）。完整语义与边界见 [V1 配置清单](docs/reviews/2026-12-23-v1-configuration.md)，编译期已生成 `META-INF/spring-configuration-metadata.json` 供 IDE 补全。

| 分组 | 配置键 | 默认值 | 说明 |
| --- | --- | --- | --- |
| 全局 | `deferx.enabled` | `true` | 全局开关；关闭后零探测 DB，调用 `DeferXScheduler` 抛禁用异常 |
| Redis | `deferx.redis.enabled` | `false` | 显式启用可选 Redis 低延迟唤醒加速 |
| Redis | `deferx.redis.prefix` | 自动解析 | 隔离前缀（如 `deferx:prod:order-service`）；无可靠来源时启动失败 |
| Worker | `deferx.worker.enabled` | `true` | 本实例是否参与领取、执行与过期租约恢复 |
| Worker | `deferx.worker.concurrency` | `4` | 单实例并发执行槽（`>= 1`） |
| Worker | `deferx.worker.scan-interval` | `1s` / `10s` | DB 到期扫描间隔；纯 DB 或 Redis 离线 `1s`，Redis 正常 `10s` |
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

## 模块结构

- `deferx-core/`：15 个公开契约（V1 原 11 个 + ADR-0019 新增 4 个最终失败通知 SPI），零 Spring / Micrometer / Redis / Kotlin 运行时依赖。
- `deferx-spring-boot-autoconfigure/`：自动装配、19 项配置与元数据、Worker 调度引擎、JDBC 双库方言、可选 Redis Lua 索引、终态清理及可选 Micrometer 指标桥接。
- `deferx-spring-boot-starter/`：依赖聚合模块，不传递引入可选依赖。
- `examples/order-timeout-demo/`：独立订单超时关单示范工程（不参与根 `pom.xml` 构建）。
- `examples/redisun-accelerator-demo/`：ADR-0021 Tier 1 redisun 原生加速示范（不参与根 `pom.xml` 构建，不进 autoconfigure 测试依赖）。

## 本地构建与验证

以下示例显式指定 JDK 17（三个模块统一 `maven.compiler.release=17`）：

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

## 许可证

DeferX 当前版本采用 [MIT + No Capture License（MITNC-1.1）](LICENSE)，标识为 `LicenseRef-MITNC-1.1`，版权署名为 `Copyright (c) 2026 CodingOX`。这是源码可用（source-available）许可证，不是 OSI 认可的开源许可证。

此前已按 [Apache-2.0](https://github.com/CodingOX/deferx/blob/ad8e0473b21693d1bce123322e4b2885e2dc8ab8/LICENSE) 公开的修订，仍可依据当时的许可条款使用。
