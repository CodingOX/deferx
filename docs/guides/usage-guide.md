# DeferX 使用手册

- **文档日期**：2026-12-30
- **适用版本**：`0.2.0`（Maven Central；`main` 源码仍为 `0.1.0-SNAPSHOT`）
- **代码基线**：`245378433202bdb1b2cabdbc472119547828cfe6`（tag `v0.2.0`）
- **定位**：面向接入方研发的使用说明。术语以 [GLOSSARY.md](../../GLOSSARY.md) 为准；行为与契约以 [ADR 目录](../adr/)、[V1 规格](../specs/2026-12-23-deferx-v1.md)、[Worker 规格](../specs/2026-12-23-deferx-v1-worker.md) 和双库 [权威 DDL](../sql/2026-12-23-deferx-schema.md) 为准，本文不新增或改写契约。
- **配套文档**：[运维排障手册](operations-guide.md) · [观测资产包](observability/README.md) · [仓库 README](../../README.md)

> 本文中的公开签名均按上述代码基线源码核对；19 项配置与 [配置清单](../reviews/2026-12-23-v1-configuration.md) 逐项对照。容量数字来自双库实测报告，见《运维排障手册》[容量与选型](operations-guide.md#2-容量与选型实测边界)。本文是使用说明，不是新契约或 SLA 承诺。

## 1. 5 分钟接入

**前置条件**

1. Java 17、Spring Boot `3.0.x`～`3.5.x`。
2. 已有业务数据源与**唯一**本地事务管理器（`ResourceTransactionManager` 且绑定同一个 `DataSource`，例如 `DataSourceTransactionManager`）。Starter 不建连接池、不接管连接配置；存在多个候选时需 `@Primary` 或保证唯一。
3. 数据库为 MySQL（InnoDB，`5.7.44` / `8.0` 已验收）或 PostgreSQL 15，并已由**接入方迁移流程**执行权威建表脚本（Starter 不自动建表）：[MySQL 脚本](../sql/deferx-mysql.sql) / [PostgreSQL 脚本](../sql/deferx-postgresql.sql)。
4. 如需观测指标，类路径引入 Micrometer 并存在 `MeterRegistry` Bean。如需 Redis 加速：默认引入 `spring-boot-starter-data-redis` 并复用唯一/`@Primary` 工厂（Tier 3）；要物理隔离或无 Spring Data 时见[第 9 节](#9-redis-三档接入adr-0021)。Starter 聚合依赖不传递引入这两类依赖。

**步骤 1：添加依赖**

```xml
<dependency>
    <groupId>io.github.codingox</groupId>
    <artifactId>deferx-spring-boot-starter</artifactId>
    <version>0.2.0</version>
</dependency>
```

**步骤 2：定义延迟事件**

```java
import io.github.codingox.deferx.DeferXKey;
import io.github.codingox.deferx.DeferXType;

@DeferXType("order.timeout.close")
public record OrderTimeoutEvent(@DeferXKey String orderNo) {
}
```

- `@DeferXType` 的值是**稳定**的事件类型名称，持久化路由与监听绑定都只看它，禁止用 Java 全限定类名充当名称（ADR-0001/0006/0011）。
- 是否声明 `@DeferXKey`、标识字段及其类型都是持久化契约的一部分，发布/回滚前必读[第 7 节](#7-事件契约演进红线c1c2)。

**步骤 3：在业务事务中安排任务**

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
        // 业务订单与延迟任务共用同一个 DataSource / 本地事务管理器
        ScheduleResult result = deferXScheduler.schedule(
                new OrderTimeoutEvent(orderNo), Duration.ofMinutes(30));
        if (result instanceof ScheduleResult.Created created) {
            // 外层事务提交后才真正生效；created.taskId() 仅在提交成功后可用于定位
        } else if (result instanceof ScheduleResult.AlreadyExists) {
            // 同事件类型 + 同一业务标识已有活跃任务：未覆盖原任务、未创建新任务，外层事务不受影响
        }
    }
}
```

四个 `schedule` 重载见[第 8 节](#8-公开-api-速查源码核验)；相对延迟从**调用时取得的数据库时间**起算，不从提交时间起算。绝对时间口径见[1.1 时间口径](#11-时间口径)。

**步骤 4：编写同步幂等监听**

```java
import io.github.codingox.deferx.DeferXContext;
import io.github.codingox.deferx.DeferXListener;
import org.springframework.stereotype.Component;

@Component
public class OrderTimeoutListener {

    @DeferXListener(maxAttempts = 5, initialBackoff = "10s", maxBackoff = "1m")
    public void onOrderTimeout(OrderTimeoutEvent event, DeferXContext context) {
        // 1. 不信任事件快照：按当前数据库事实做条件更新（关闭未支付且已过最新截止时间的订单）。
        // 2. 幂等键：同一任务的多次重试/过期恢复复用同一个 context.taskId()；
        //    终态后新建的任务是新 taskId，跨任务防重依赖业务操作标识或原子状态条件。
        // 3. 明确不可重试时抛 NonRetryableDeferXException 直接进入最终失败。
    }
}
```

监听方法必须是 Spring Bean 上的 `public`、非 `static`、同步返回 `void` 的方法，签名为 `(Event)` 或 `(Event, DeferXContext)`；`@Async`、重复事件类型、非法签名、代理不可调用等都会启动失败（ADR-0011）。

**步骤 5（可选）：最终失败通知外移**

```java
import io.github.codingox.deferx.DeferXTerminalFailureEvent;
import io.github.codingox.deferx.DeferXTerminalFailureNotifier;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.Executor;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

@Configuration
public class DeferXNotifierConfig {

    @Bean
    public DeferXTerminalFailureNotifier deferXTerminalFailureNotifier(Executor deferXAlertExecutor) {
        return event -> deferXAlertExecutor.execute(() -> sendSanitizedAlert(event)); // 仅脱敏字段
    }

    @Bean(name = "deferXAlertExecutor", destroyMethod = "shutdown")
    public Executor deferXAlertExecutor() {
        ArrayBlockingQueue<Runnable> queue = new ArrayBlockingQueue<>(1_024);
        return new ThreadPoolExecutor(1, 1, 0L, TimeUnit.MILLISECONDS, queue,
                r -> new Thread(r, "order-deferx-alert"), new ThreadPoolExecutor.DiscardPolicy());
    }

    private static void sendSanitizedAlert(DeferXTerminalFailureEvent event) {
        // 外部 IO 在自建有界池中完成；被 DiscardPolicy 丢弃时，以 DB status=4 为准对账（见第 6 节）
    }
}
```

回调在 Worker 收尾线程**同步调用**，框架不内置异步队列或线程池；外部 IO 必须由接入方自行异步化并承担丢弃语义，见[第 6 节](#6-失败重试同步通知外移与丢弃语义)。

**步骤 6：启动并核对**

- 启动时 Starter 会探测方言、校验 `deferx_task` 表与列（只读 `WHERE 1 = 0`），并扫描单个应用内每个事件类型的唯一监听方法。
- 任意配置/监听/表结构/依赖错误都会**启动失败**而不是静默降级，排障关键字见《运维排障手册》[启动快失败排查](operations-guide.md#7-启动快失败排查)。典型错误：`deferx.enabled=true` 但缺少 JDBC 依赖、无/多个 DataSource、非绑定同源事务管理器、表缺失、`deferx.redis.enabled=true` 但缺少 Redis 工厂或无法确定前缀。
- 完整可运行示范工程：[examples/order-timeout-demo/](../../examples/order-timeout-demo/)；无 Spring Data Redis 的加速示范：[examples/redisun-accelerator-demo/](../../examples/redisun-accelerator-demo/)。

### 1.1 时间口径

DeferX 没有时区参数。绝对时间一律是 `java.time.Instant`（UTC 时间线）；相对延迟 `Duration` 从**调用时读到的数据库 UTC 时间**起算，不是 JVM 本地时钟，也不是事务提交时刻。

接入方若收集的是用户本地墙钟（例如 `Asia/Shanghai` 的 18:00），必须在调用 `schedule` / `reschedule` 之前自己转成 `Instant`：

```java
Instant scheduledAt = localDateTime.atZone(ZoneId.of("Asia/Shanghai")).toInstant();
deferXScheduler.schedule(event, scheduledAt);
```

公开契约窗口为 `[1000-01-01T00:00:00Z, 9999-12-31T23:59:59Z]`，向上对齐到 UTC 毫秒；负 `Duration` 直接拒绝。到期与租约由**数据库时间**裁决：MySQL 用 `UTC_TIMESTAMP(3)`，PostgreSQL 用 `clock_timestamp()` 截到毫秒。

| 库 | 列类型 | 写入约定 |
| --- | --- | --- |
| MySQL | `DATETIME(3)` | 无时区。Starter 按 UTC 毫秒绑定字面量，不走会话 `time_zone`。不要改用 `TIMESTAMP`：它会按会话时区换算，且 MySQL 5.7 卡在 2038，盖不住上述窗口 |
| PostgreSQL | `TIMESTAMPTZ(3)` | 绑 `OffsetDateTime` + `ZoneOffset.UTC` |

查表时把 MySQL 看到的数字当 UTC 墙钟读；PostgreSQL 显示会跟会话时区走，核对请先 `SET TIME ZONE 'UTC'`。业务表若自己用了 `TIMESTAMP` 或无时区墙钟，比较前先转成 `Instant`，不要直接跟 `deferx_task.execute_at` 比。

## 2. 事务与活跃去重

### 2.1 事务归属

| 场景 | 行为 |
| --- | --- |
| 调用方已有同数据源本地 Spring 事务 | `schedule` / `reschedule` / `cancel` 加入该事务；外层回滚时本次任务写入一并回滚；`Created(taskId)` 在外层提交前不代表可定位 |
| 无外层事务 | Starter 自开短事务提交；提交结果以 DB 为准 |
| 外层事务中发生活跃唯一冲突 | 返回 `ScheduleResult.AlreadyExists`（不带 ID），不覆盖原任务、不把外层事务标为 `rollback-only`（ADR-0006/0010） |
| 非预期的 SQL / 锁 / 连接异常 | 原样向外传播，不伪装成 `AlreadyExists`、`NOT_FOUND` 等业务结果 |
| Redis 启用时的索引同步失败 | 记录 `WARN`（`DeferX Redis 索引同步失败，DB 任务已提交: <taskId>` 并携带异常对象/堆栈；可能含 Redis 地址、键名或客户端异常文本，**不承诺脱敏**，按受控日志处理），不反转已提交的 DB 结果；靠 DB 兜底到期发现与处理 |

同一个应用、同一环境的多个副本共用该环境的一张 `deferx_task`；不同应用使用独立数据库（ADR-0013）。相对延迟的起算点是调用时从 DB 读到的时间，因此外层事务很长时，计划时间不会随提交时间后移。

### 2.2 活跃任务唯一与状态

`deferx_task` 是唯一任务真相源，单表五态：

| `status` | 语义 | 是否活跃（占用业务标识） | 备注 |
| --- | --- | --- | --- |
| `0` | `PENDING` 待执行（含首次等待与重试退避等待） | 是 | `attempts` 为已消耗次数；退避期间 `execute_at` 后移而 `scheduled_at` 不变 |
| `1` | `PROCESSING` 处理中 | 是 | 持有当轮 `claim_token`、`lease_until`、`execution_deadline` |
| `2` | `SUCCESS` 成功 | 否，终态释放标识 | 写 `finished_at` |
| `3` | `CANCELLED` 取消 | 否，终态释放标识 | 写 `finished_at` |
| `4` | `FAILED` 最终失败（逻辑死信） | 否，终态释放标识 | 保留 `last_error` 脱敏摘要；默认保留 30 天，可配 `never` |

- 活跃唯一约束只作用于有业务标识且处于 `status IN (0,1)` 的任务：`(event_type, active_key)`，其中 `active_key` 是规范业务标识的 UTF-8 字节；终态时清空 `active_key`，同键可再次创建新任务（新 `taskId`）。
- 同一事件类型、同一业务标识的创建**不覆盖**既有活跃任务。需要改期用 `reschedule`；需要撤销用 `cancel`。
- **业务标识与空值/空串/无键合同**：业务标识类型仅支持 `String`、`int`/`Integer`、`long`/`Long`、`UUID`。
  - `String` 保持原 Unicode 序列精确比较（不 trim、不折叠大小写、不做 Unicode 规范化）；`int`/`Integer`、`long`/`Long` 按十进制规范文本，`UUID` 按带连字符的小写标准文本编码。
  - **未声明 `@DeferXKey`** = 无键任务：`business_key` 与 `active_key` 都写 `NULL`，不参与 `(event_type, active_key)` 活跃去重（同事件类型可同时存在多条无键活跃任务）；按键 `reschedule`/`cancel`/`find` 不适用于无键事件（调用报 `IllegalArgumentException`）。
  - **声明 `@DeferXKey` 后值为 `null`**：`schedule` 抛 `IllegalArgumentException`，不写表；显式声明且可序列化的值必须存在。
  - **空字符串 `""` 是合法业务标识**（`String` 键）：占用活跃唯一键，`active_key` 为 UTF-8 **零长度字节**（不是 `NULL`），`business_key` 为空串；与“未声明 `@DeferXKey`”语义完全不同，不能互相替代。
  - 运行时业务标识对象类型与声明不符、超长（UTF-8 > 512 字节）、含实际 `U+0000` 或值为 `null` 时，`schedule` 抛 `IllegalArgumentException`，不写表、不截断标识；声明了不受支持的标识类型（仅支持 `String`/`int`/`Integer`/`long`/`Long`/`UUID`）在启动注册监听时抛 `IllegalStateException`。事件类型名称非空且 ≤ 64 UTF-8 字节。
- **任务备注（`remark`）真实合同**：`null` 合法，表示无备注；非 `null` 时先对**完整备注**检查是否含实际 `U+0000`（含则抛 `IllegalArgumentException`，在截断前检查），再按 Unicode 码点截断到最多 **255 个码点**——超出 255 个码点的备注**不报错而是截断保留前 255 个码点**（不拆 UTF-16 代理对）；空字符串备注合法。备注不参与执行、不记录失败原因，快照中以可空 `String` 返回（无备注时为 `null`）。不要把它当业务字段或依赖截断后的完整原文。

### 2.3 几种“ID”不要混用

| 名称 | 含义 | 稳定性 |
| --- | --- | --- |
| 事件类型 `event_type` | `@DeferXType` 显式声明的稳定名称 | 应用生命周期内稳定，不能使用 FQCN |
| 业务标识 | `@DeferXKey` 标注的业务键，与事件类型共同定位“当前活跃任务” | 业务语义决定；终态后可复用 |
| 任务 ID（`taskId`） | 一条持久化任务的 UUIDv7 主键 | 同一任务所有重试保持不变；终态后新建同键任务是新 `taskId`；`DeferXContext.taskId()` 返回的就是它 |
| 领取标识（`claimToken`） | 每轮成功领取新生成的 UUIDv4 | 仅用于该轮续租与回写 fencing，重试即变，不能当业务幂等键 |

“任务 ID（`taskId`）”是框架内部任务标识，不要用“任务 ID”或“执行标识”来称呼业务标识；对外查询活跃任务用 `find`，只返回活跃快照，不暴露 `payload`、租约或 `claimToken`。

## 3. 19 项配置逐项速查

公开配置仅此 19 项（V1 固定，不新增第 20 项）。前缀固定 `deferx`，环境变量前缀 `DEFERX_`。所有开关按**实例**生效，不支持运行期热更新；可全部省略按默认值运行。

| # | 配置键 | 默认值 | 约束与说明 |
| --- | --- | --- | --- |
| 1 | `deferx.enabled` | `true` | 全局开关，优先于全部子开关。设为 `false` 时仍保留可注入的 `DeferXScheduler` Bean，但所有方法（含 `find`）抛 `IllegalStateException` 明确提示 `deferx.enabled=false`；不探测 DB/Redis、不扫描监听、不启动任何后台线程 |
| 2 | `deferx.redis.enabled` | `false` | 仅显式 `true` 时启用 Redis 低延迟唤醒加速。解析顺序（[ADR-0021](../adr/0021-redis-isolation-and-native-accelerator-spi.md)）：唯一 `DeferXRedisAcceleratorFactory`（Tier 1）→ 唯一 `DeferXRedisConnectionProvider`（Tier 2，`shared`/`managed`）→ 唯一或 `@Primary` 的 `RedisConnectionFactory`（Tier 3，已验证 Lettuce 与 Redisson；`RedissonConnectionFactory` 时唤醒走原生 `getTopic`）。Factory/Provider 多于 1 个或两类并存一律快失败，**不用 `@Primary` 消歧 SPI**。为 `true` 但缺依赖/缺工厂/前缀无法确定时启动失败，不静默降级；启用后 Redis 仍只是加速器，DB 兜底永不移除 |
| 3 | `deferx.redis.prefix` | 未配置时尝试自动生成 `deferx:<环境>:<应用名>` | 仅当 Starter 与 Redis 都启用时解析。显式非空值优先；未配置时只有 `spring.application.name` 与唯一激活 profile 均可靠（匹配 `[A-Za-z0-9._-]+`）才自动生成，否则启动失败。ZSET 为 `<prefix>:queue`，唤醒频道为 `<prefix>:wake`；同组副本前缀必须一致，滚动发布不改名 |
| 4 | `deferx.worker.enabled` | `true` | 本实例是否领取、执行与回收过期租约。`false` 时调度 API 仍可用，仅不消费不恢复；至少要有其他副本承担消费 |
| 5 | `deferx.worker.concurrency` | `4` | 每实例本地执行槽数，须 `>= 1`。多副本合计槽数受下游并发与连接池余量约束；满载不预领 |
| 6 | `deferx.worker.scan-interval` | 模式感知：纯 DB 或 Redis 离线/异常 `1s`；Redis 正常 `10s` | DB 到期兜底扫描周期。未配置时随模式取默认；显式配置时为正时长并统一覆盖两种模式。Redis 正常时仍保留 DB 兜底扫描，不会被持续 Redis 流量饿死 |
| 7 | `deferx.worker.recovery-interval` | `5s` | 过期租约恢复扫描周期，须 `>= 1ms`。独立于业务执行槽；恢复后按退避重新安排或耗尽进入 `FAILED` |
| 8 | `deferx.worker.shutdown-timeout` | `20s` | 优雅关停等待预算，须 `>= 0`。停机期间已开始的任务继续续租；预算耗尽后停止续租，不主动缩短租约、不改回待执行；Spring/进程关闭预算应长于本值 |
| 9 | `deferx.execution.lease-duration` | `30s` | 单次领取租约时长，须 `>= 1ms`。过短易因短暂停顿失权，过长会推迟崩溃恢复 |
| 10 | `deferx.execution.renew-interval` | `10s` | 执行期续租检查间隔，须 `>= 1ms`。应明显小于 `lease-duration` 以留出 DB 锁等待与连接获取余量（默认 `10s` 相对 `30s` 租约，首次续租距原到期约 20 秒）；Starter 仅校验其下限与 `max-duration >= lease-duration`，不会自动把过大的续租间隔纠正回来 |
| 11 | `deferx.execution.max-duration` | `5m` | 自本次领取起的固定最大执行期限，续租不能超过它，也不强制中断业务代码；须 `>= lease-duration`。正常长任务需按应用调整 |
| 12 | `deferx.retry.max-attempts` | `5` | 全局默认最大领取次数（含首次，即至多 4 次重试），须为正整数。创建任务时解析并持久化到 `max_attempts`，之后不随配置变化 |
| 13 | `deferx.retry.initial-backoff` | `10s` | 全局默认初始退避，须为正时长且 `<= max-backoff` |
| 14 | `deferx.retry.max-backoff` | `1m` | 全局默认最大退避，须为正时长。退避无抖动、指数封顶；默认 4 次退避为 10s、20s、40s、60s，合计 130s（不含处理与调度等待） |
| 15 | `deferx.cleanup.enabled` | `true` | 仅控制本实例是否自动清理过期终态历史，独立于 Worker |
| 16 | `deferx.cleanup.interval` | `1h` | 每轮清理结束后的等待间隔（不小于 1ms 才合法，运维建议见运维手册）。不是保留期，也不是定点删除承诺 |
| 17 | `deferx.cleanup.success-retention` | `30d` | 成功终态自 `finished_at` 起的保留期，须 `>= 1ms`；按 DB 时间比较 `finished_at < DB 当前时间 - 保留期` |
| 18 | `deferx.cleanup.cancelled-retention` | `30d` | 取消终态保留期，须 `>= 1ms` |
| 19 | `deferx.cleanup.failed-retention` | `30d` | 最终失败保留期，支持时长文本或 `never`（永久保留，该状态不查询不删除）。空白/非法/小于 1ms 启动失败 |

补充约束：

- **监听级重试覆盖**：`@DeferXListener` 只有 `maxAttempts`（默认 `-1` 表示继承）、`initialBackoff`（默认空串继承）、`maxBackoff`（默认空串继承）三项，不增加全局配置项。显式值必须为正，初始退避不大于最大退避；空值/不合法值在注册监听时启动失败。
- **重试配置生效时机**：`max-attempts` 在创建时固定到任务行并对外快照和上下文可见；`initial-backoff` / `max-backoff` 在每次决定重试时由当前副本按该监听覆盖全局后计算，初始与最大退避分别继承。配置变更不会重算已写入的 `execute_at`（ADR-0018）。
- **清理**：只删除超保留期的 `status IN (2,3,4)` 终态行，永不删除 `PENDING` / `PROCESSING`。多副本清理是幂等的，但保留策略应一致；默认策略下稳态约保留“日均终态数 × 30 天”，日均 1 万条终态约 30 万行（算术估算，未含活跃行与清理积压）。
- **有效值校验**：非法并发数、非正/零 `scan-interval`、`max-duration < lease-duration`、非法退避等都会在启动时失败（`IllegalStateException`），不会静默接受配置错误。

## 4. 改期与取消：只改时间，不改写载荷

### 4.1 API 行为

| 操作 | 入参 | 结果 |
| --- | --- | --- |
| `reschedule(UUID taskId, Instant scheduledAt)` | 按任务 ID | `RESCHEDULED` / `ALREADY_CLAIMED` / `ALREADY_FINISHED` / `NOT_FOUND` |
| `reschedule(Class<?> eventType, Object key, Instant scheduledAt)` | 按键定位当前活跃任务 | 同上；只作用于定位到的那个任务 |
| `cancel(UUID taskId)` | 按任务 ID | `CANCELLED` / `ALREADY_CLAIMED` / `ALREADY_FINISHED` / `NOT_FOUND` |
| `cancel(Class<?> eventType, Object key)` | 按键定位当前活跃任务 | 同上 |
| `find(UUID taskId)` / `find(Class<?> eventType, Object key)` | 只读查询 | `Optional<DeferXSnapshot>`，只返回活跃快照 |

- **`reschedule` 只接收绝对时间**（`Instant`），避免相对请求把截止时间越推越迟；只更新计划时间，**不改写事件载荷、业务标识、备注，也不重置已消耗次数**。时间口径见[1.1](#11-时间口径)。
- 首次等待（未领取、`attempts=0`）：同步更新 `scheduled_at` 和 `execute_at`。
- 退避等待（`attempts>0` 且 `status=0`）：只更新 `execute_at`，保留 `attempts` 与 `scheduled_at`。例如原计划 10:30、失败后退避至 10:40，改回 10:30 不是同值操作；改到 10:45 后快照仍为 `scheduledAt=10:30`、`executeAt=10:45`。
- 目标时间向上对齐到 UTC 毫秒；对齐后若与当前 `execute_at` 相同，返回 `RESCHEDULED`（幂等成功）。
- **`PROCESSING` → `ALREADY_CLAIMED`**：任务已被领取并正在处理，不能改期或取消；调用方不能据此把已发生的业务结果判为失败，监听侧仍必须复核 DB 最新状态。
- **终态任务**：按任务 ID 改期/取消返回 `ALREADY_FINISHED`（终态记录保留期间）；按事件类型 + 业务标识只在当前活跃任务中定位，无活跃任务即 `NOT_FOUND`。旧任务终态后同键已创建新任务 B 时，按旧任务 ID 的操作绝不作用于 B。
- `find` 的 `scheduledAt` 是业务计划时间，`executeAt` 是下一次可领取时间（重试等待仍为 `status=PENDING`）；快照不含 `payload`、租约、`claimToken`。`find` 不是后续变更的前置条件（并发下快照可能已过期）。
- 时间入参公共窗口（闭区间）：`1000-01-01T00:00:00Z` 至 `9999-12-31T23:59:59Z`；越界、空值、负延迟、加法/对齐溢出等抛 `IllegalArgumentException`，不写表、不安排 Redis 更新。相对延迟允许先向 DB 取时，DB 故障按基础设施异常传播而非参数错误。

### 4.2 不提供的能力

没有“修改载荷”“把终态任务复活为待执行”“重置次数”“通用重放”等 API。要重新安排业务动作：先按《运维排障手册》[最终失败人工复核与业务补偿](operations-guide.md#4-status4-人工复核与业务补偿非编辑状态)核实业务事实，再由业务入口补偿或用正常 `schedule()` 创建新任务；同键已有活跃任务时不会覆盖。

## 5. 监听幂等：以 DB 最新状态复核

DeferX 的运行语义是“至少一次执行机会 + 不对业务副作用做去重”，监听方法可能因租约过期恢复、实例崩溃接管、重试退避后再次被调用；旧执行也可能在失权后仍在运行。因此：

1. **监听方法必须幂等**：不要假设“每条任务只执行一次”。只依赖事件中的快照字段做无条件写入会重复扣减/重复关单。
2. **以 DB 最新业务事实裁决**：进入监听后查询当前订单/单据状态与最新截止时间，采用带条件的原子更新（例如 `UPDATE ... WHERE status = 'UNPAID' AND deadline <= now`）或业务操作台账；条件不成立就正常返回。
3. **幂等键选择**：
   - 同一任务的重试、崩溃恢复、重复监听调用：使用 `DeferXContext.taskId()` 作为副作用幂等键，配合唯一约束/去重台账。
   - 终态后新建的同键任务是新 `taskId`；跨新旧任务的补偿防重不能只靠任务 ID，应使用业务操作标识或业务状态原子条件。
   - 不要使用 `claimToken` 做业务幂等键（每轮领取都变）。
4. **异常契约**：正常返回 → `SUCCESS`；普通 `RuntimeException` → 按剩余领取额度退避重试；显式抛 `NonRetryableDeferXException`（或其子类）→ 直接进入最终失败 `FAILED`；领取次数耗尽后的普通失败也进入 `FAILED`。监听必须同步返回，`@Async` 会被启动校验拒绝；异步提交成功后立即返回不表示业务完成。
5. **调用上下文**：`context.attempt()` 从 1 开始，`context.maxAttempts()` 来自创建任务时固定的 `max_attempts`，不随副本当前配置变化。
6. **快照字段仅供参考**：`payload` 是创建时的延迟事件 JSON，之后业务事实可能已变化（已支付、已人工关闭、已被其他任务处理）；不能把事件载荷当作最新状态。

```java
@DeferXListener(maxAttempts = 5, initialBackoff = "10s", maxBackoff = "1m")
public void onOrderTimeout(OrderTimeoutEvent event, DeferXContext context) {
    // orders.closeIfUnpaidAndExpired 内部使用条件更新（UPDATE ... WHERE status='UNPAID' AND deadline<=now），
    // 并在副作用台账中以 context.taskId() 作为同任务重试的幂等键。
    orders.closeIfUnpaidAndExpired(event.orderNo(), context.taskId());
}
```

## 6. 失败、重试、同步通知外移与丢弃语义

**接入方需要控制的三项边界：**

- **业务调用时限**：租约到期不等于监听线程退出。为监听中的外部调用设置连接、读取和总时限（含重试）。通知回调也可能运行在本副本唯一的过期恢复线程上；异步池满时不要用 `CallerRunsPolicy` 把网络请求转回该线程。
- **数据库网络等待**：锁等待、SQL 和事务超时不能代替连接池取连接超时及驱动网络超时。按实际驱动版本和单位核对 `connectTimeout`、`socketTimeout`；在隔离环境模拟提交响应中断，验证领取能恢复，提交结果未知时先查 DB，不直接重投。
- **事件大小**：执行槽限制并发数，不限制单条事件大小。事件尽量只传业务标识和必要字段，文件传引用；接入方限制集合长度和序列化字节数，按最大载荷与峰值并发组合验证堆余量。有业务标识的事件还会构建 JSON 树。

### 6.1 失败分类与重试

| 情形 | DB 结果 | 后续 |
| --- | --- | --- |
| 监听正常返回且有效持有本轮租约 | `2 SUCCESS` | 终态，释放业务标识 |
| 监听抛普通异常且仍有剩余领取额度 | 回到 `0 PENDING` 并设置退避后的 `execute_at` | 由某副本后续再次领取；按已消耗次数做封顶指数退避（无抖动） |
| 监听抛 `NonRetryableDeferXException` | `4 FAILED`（`category=NON_RETRYABLE`，`sub_reason` 通常为 `LISTENER`） | 不再自动重试 |
| 普通异常且次数耗尽 | `4 FAILED`（`category=ATTEMPTS_EXHAUSTED`） | 不再自动重试 |
| 租约到期未完成/未续租，恢复时额度耗尽 | `4 FAILED`（`category=LEASE_EXPIRED_EXHAUSTED`，`sub_reason=LEASE_EXPIRED`） | 不再自动重试，即使旧进程可能仍在执行 |
| 回写失权、锁/SQL 失败、连接获取失败、提交结果未知 | 不一定是终态；`COMMIT_UNKNOWN` 不得触发立即重投或重跑监听 | 由 DB 实际 `status`、租约事实与有界重试收尾决定；以 DB 为准 |
| 路由缺失 / 载荷解码或业务标识校验失败 | 沿用已领取的有界重试，耗尽后 `FAILED`（`sub_reason=ROUTE_MISSING` / `DECODE`） | 不调用业务方法 |

- 每次成功领取消耗一次尝试；领取后、进入监听前崩溃也计数，防止崩溃循环无限恢复。
- 退避从本次 DB 裁决时间起算，第 k 次已消耗尝试后的退避为 `min(maxBackoff, initialBackoff × 2^(k-1))`（封顶指数、无抖动）；按当前约定，决定重试的副本以当前监听覆盖全局得到的初始/最大退避计算，配置变更不回写已提交的 `execute_at`。
- `last_error` 只保存稳定分类 + 白名单脱敏短摘要（≤1000 码点，`U+0000` 转义），不拼接原始异常栈、载荷、业务标识或备注；日志中监听失败与最终失败均不打印原始载荷与业务标识。

### 6.2 最终失败通知：同步调用、回调外移

- `DeferXTerminalFailureNotifier` 仅在 DB **确认提交** `status=4` 终态之后触发（包括 `COMPLETE_TERMINAL_FAILED` 与过期恢复写入 `FAILED` 的路径）。
- 仅在 Worker 收尾线程**同步**逐个调用所有已注册 Bean；框架**不内置**异步队列或线程池。等待重试、失权被拒、连接获取失败、锁超时、提交结果未知都不触发。
- 载荷为最小脱敏事件 `DeferXTerminalFailureEvent`：`taskId`、`eventType`、`attempts`、`maxAttempts`、`category`、`subReason`、`lastError`（已脱敏并限长，可为 `null`）、`finishedAt`。不包含 `payload`、`businessKey`、`remark`、`claimToken` 或原始异常对象。
- 单个回调抛出的 `RuntimeException` 被独立捕获隔离，不回滚终态、不影响其他通知器，也不阻断执行槽释放。
- 通知回调里直接做耗时网络 IO 会占用 Worker 收尾线程并延迟执行槽释放及同批收尾；正确做法是在回调里只做非阻塞提交，把外部 IO 放入接入方自建的有界线程池/队列（示例见[步骤 5](#1-5-分钟接入)）。

### 6.3 丢弃语义与对账

该 SPI 的可靠性契约是 **at-most-once（尽力通知，不保必达）**，不是消息队列：

| 丢弃/漏报来源 | 谁负责 | 如何对账 |
| --- | --- | --- |
| DB 提交后、回调/日志发射前进程崩溃或被杀 | 框架无法避免 | 以 DB `status=4`（保留期内）为准；值班/对账任务定期查询 |
| 接入方异步执行器队列满被拒绝、`DiscardPolicy`/`AbortPolicy` 丢弃、进程重启丢失内存队列 | 接入方 | 定期按 DB `status=4` 与已发送台账对账补发；不能把“没收到回调”当成“没有最终失败” |
| 回调自身抛异常（框架隔离） | 接入方 | 查看 `DeferX 最终失败通知回调异常（已隔离）` WARN，按 `taskId` 对账；`notifier` 标识出错的通知器类，不代表监听失败原因 |
| 保留期到期后清理器删除了 `status=4` 行 | 接入方保留策略 | 默认 30 天；需长期追溯或人工复核时调大 `failed-retention` 或设 `never`（需自行归档，`never` 不等于已归档） |

- 精确账本永远是 DB：指标、日志与回调都可能因提交后崩溃而漏报；`status=4` 保留期内可按任务 ID 只读定位。逐条定位入口是带 `taskId` 的脱敏 `event=deferx.task.terminal_failed` ERROR 日志与通知 SPI 事件；聚合指标/告警只带 `event_type`/分类等低基数标签，**不含 `taskId`**，不能用来唯一确定某条任务。
- `DeferX 监听执行失败` 与 `DeferX 最终失败通知回调异常（已隔离）` 两类 WARN 均保留 `taskId`、`eventType`、`errorType`，不输出异常消息、异常链或堆栈。监听失败仍可能重试；通知失败不改变已提交的终态。该保证不覆盖应用自行记录的日志或 Redis 等基础设施异常。
- 不提供物理死信队列、通用重放或自动补偿；单次/窗口告警阈值、路由与升级由接入方在自有观测平台配置。指标告警只对已有时间序列上的**可观测增量**生效：某 `event_type` 的首次最终失败若就是序列首样本（或重启后首样本），`increase()`/`rate()` 可能算不出增量而漏报；**首条真实失败以带 `taskId` 的 ERROR 日志/通知事件与 DB `status=4` 对账为准**，不能以“告警没响”推断没有失败（见[观测资产包](observability/README.md)）。

## 7. 事件契约演进红线（C1/C2）

来源：[ADR-0006](../adr/0006-persistent-identity-retry-and-recovery.md)、[ADR-0018](../adr/0018-event-key-and-retry-evolution.md)，以及 [Worker 规格](../specs/2026-12-23-deferx-v1-worker.md)。发布、灰度、回滚均先过此清单。

### 7.1 C1：业务标识与事件字段是持久化契约

同一 `event_type` 的新旧版本共存，或仍有存量活跃任务（`PENDING`/`PROCESSING`）时，**必须保持一致**：

- 是否有 `@DeferXKey`（无键与有键不能互相切换）；
- 标识字段名/位置（增删、移动 `@DeferXKey` 都算变更，即使 JSON 字段名没变）；
- 声明类型与编码（`String`/`int`/`Integer`/`long`/`Long`/`UUID` 不能换）；
- 组合含义与编码（不得改成截断前缀或归一化后的值）。

原因：两个版本若对“哪条活跃任务占用同一业务标识”理解不同，新任务可能绕过旧任务占用，或旧任务在消费校验时无法通过（解码/标识等值校验失败进入 `DECODE` 重试直至耗尽）。

允许的兼容演进：`payload` JSON **仅新增可选字段**（旧、新消费者都能读取对方产生的载荷），且业务标识声明与语义完全不变；消费端与时序仍须按“先发新消费者、再发新生产者，回滚同理”验证双向可读。

以下为**破坏性变更**，必须按序执行：

1. 停止旧版本的写入（不再创建/改期/取消相关任务）；
2. 排空受影响的活跃任务，或在明确控制下迁移任务载荷/标识；
3. 退出所有不兼容的旧副本后，才启用新规则；
4. 期间不得只靠滚动发布猜测新旧副本混合，框架不提供 schema version，也不自动检测跨副本不兼容。由接入方控制切换。

业务标识精确比较与大小写/空白/Unicode 变体敏感：不要用“大小写不敏感”的业务键期望去重。

### 7.2 C2：领取额度与下一次重试时间

- `max_attempts` 在创建时按“监听覆盖全局”解析并持久化；此后对外快照 `find`、监听上下文、领取、失败、租约恢复都以任务行值为准。修改 `deferx.retry.max-attempts` 只影响新任务。
- 初始/最大退避不持久化：每次决定重试时由作出本次 DB 状态变更的副本按当前监听逐项覆盖全局计算；找不到路由时仅使用该副本全局退避。滚动发布期间不同副本算出的下一次重试间隔可能不同，这是接受的设计取舍。
- 配置变更不会重新计算已提交的 `execute_at`，也不影响显式改期。
- 修改 `@DeferXListener` 的 `maxAttempts`/退避只影响新创建任务或后续重试计算，不能追溯改变已创建任务的 `max_attempts`。

## 8. 公开 API 速查（源码核验）

`deferx-core` 共 15 个公开契约：V1 原 11 个 + ADR-0019 新增 4 个（`DeferXTerminalFailureNotifier`、`DeferXTerminalFailureEvent`、`TerminalFailureCategory`、`TerminalFailureSubReason`）。以下签名与 `v0.2.0`（`2453784`，2026-12-30）源码核对：

```java
public interface DeferXScheduler {
    ScheduleResult schedule(Object event, Instant scheduledAt);
    ScheduleResult schedule(Object event, Instant scheduledAt, String remark);
    ScheduleResult schedule(Object event, Duration delay);
    ScheduleResult schedule(Object event, Duration delay, String remark);

    RescheduleResult reschedule(UUID taskId, Instant scheduledAt);
    RescheduleResult reschedule(Class<?> eventType, Object key, Instant scheduledAt);
    CancelResult cancel(UUID taskId);
    CancelResult cancel(Class<?> eventType, Object key);
    Optional<DeferXSnapshot> find(UUID taskId);
    Optional<DeferXSnapshot> find(Class<?> eventType, Object key);
}

public sealed interface ScheduleResult {
    record Created(UUID taskId) implements ScheduleResult {}
    record AlreadyExists() implements ScheduleResult {}
}

public enum RescheduleResult { RESCHEDULED, ALREADY_CLAIMED, ALREADY_FINISHED, NOT_FOUND }

public enum CancelResult { CANCELLED, ALREADY_CLAIMED, ALREADY_FINISHED, NOT_FOUND }

public enum ActiveTaskStatus { PENDING, PROCESSING }

public record DeferXSnapshot(
        UUID taskId, ActiveTaskStatus status, Instant scheduledAt, Instant executeAt,
        int attempts, int maxAttempts, String remark) {}
```

```java
@Retention(RetentionPolicy.RUNTIME)
@Target(ElementType.TYPE)
public @interface DeferXType { String value(); }

@Retention(RetentionPolicy.RUNTIME)
@Target({ElementType.RECORD_COMPONENT, ElementType.FIELD})
public @interface DeferXKey {}

@Retention(RetentionPolicy.RUNTIME)
@Target(ElementType.METHOD)
public @interface DeferXListener {
    int maxAttempts() default -1;
    String initialBackoff() default "";
    String maxBackoff() default "";
}

public interface DeferXContext {
    UUID taskId();
    int attempt();
    int maxAttempts();
}

public class NonRetryableDeferXException extends RuntimeException {
    public NonRetryableDeferXException(String message);
    public NonRetryableDeferXException(String message, Throwable cause);
}

@FunctionalInterface
public interface DeferXTerminalFailureNotifier {
    void onTerminalFailure(DeferXTerminalFailureEvent event);
}

public record DeferXTerminalFailureEvent(
        UUID taskId,
        String eventType,
        int attempts,
        int maxAttempts,
        TerminalFailureCategory category,
        TerminalFailureSubReason subReason,
        String lastError,
        Instant finishedAt) {}

public enum TerminalFailureCategory {
    NON_RETRYABLE, ATTEMPTS_EXHAUSTED, LEASE_EXPIRED_EXHAUSTED
}

public enum TerminalFailureSubReason {
    LISTENER, DECODE, ROUTE_MISSING, LEASE_EXPIRED
}
```

- `DeferXTerminalFailureEvent` 紧凑构造器校验：`taskId`、`eventType`、`category`、`subReason`、`finishedAt` 不能为 `null`，`attempts`、`maxAttempts` 不能为负；`lastError` 为已脱敏限长摘要，可为 `null`。
- `DeferXSnapshot` 是纯数据记录，`remark` 为可空 `String`（无备注时为 `null`）；`find` 返回 `Optional.empty()` 表示当前无活跃任务（终态或不存在），不返回历史。
- 调用错误语义（参数错误，写表前抛 `IllegalArgumentException`，不写任务表）：未注册事件类、错误的标识类型、无键事件却按键操作、非法时间、显式声明的业务标识为 `null`/超 512 UTF-8 字节/含 `U+0000`、`remark` 含 `U+0000` 等。注意：`remark=null` 合法（无备注）；超长 `remark` 按码点截断到前 255 个而不是报错；空串 `@DeferXKey` 合法且参与去重；未声明 `@DeferXKey` 才是无键。`deferx.enabled=false` 时所有入口（含 `find`）抛 `IllegalStateException`。
- 序列化与基础设施异常：`schedule` 中事件 JSON 序列化失败包装为 `IllegalStateException`（消息形如 `事件 JSON 序列化失败: <异常简单类名>`，原始 cause 保留），不伪装成参数错误或业务结果；消费端解码失败同样包装为 `IllegalStateException`（`事件 JSON 反序列化失败: ...` / `事件业务标识编码失败: ...` 等），由 Worker 按有界重试处理、不调用监听方法。数据库/连接/锁等异常保留原始异常向外传播，不伪装成 `AlreadyExists`、`NOT_FOUND` 等业务结果；在外层事务内捕获时需自行评估事务回滚语义。
- 结果以事务内 DB 裁决为准：不能在并发失败后把操作改指向“同键新建的任务”；按 ID 定位后的条件变更只针对该 ID。

## 9. Redis 三档接入（ADR-0021）

公开配置仍只有 19 项：连接参数不进 `deferx.redis.*`。四个公开类型都在 `deferx-spring-boot-autoconfigure`，不进 `deferx-core`。

**Tier 3（默认，约 90%）**：引入 `spring-boot-starter-data-redis`，容器里唯一或 `@Primary` 的 `RedisConnectionFactory` 即加速工厂。业务 Redis 与 DeferX 共用这一座。

**Tier 2（物理隔离）**：业务已有 Redis，还要给 DeferX 单独连一台，且**不能**把那座工厂再注册成 `RedisConnectionFactory` Bean（会挤掉 `RedisAutoConfiguration`）。

```java
@Bean
DeferXRedisConnectionProvider deferXRedisConnectionProvider() {
    RedisConnectionFactory isolated = /* 接入方自己 new 的 Lettuce/Jedis 工厂，不要 @Bean */;
    return DeferXRedisConnectionProvider.managed(isolated);
}
```

- `shared(factory)`：工厂已是容器 Bean 或由第三方 Starter 持有，DeferX 不初始化、不销毁。
- `managed(factory)`：DeferX 托管生命周期；**入参若已是容器 Bean 则启动失败**。只在 `deferx.enabled` 与 `deferx.redis.enabled` 都为 true 时初始化。
- `@Primary` 只留给业务侧的 `RedisConnectionFactory`，不能拿来在两个 Provider 之间消歧。

**Tier 1（无 Spring Data Redis）**：注册唯一 `DeferXRedisAcceleratorFactory`。可运行示范：[examples/redisun-accelerator-demo/](../../examples/redisun-accelerator-demo/)。

```java
@Bean
DeferXRedisAcceleratorFactory deferXRedisAcceleratorFactory(
        @Value("${demo.redis.address}") String address) {
    return target -> new RedisunDeferXAccelerator(address, target);
}
```

冲突快失败关键字：`需要唯一 DeferXRedisAcceleratorFactory`、`需要唯一 DeferXRedisConnectionProvider`、`不能同时注册 DeferXRedisAcceleratorFactory 与 DeferXRedisConnectionProvider`、`managed(...) 的工厂不得再注册为容器 Bean`。排障表见运维手册第 7 节。

## 10. 相关文档与验证边界

- 运维视角（建表权限、Redis 灰度/降级、`status=4` 人工复核、积压应急、启动失败排查、容量与选型）：[运维排障手册](operations-guide.md)。
- 指标、告警规则、Grafana 面板与只读 SQL：[观测资产包](observability/README.md)。
- 契约依据：[GLOSSARY.md](../../GLOSSARY.md) · [Java API 契约](../reviews/2026-12-23-java-api.md) · [V1 配置清单](../reviews/2026-12-23-v1-configuration.md) · [双库建表说明](../sql/2026-12-23-deferx-schema.md) · [最终失败运维边界](../reviews/2026-12-23-v1-failure-operations.md) · [双库积压与混沌实测](../reviews/2026-12-26-x86-64-backlog-and-chaos-benchmark.md) · [积压优化与复测](../reviews/2026-12-26-issue27-backlog-optimization-and-rebenchmark.md)。
- **已验证（VERIFIED）**：本文公开签名、配置默认值/校验、状态与重试语义已逐项对照基线源码；19 项配置与配置清单对照；文档内链接可解析；示例引用依赖的接口存在。
- **未验证（NOT VERIFIED）**：本文示例代码未作为独立工程编译运行（订单关单示范见 [V1 验收报告](../reviews/2026-12-25-issue16-v1-acceptance.md)；redisun 示范见 [ADR-0021 核验记录](../reviews/2026-12-29-redis-spi-and-redisun-verification.md)）；真实业务接入后的幂等实现、容量与告警阈值需按接入方业务实测确定。
