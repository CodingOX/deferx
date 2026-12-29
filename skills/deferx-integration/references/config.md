# 配置、公开 API 与状态

V1 固定这些契约。审查时用本文件对照，不要引用 Starter 内部类，也不要编造第 20 项配置。

## 1. 19 项配置

前缀 `deferx`，环境变量 `DEFERX_`。全部可省略（走默认，纯 DB）。按实例生效，不热更新。非法值启动失败。

| # | 键 | 默认 | 要点 |
| --- | --- | --- | --- |
| 1 | `deferx.enabled` | `true` | `false` 时 Bean 仍可注入，调用抛 `IllegalStateException`；不探测 DB/Redis、不扫监听、不启后台线程 |
| 2 | `deferx.redis.enabled` | `false` | 仅显式 `true` 才启用加速；无可用 Redis 接入源（缺依赖且无 AcceleratorFactory / Factory·Provider 冲突 / 前缀无效）则启动失败；运行中掉线走 DB 兜底 |
| 3 | `deferx.redis.prefix` | 可自动生成 `deferx:<环境>:<应用名>` | 显式非空优先；否则要 `spring.application.name` + 唯一 profile 匹配 `[A-Za-z0-9._-]+`。ZSET `<prefix>:queue`，频道 `<prefix>:wake`。同组副本必须一致，滚动期间不改名 |
| 4 | `deferx.worker.enabled` | `true` | `false` 只关本实例领取/恢复，调度 API 仍可用 |
| 5 | `deferx.worker.concurrency` | `4` | 每实例执行槽，`>= 1`。满载不预领 |
| 6 | `deferx.worker.scan-interval` | 纯 DB / Redis 异常 `1s`；Redis 正常 `10s` | 未配置随模式变；显式值同时覆盖两种模式 |
| 7 | `deferx.worker.recovery-interval` | `5s` | 过期租约恢复周期，`>= 1ms` |
| 8 | `deferx.worker.shutdown-timeout` | `20s` | 优雅关停等待，`>= 0`。进程关闭预算应更长 |
| 9 | `deferx.execution.lease-duration` | `30s` | 单次领取租约，`>= 1ms` |
| 10 | `deferx.execution.renew-interval` | `10s` | 续租间隔，应明显小于租约；Starter **不会**自动纠正过大间隔 |
| 11 | `deferx.execution.max-duration` | `5m` | 本轮执行上限，须 `>= lease-duration`；到期不强制中断业务线程 |
| 12 | `deferx.retry.max-attempts` | `5` | 含首次。创建时写入任务行，之后不随配置变 |
| 13 | `deferx.retry.initial-backoff` | `10s` | 正时长且 `<= max-backoff` |
| 14 | `deferx.retry.max-backoff` | `1m` | 封顶指数、无抖动。默认四次退避 10s/20s/40s/60s |
| 15 | `deferx.cleanup.enabled` | `true` | 只控制本实例是否清过期终态 |
| 16 | `deferx.cleanup.interval` | `1h` | 每轮结束后的等待，不是保留期 |
| 17 | `deferx.cleanup.success-retention` | `30d` | 成功终态保留，`>= 1ms` |
| 18 | `deferx.cleanup.cancelled-retention` | `30d` | 取消终态保留 |
| 19 | `deferx.cleanup.failed-retention` | `30d` | 最终失败保留；可 `never`。非法/小于 1ms 启动失败 |

监听级覆盖（不是第 20 项全局配置）：`@DeferXListener(maxAttempts, initialBackoff, maxBackoff)`。`maxAttempts=-1` / 退避空串 = 继承全局。显式值必须合法，否则注册期启动失败。

退避在**每次决定重试时**按当前副本监听配置计算，不回写已提交的 `execute_at`。额度上限用创建时落库的 `max_attempts`。

清理只删超保留期的 `status IN (2,3,4)`。单轮内部扫描预算 5,000 行、单批 100 行，不是公开配置。多副本清理不分区，吞吐不能按副本数相乘。缩短保留期不会提高清理能力。

不存在的键（审查遇立即 `BLOCK`）：`deferx.cleanup.batch-size`、`deferx.datasource.*`、`deferx.notification.enabled` 等。连接池用 `spring.datasource.hikari.*`。

## 2. 15 个公开契约

包名 `io.github.codingox.deferx`。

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

@DeferXType("stable.name")   // 类型上，值是稳定路由名
@DeferXKey                   // 记录组件或字段；最多一个
@DeferXListener              // 方法上；maxAttempts 默认 -1，退避默认空串

public interface DeferXContext {
    UUID taskId();
    int attempt();      // 从 1 起
    int maxAttempts();  // 创建时冻结
}

public class NonRetryableDeferXException extends RuntimeException { /* 两个构造器 */ }

@FunctionalInterface
public interface DeferXTerminalFailureNotifier {
    void onTerminalFailure(DeferXTerminalFailureEvent event);
}

public record DeferXTerminalFailureEvent(
        UUID taskId, String eventType, int attempts, int maxAttempts,
        TerminalFailureCategory category, TerminalFailureSubReason subReason,
        String lastError, Instant finishedAt) {}

public enum TerminalFailureCategory {
    NON_RETRYABLE, ATTEMPTS_EXHAUSTED, LEASE_EXPIRED_EXHAUSTED
}
public enum TerminalFailureSubReason {
    LISTENER, DECODE, ROUTE_MISSING, LEASE_EXPIRED
}
```

- `find` 只返回活跃快照，不含 payload / 租约 / `claimToken`。空 = 当前无活跃任务。
- `remark=null` 合法；超长按码点截到 255，不报错；含 `U+0000` 报错。
- 按键 API 的标识类型必须与声明一致；报错应能区分 expected / actual / eventType。
- `deferx.enabled=false` 时上述入口全部抛 `IllegalStateException`。
- 时间窗口：`1000-01-01T00:00:00Z`～`9999-12-31T23:59:59Z`。

## 2.1 可选 Redis SPI（autoconfigure，4 个类型）

包名 `io.github.codingox.deferx.autoconfigure`。不是第 16–19 个 core 契约，也不新增配置。默认接入不需要它们。

- `DeferXRedisAcceleratorFactory` / `DeferXRedisAccelerator` / `DeferXRedisTarget`：原生加速，零 Spring Data Redis。
- `DeferXRedisConnectionProvider`：`shared(factory)` / `managed(factory)`。**字节码引用 Spring Data Redis**，无该依赖的工程不要引用它，只用上面三个 `DeferXRedisAccelerator*`。

解析顺序（仅 `deferx.enabled=true` 且 `deferx.redis.enabled=true`）：唯一 Factory → 唯一 Provider → 唯一或 `@Primary` 的 `RedisConnectionFactory`。Factory / Provider 多于 1 个或两类并存快失败；`@Primary` 不消歧 SPI，只留给业务侧工厂。

`managed(...)` 的工厂不得再注册为容器 Bean（会启动失败，且挤掉 `RedisAutoConfiguration`）；已是容器 Bean 的走 `shared(...)`。业务 `RedisConnectionFactory` 可以和 Tier 1 共存。

`subscribeWake`：实现方抛异常才由框架每 1s 重试；句柄返回后重连归实现方，**重新订阅成功后须回调 `onSubscribed`**。

## 3. 状态与几种 ID

| `status` | 含义 | 是否占用业务标识 |
| --- | --- | --- |
| 0 PENDING | 待执行（含退避等待） | 是 |
| 1 PROCESSING | 处理中，持有租约 | 是 |
| 2 SUCCESS | 成功终态 | 否 |
| 3 CANCELLED | 取消终态 | 否 |
| 4 FAILED | 最终失败（逻辑死信） | 否 |

| 名称 | 是什么 | 不要当成 |
| --- | --- | --- |
| `event_type` | `@DeferXType` 稳定名 | Java 类名 |
| 业务标识 | `@DeferXKey` 的值 | 任务 ID |
| `taskId` | 一条任务的 UUIDv7，跨重试不变 | 业务单号 |
| `claimToken` | 本轮领取 UUIDv4 | 幂等键 |

终态后清空 `active_key`，同键可再创建**新**任务（新 `taskId`）。

## 4. 容量对照（审查用，不是 SLA）

公开复测环境：4 vCPU / 15 GiB 共享机，双副本 × 每副本 8 槽，零业务耗时监听。万级 keyed 同秒到期排空大约：纯 DB MySQL **359**/PostgreSQL **497** 条/s；开 Redis 约 **512** / **739** 条/s。Hikari `20`、清理假想上限 `5,000` 候选/轮 × 默认 `1h` ≈ 12 万行/天，都只是该测试点。真实容量 = 接入方用自己的监听器在目标库压出来的数。中小流量用纯 DB；多副本同秒万级洪峰再考虑 Redis。
