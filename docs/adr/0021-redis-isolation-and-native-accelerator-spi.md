# Redis 物理隔离与原生加速 SPI（三档接入）

2026-12-29 · **已确认（阶段一已落地；阶段二 redisun 示范已实测，含已披露的 NOT VERIFIED）**。核验见 [2026-12-29-redis-spi-and-redisun-verification.md](https://github.com/CodingOX/deferx/blob/v0.2.0/docs/reviews/2026-12-29-redis-spi-and-redisun-verification.md)。补充并局部修订 [ADR-0009](./0009-optional-redis-and-failure-policy.md)，沿用 [ADR-0013](./0013-application-resource-isolation.md) 的前缀隔离。不修改双库 DDL、五态模型、19 项公开配置、`deferx-core` 既有 15 个公开契约，以及默认纯 DB / 默认复用宿主唯一 `RedisConnectionFactory` 的运行时语义。详细草案与阶段验收清单见 [设计草案](https://github.com/CodingOX/deferx/blob/v0.2.0/docs/reviews/2026-12-29-redis-isolation-and-native-spi-draft.md)。

默认路径仍是：显式 `deferx.redis.enabled=true` 后复用容器唯一（或 `@Primary`）`RedisConnectionFactory`。多 Redis 源、业务与 DeferX 拆实例、以及类路径不含 Spring Data Redis 的原生客户端，改为三档公开接缝，禁止把 40+ 项连接参数搬进 `deferx.redis.*`，也禁止用第二个 `RedisConnectionFactory` Bean 去挤掉 Spring Boot `RedisAutoConfiguration`。

## 决策

采用 **「原生加速 SPI > 专用隔离提供器 > 宿主唯一工厂复用」** 三档接入，公开类型共 4 个，全部放在 `deferx-spring-boot-autoconfigure` 的 `io.github.codingox.deferx.autoconfigure` 包（不进 `deferx-core`）：

| 档 | 公开类型 | 何时用 |
| --- | --- | --- |
| Tier 1 | `DeferXRedisTarget` + `DeferXRedisAccelerator` + `DeferXRedisAcceleratorFactory` | 无 Spring Data Redis，或要用裸 Jedis / 原生 Redisson / 自研 SDK / `redisun` 等 |
| Tier 2 | `DeferXRedisConnectionProvider` | 业务已有 Redis，还要给 DeferX 单独实例；或宿主有多套工厂时显式指定 |
| Tier 3 | 无新类型 | 90% 单 Redis 应用：继续 `getIfUnique()` / `@Primary` |

`DeferXRedisAccelerator*` **零** `org.springframework.data.redis.*` 引用。`DeferXRedisConnectionProvider` 引用 `RedisConnectionFactory`，仅在类路径存在 Spring Data Redis 时由隔离配置类加载；顶层 `DeferXAutoConfiguration` 不得直接 import Redis 类型。

### 对 ADR-0009 的局部修订（必须写明，不是纯扩展）

ADR-0009 原文「启用时复用已有工厂，不新建独立连接池或另设连接参数」对 **Tier 3 默认路径仍然成立**。本决策只在接入方显式调用 `DeferXRedisConnectionProvider.managed(...)` 时允许 DeferX 托管一座独立工厂；连接参数仍由接入方在自己的 `@Bean` 里构造，不进入 `deferx.redis.*`。

`deferx.redis.enabled=true` 且类路径缺少 `RedisConnectionFactory` 时，不再一律启动失败：存在唯一 `DeferXRedisAcceleratorFactory` Bean 则走 Tier 1；否则仍快失败，并提示可引入 `spring-boot-starter-data-redis`、提供该 Factory Bean，或关闭开关。

### 公开契约

```java
public record DeferXRedisTarget(String prefix, String queueKey, String wakeChannel) {}

public interface DeferXRedisAccelerator extends AutoCloseable {
    void enqueue(UUID taskId, long executeAtEpochMillis);
    List<UUID> popDue(long cutoffEpochMillis, int batch);
    Long headEpochMillis();
    void remove(UUID taskId);
    AutoCloseable subscribeWake(Runnable onWake, Runnable onSubscribed);
    @Override
    default void close() {}
}

@FunctionalInterface
public interface DeferXRedisAcceleratorFactory {
    DeferXRedisAccelerator create(DeferXRedisTarget target);
}

public final class DeferXRedisConnectionProvider {
    public static DeferXRedisConnectionProvider shared(RedisConnectionFactory connectionFactory);
    public static DeferXRedisConnectionProvider managed(RedisConnectionFactory connectionFactory);
    public RedisConnectionFactory connectionFactory();
    public boolean isManaged();
}
```

ZSET 成员必须是 `UUID.toString()` 的 canonical 形式；`queueKey = prefix + ":queue"`，`wakeChannel = prefix + ":wake"`，前缀解析规则仍是 ADR-0013。`enqueue` 仅在队列从空变非空或新分值早于原队头时 PUBLISH；`popDue` 不得移除未到期成员；`remove` 成员不存在时幂等；`headEpochMillis` 队空返回 `null`。

内部 `DeferXRedisIndex` 仍是 Spring Data 路径的包内接缝，**不升为公开类型**。Tier 1 由内部适配器把 `DeferXRedisAccelerator` 接到该接缝；Lua 实现不直接实现公开 Accelerator。

SPI 暴露这 5 个业务原语，不暴露裸 `eval` / `subscribe`：后者会把「必须 Lua」写进公开契约，且各客户端 `eval` 返回类型差一截。

### 解析优先级与冲突

仅当 `deferx.enabled=true` 且 `deferx.redis.enabled=true` 时解析；任一关闭则零探测、零建连，`managed(...)` 不初始化。

1. 先解析 `DeferXRedisTarget`（ADR-0013：显式 `deferx.redis.prefix` 优先，否则唯一 profile + 合法应用名；否则快失败）。
2. 统计 `DeferXRedisAcceleratorFactory` 与 `DeferXRedisConnectionProvider` 的 Bean 数（不含业务自己的 `RedisConnectionFactory`）：
   - 任一类多于 1 个 → **启动快失败**，列出候选 Bean 名。**不用 `@Primary` 在 SPI / Provider 之间消歧**；`@Primary` 只用于 Tier 3 的业务 `RedisConnectionFactory`。
   - 两类同时存在（各至少 1 个）→ **启动快失败**，禁止按优先级静默吞掉其中一个。
3. 唯一 Factory → Tier 1：`create(target)` 返回 `null` 则快失败；完全跳过 Spring Data 类路径检查与工厂查找；允许容器里同时存在业务 `RedisConnectionFactory`。
4. 无 Factory 时：类路径无 `RedisConnectionFactory` → 快失败（提示见上）。有唯一 Provider → Tier 2。无 Provider → Tier 3 取唯一或 `@Primary` 的 `RedisConnectionFactory`；缺失或歧义则快失败，提示用 `@Primary` 或注册 Provider。

主故事是「业务已有 Redis，还要给 DeferX 单独连一台」。业务自己不用 Redis 时，exclude `RedisAutoConfiguration` 再挂唯一工厂仍可走 Tier 3；`managed()` 只是让这条路不必把工厂注册成 `RedisConnectionFactory` Bean。

### `shared` / `managed` 生命周期

- Spring 已管理该工厂（容器 Bean、第三方 Starter 持有的客户端）→ 只能 `shared()`。DeferX 不 `afterPropertiesSet` / `start` / `stop` / `destroy`。
- DeferX 新建、且**不得再注册为容器 Bean** 的工厂 → 才能 `managed()`。仅在 `deferx.enabled=true` 且 `deferx.redis.enabled=true` 时初始化；关停在 Worker、订阅与索引通道全部退出之后。
- 若能判定 `managed(...)` 的入参已是容器 Bean → **启动快失败**，不得在关停时拆掉业务客户端。
- 初始化：先 `InitializingBean.afterPropertiesSet()`（若有），再对未运行的 `Lifecycle` 调 `start()`。销毁：先停运行中的 `Lifecycle`，再 `DisposableBean.destroy()`，否则 `AutoCloseable.close()`。
- 跨 Boot 3.0～3.5 兼容上述回调；`shared` 工厂绝不被销毁。

### `subscribeWake` 重试所有权（单一）

DeferX 只在 `deferx.worker.enabled=true` 时调用 `subscribeWake`。契约：

1. `subscribeWake` 是一次订阅尝试：成功则返回句柄，失败则抛 `RuntimeException`。**只有抛异常时** DeferX 才每 1s 重试调用；不阻断启动。
2. 句柄返回后，断线重连由实现方在句柄生命周期内完成，并在重新订阅成功时回调 `onSubscribed`。DeferX **不再**对已返回的句柄套第二圈 `subscribeWake`。
3. 实现方禁止在 `subscribeWake` 内部对「尚未返回句柄」的建连做无退避空转；客户端自带的重连（如 Redisson、带退避的 Pub/Sub）必须发生在句柄返回之后。
4. 回调带世代校验，异常必须被 DeferX 吞掉，不得打回客户端 I/O 线程；关停后迟到回调丢弃。`worker.enabled=false` 的纯生产者不订阅。

命令超时仍由 DeferX 用与现网一致的有界通道包裹（发现 150ms / 写入 500ms、4 线程、256 队列），SPI 实现不必自造预算。`task.cancel(false)` 放弃的是等待，不是保证底层调用已被中断；黑洞网络的影响限制在加速层，Worker 熔断回 DB 兜底。

afterCommit 同步 Redis 索引（PENDING 则 ZADD 当前 `execute_at`，否则 ZREM）对三档都生效；无法注册 afterCommit 则跳过 Redis、由 DB 兜底。断连期漏写不回填。

## 拒绝的方案

- **只停留在唯一 `RedisConnectionFactory`**：多源与物理隔离无解。
- **Starter 自管全套 `deferx.redis.host/port/...`**：配置黑洞，且自带客户端易与企业底座版本冲突。
- **`@DeferXRedisConnectionFactory` 标在 `RedisConnectionFactory` Bean 上**：第二个工厂 Bean 会让 `RedisAutoConfiguration` 的 `@ConditionalOnMissingBean(RedisConnectionFactory.class)` 退让，挤掉业务自动装配；第三方工厂也贴不上注解；仍接不住非 Spring 客户端。
- **默认客户端换成 `redisun`**：无 Sentinel / Cluster，不牺牲现网 Lettuce / Redisson 成熟度。

## 代价与边界

- 公开契约从「autoconfigure 几乎无 SPI」变成 4 个类型；RC1 前可改名，发版后按向后兼容约束。
- `DeferXRedisConnectionProvider` 的字节码依赖 Spring Data Redis；无该依赖的应用不得引用该类，只注册 `DeferXRedisAcceleratorFactory`。
- 原生 SPI 的 Cluster / Sentinel / 托管代理 Lua 路由仍是 `NOT VERIFIED`；单机 Redis 6.2 不能外推。
- `smartboot/redisun` **不是** Starter 运行时或 autoconfigure 测试依赖。阶段二用 `examples/` 独立示范工程验证 Tier 1（`scope` 不得进入主模块 POM）；主矩阵不把无 Cluster 的客户端当 CI 门禁。
- 不保证 SPI 实现自己的连接池、ACL、TLS 或拓扑正确；框架保证的是档位选择、前缀、超时预算、订阅重试边界、关停顺序与 DB 兜底。

## 实现分期（确认后的工程顺序，不是新的产品决策）

1. **阶段一（已落地）**：落地 4 个公开类型、三档解析、冲突快失败、`BoundedDeferXRedisIndex` 抽取、`SpiDeferXWakeSubscription`、managed 生命周期；L1 覆盖三档与冲突；不改 19 项配置与 `deferx-core`。
2. **阶段二（已实测）**：`examples/redisun-accelerator-demo/` + 真容器断连恢复；核验记录见 [2026-12-29-redis-spi-and-redisun-verification.md](https://github.com/CodingOX/deferx/blob/v0.2.0/docs/reviews/2026-12-29-redis-spi-and-redisun-verification.md)，原始日志不入仓。已测断连期间 DB 兜底零丢失，以及 `CLIENT KILL TYPE pubsub` 后 NUMSUB 归零再恢复加速（双库场景 4，scan-interval=10s 下 due-now 亚秒完成）。
