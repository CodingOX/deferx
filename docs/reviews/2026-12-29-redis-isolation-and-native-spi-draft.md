# DeferX · Redis 隔离接入与原生加速 SPI 设计草案

2026-12-29 · **已确认（阶段一已落地；阶段二 redisun 示范已实测，含已披露的 NOT VERIFIED）**。核验见 [2026-12-29-redis-spi-and-redisun-verification.md](2026-12-29-redis-spi-and-redisun-verification.md)。配套决策见 [ADR-0021](../adr/0021-redis-isolation-and-native-accelerator-spi.md)；三档一起进。补充并局部修订 [ADR-0009](../adr/0009-optional-redis-and-failure-policy.md)，沿用 [ADR-0013](../adr/0013-application-resource-isolation.md) 的前缀隔离。不修改双库 DDL、五态模型、19 项公开配置清单、`deferx-core` 既有 15 个公开契约，以及既有默认纯 DB / 默认复用宿主唯一 `RedisConnectionFactory` 的运行时语义。

---

## 1. 背景与现状诊断

在复核 DeferX 当前 Redis 接入机制与企业级框架兼容性时，确认现有实现具备以下基础能力，但也暴露出明确边界与短板：

### 1.1 现状能力（已落地）

- **上层模板与序列化已隔离**：`LuaDeferXRedisIndex` 基于 `RedisConnectionFactory` 内部私有构造 `StringRedisTemplate`，不复用业务侧 `RedisTemplate`、自定义序列化器或缓存框架封装；命令调用受有界执行通道约束（发现 `150ms`、写入 `500ms` / 4 线程 / 256 队列）。
- **Redisson 组合框架已透明分流**：`DeferXRedisWakeSubscriptionFactory` 按继承链类名识别 `RedissonConnectionFactory`，自动切到 `RedissonDeferXWakeSubscription` 走原生 `RedissonClient.getTopic(channel, StringCodec.INSTANCE)`，规避 `redisson-spring-data` 在 `RedisMessageListenerContainer` 上的 NPE 死循环缺陷。
- **断线兜底与 Lettuce 重连已验证**：启动离线、运行中断连及容器暂停黑洞下自动熔断退回 DB 兜底（默认从 `10s` 切至 `1s` 扫描，任务零丢失）；订阅恢复确认（`signalRedisSubscribed`）会立即解除退避并主动重查队头（单机 Redis 6.2 + Lettuce 已通过 `#10` 真容器验收）。

### 1.2 现状短板（本次改造动因）

1. **无法实现“业务 Redis 与 DeferX Redis 物理隔离”**：
   `DeferXAutoConfiguration` 当前写死 `beans.getBeanProvider(RedisConnectionFactory.class).getIfUnique()`。当业务与 DeferX 需要分别连接不同 Redis 实例，或宿主存在多套 `RedisConnectionFactory`（如业务缓存库 + 限流库）时，要么启动报歧义错误，要么被迫共用 `@Primary` 工厂，无法拆开。
2. **业务不用 Redis 时被迫污染全局配置**：
   若业务本身不使用 Redis、仅希望为 DeferX 启用低延迟唤醒，当前只能配置 Spring 全局 `spring.data.redis.*` 暴露出全局 `RedisConnectionFactory` Bean，连带触发业务容器内的 `RedisTemplate` / Actuator 健康检查装配。
3. **强绑定 Spring Data Redis，无法接入原生/冷门/自研客户端**：
   当接入方使用非 Spring Data Redis 体系的原生客户端（例如基于 `smart-socket` 的轻量客户端 `smartboot/redisun`、裸 `JedisPool`、未暴露 `RedisConnectionFactory` 的原生 `RedissonClient`，或企业内部自研 Redis SDK）时，因缺少 `RedisConnectionFactory` 适配层而无法接入。
4. **已知未实测边界**：
   Redisson 路径目前仅完成 L1 首次注册失败重试与单机正常端到端容器测，尚未补跑运行期停机/暂停容器的真容器断连重连回归；Jedis 与 Cluster/Sentinel 拓扑仍标记为 `NOT VERIFIED`。

---

## 2. 方向、目标与非目标

### 2.1 演进方向

采用 **“三档分层接入（原生加速 SPI > 专用隔离提供器 > 宿主唯一工厂复用）”** 的向后兼容架构：

- 保留 90% 单 Redis Spring Boot 项目的**零配置默认复用**体验；
- 为 10% 多 Redis 源 / 业务与框架物理隔离场景提供**不干扰 `RedisAutoConfiguration` 的专用隔离提供器**；
- 为原生 / 冷门（如 `smartboot/redisun`）/ 企业自研客户端提供**零 Spring Data Redis 依赖的最小公开 SPI**，并由 DeferX 统一兜底超时预算、异步订阅重试、回调隔离与 DB 兜底。

### 2.2 目标

1. 在 `deferx-spring-boot-autoconfigure` 定义并落地一套清晰、最小、无法误用的公开隔离与 SPI 契约（共 4 个公开类型）。
2. 解决业务依赖 Spring Boot 默认 `RedisAutoConfiguration` 时，为 DeferX 单独新建 Redis 连接会挤掉业务自动装配的陷阱。
3. 允许类路径完全不含 `spring-data-redis` 的项目，通过自定义 `DeferXRedisAcceleratorFactory` Bean 启用 `deferx.redis.enabled=true`。
4. 统一 `deferx.redis.prefix`（ADR-0013）与命令超时/订阅重试/关停顺序护栏，使 SPI 实现者无需重复造轮子。
5. 分阶段推进：先打牢核心契约、L1/L2 测试与文档，再基于 SPI 完成 `smartboot/redisun` 真实端到端验证。

### 2.3 非目标（刻意不做）

- **不修改 `deferx-core`**：`deferx-core` 严格保持 15 个纯领域契约，零 Spring / 零 Redis / 零基础设施感知。
- **不新增第 20 项公开配置**：仍严格保持 19 项配置；不把 `host/port/password/cluster/sentinel/ssl` 等 40+ 项 Redis 客户端连接参数搬进 `deferx.redis.*`。
- **不引入新的 Starter 强制传递依赖**：`deferx-spring-boot-starter` 依赖树继续保持零 `spring-data-redis`、零 `redisson`、零 `redisun`；`redisun` 仅在阶段二作为测试范围验证依赖。
- **不替换底层默认客户端为 `redisun`**：不牺牲 Cluster/Sentinel 生态与生产成熟度。
- **不修改 DB 真相源与调度契约**：双库 DDL、五态模型、C1/C2/C3、W-01~W-03 语义及“断连期漏写索引不回填、由 DB 兜底消化”的原则均不变。

---

## 3. 方案对比与选型理由

| 方案 | 核心做法 | 优点 | 缺陷与取舍结论 |
| --- | --- | --- | --- |
| **路线 A（现状）** | 仅复用容器唯一 `RedisConnectionFactory` | 最轻量，零额外 API | 多 Redis 源与物理隔离死胡同；非 Spring 客户端完全无法接入。**不继续停留于此**。 |
| **路线 B（全自管连接）** | Starter 自带客户端并在 `deferx.redis.*` 维护全套连接配置 | 与宿主框架彻底无关 | 配置黑洞（单机/哨兵/集群/TLS/ACL/连接池 40+ 项），且自带 Netty/客户端极易与企业底座版本冲突。**不采用**。 |
| **路线 C1（注解限定符）** | 仅增加 `@DeferXRedisConnectionFactory` 标在 `RedisConnectionFactory` Bean 上 | 贴合 `@QuartzDataSource` 习惯 | **隐蔽陷阱**：业务靠 `RedisAutoConfiguration`（`@ConditionalOnMissingBean(RedisConnectionFactory.class)`）装配时，注册第二个 `RedisConnectionFactory` Bean 会直接把业务自动装配挤掉；第三方 Starter 注册的工厂也无法贴注解；且依然无法支持 `redisun` 等非 Spring 客户端。**不采用**。 |
| **最终方案（Tier 1 SPI + Tier 2 Provider + Tier 3 默认复用）** | `DeferXRedisAcceleratorFactory`（原生 SPI） + `DeferXRedisConnectionProvider`（非 `RedisConnectionFactory` 包装） + 默认复用宿主唯一工厂 | 覆盖 100% 场景：零配置开箱、物理隔离不挤掉 `RedisAutoConfiguration`、支持 `redisun` 等任意原生客户端、零配置膨胀、零驱动冲突 | 增加 4 个位于 `autoconfigure` 包的轻量公开类型，语义清晰、边界明确。**采用**。 |

---

## 4. 详细设计方案

### 4.1 模块与包归属

- **模块**：`deferx-spring-boot-autoconfigure`
- **包名**：`io.github.codingox.deferx.autoconfigure`（与 `DeferXAutoConfiguration`、`DeferXProperties` 同包，避免跨 JAR 同包拆分 `io.github.codingox.deferx`）。
- **类加载边界**：
  - `DeferXRedisTarget`、`DeferXRedisAccelerator`、`DeferXRedisAcceleratorFactory`：**零 `org.springframework.data.redis.*` 引用**。
  - `DeferXRedisConnectionProvider`：引用 `org.springframework.data.redis.connection.RedisConnectionFactory`，仅在类路径存在 Spring Data Redis 时由隔离配置类加载；顶层 `DeferXAutoConfiguration` 严禁直接 import。

### 4.2 公开 API 契约

#### Tier 1：原生加速 SPI（零 Spring Data Redis 依赖）

```java
package io.github.codingox.deferx.autoconfigure;

/**
 * DeferX 按 ADR-0013 解析完成的 Redis 隔离命名目标。
 *
 * @param prefix      隔离前缀（显式 deferx.redis.prefix 或自动解析的 deferx:<profile>:<app>）
 * @param queueKey    任务到期 ZSET 键名（{@code prefix + ":queue"}）
 * @param wakeChannel 唤醒通知 Pub/Sub 频道名（{@code prefix + ":wake"}）
 */
public record DeferXRedisTarget(String prefix, String queueKey, String wakeChannel) {
}
```

```java
package io.github.codingox.deferx.autoconfigure;

import java.util.List;
import java.util.UUID;

/**
 * 原生/自定义 Redis 加速实现契约（零 Spring Data Redis 依赖）。
 *
 * <p>DeferX 外层统一提供有界命令等待预算、异常隔离、Worker 熔断退避及 DB 兜底，
 * 实现方只需聚焦底层的 ZSET 索引操作与 Pub/Sub 唤醒订阅。</p>
 */
public interface DeferXRedisAccelerator extends AutoCloseable {

    /**
     * DB 提交后写入到期索引；仅当队列从空变非空或新分值早于原队头时，向 wakeChannel 发布唤醒消息。
     */
    void enqueue(UUID taskId, long executeAtEpochMillis);

    /**
     * 原子查询并移除分值 {@code <= cutoffEpochMillis} 的至多 {@code batch} 个成员；
     * 未到期成员不得移除，无到期成员返回空列表。
     */
    List<UUID> popDue(long cutoffEpochMillis, int batch);

    /**
     * 读取当前 ZSET 队头最小分值（epoch 毫秒）；队列为空返回 {@code null}。
     */
    Long headEpochMillis();

    /**
     * 从 ZSET 移除指定任务成员；成员不存在时幂等返回。
     */
    void remove(UUID taskId);

    /**
     * 启动唤醒频道订阅（仅 {@code deferx.worker.enabled=true} 时由 DeferX 后台生命周期线程调用）。
     *
     * <p>契约要求：
     * 1. 收到频道消息时回调 {@code onWake.run()}；
     * 2. 首次订阅成功以及断线重连后重新订阅成功时回调 {@code onSubscribed.run()}，
     *    以便 DeferX 解除退避并主动重查队头；
     * 3. {@code subscribeWake} 是一次订阅尝试：成功返回句柄，失败抛 {@link RuntimeException}。
     *    只有抛异常时 DeferX 才每 1s 重试调用，不阻断启动。句柄返回后的断线重连由实现方在句柄
     *    生命周期内完成，并在重新订阅成功时回调 {@code onSubscribed}；DeferX 不再对已返回的句柄
     *    套第二圈 {@code subscribeWake}。禁止在返回句柄前做无退避空转建连；
     * 4. 返回的句柄在应用关停时由 DeferX 调用 {@link AutoCloseable#close()} 退订。</p>
     */
    AutoCloseable subscribeWake(Runnable onWake, Runnable onSubscribed);

    /**
     * 释放加速实现持有的私有连接/资源（在 DeferX Worker、订阅与索引通道全部关闭后调用）。
     * 若复用外部共享客户端，保持空实现即可。
     */
    @Override
    default void close() {
    }
}
```

```java
package io.github.codingox.deferx.autoconfigure;

/**
 * 自定义 Redis 加速工厂 SPI。
 *
 * <p>容器内存在唯一该类型 Bean 且 {@code deferx.redis.enabled=true} 时生效，
 * 优先于 {@link DeferXRedisConnectionProvider} 与默认 {@code RedisConnectionFactory}，
 * 且不要求类路径引入 {@code spring-data-redis}。</p>
 */
@FunctionalInterface
public interface DeferXRedisAcceleratorFactory {

    /**
     * 基于 DeferX 解析好的隔离命名目标创建加速实例（不得返回 {@code null}）。
     */
    DeferXRedisAccelerator create(DeferXRedisTarget target);
}
```

#### Tier 2：Spring Data Redis 物理隔离提供器

```java
package io.github.codingox.deferx.autoconfigure;

import org.springframework.data.redis.connection.RedisConnectionFactory;

/**
 * DeferX 专用 Spring Data {@link RedisConnectionFactory} 提供器。
 *
 * <p>本类刻意不实现 {@link RedisConnectionFactory} 接口，确保注册为 Spring Bean 时不会触发
 * Spring Boot {@code RedisAutoConfiguration} 的 {@code @ConditionalOnMissingBean(RedisConnectionFactory.class)}
 * 退让，也不会干扰业务侧 {@code RedisTemplate} 注入或 Actuator 健康检查。</p>
 */
public final class DeferXRedisConnectionProvider {

    /**
     * 借用容器或第三方框架已管理生命周期的工厂（例如多源 Redis 中按 {@code @Qualifier} 选中的 Bean，
     * 或与业务共享的 {@code RedissonConnectionFactory}）。DeferX 不初始化也不销毁该工厂。
     */
    public static DeferXRedisConnectionProvider shared(RedisConnectionFactory connectionFactory);

    /**
     * 托管专供 DeferX 新建的独立工厂（例如 {@code new LettuceConnectionFactory(...)}）。
     * 仅在 {@code deferx.enabled=true} 且 {@code deferx.redis.enabled=true} 时由 DeferX 初始化，
     * 关停时在 DeferX 全部组件退出后再执行销毁；禁用时零初始化、零网络探测。
     */
    public static DeferXRedisConnectionProvider managed(RedisConnectionFactory connectionFactory);

    public RedisConnectionFactory connectionFactory();

    public boolean isManaged();
}
```

### 4.3 三档解析优先级与冲突快失败规则

仅当 `deferx.enabled=true` 且 `deferx.redis.enabled=true` 时触发解析（`deferx.enabled=false` 或 `deferx.redis.enabled=false` 时零探测、零建连，`managed(...)` 不会初始化）：

1. **前置校验（前缀 + 冲突检测）**：
   - 先解析 `DeferXRedisTarget`（沿用 ADR-0013：显式 `deferx.redis.prefix` 优先，其次 `spring.application.name` + 唯一激活 profile，非法则启动快失败）。
   - 检查容器中 `DeferXRedisAcceleratorFactory` 与 `DeferXRedisConnectionProvider` 的 Bean 数（不含业务自己的 `RedisConnectionFactory`）：
     - 任一类多于 1 个 → **启动快失败**并列出候选 Bean 名。**不用 `@Primary` 在 SPI / Provider 之间消歧**；`@Primary` 只用于 Tier 3 的业务 `RedisConnectionFactory`。
     - 两类同时存在（各至少 1 个）→ **启动快失败**（禁止按优先级静默吞掉其中一个，提示二选一）。
2. **Tier 1（原生 SPI 优先）**：
   - 存在唯一 `DeferXRedisAcceleratorFactory` → 调用 `create(target)`（返回 `null` 则快失败）；
   - 完全跳过 `spring-data-redis` 类路径检查与 `RedisConnectionFactory` 查找；
   - 允许容器内同时存在业务自己的 `RedisConnectionFactory`（互不干扰）。
3. **Tier 2（Spring Data 隔离提供器）**：
   - 无 Tier 1 时，检查类路径是否存在 `RedisConnectionFactory`：
     - 缺失 → **启动快失败**，提示可“引入 `spring-boot-starter-data-redis`、提供自定义 `DeferXRedisAcceleratorFactory` Bean，或显式关闭 `deferx.redis.enabled=false`”。
   - 存在唯一 `DeferXRedisConnectionProvider` → 使用其提供的 `connectionFactory()`；
     - `isManaged() == true` 时由内部托管 Bean 负责初始化与销毁；
     - 唤醒订阅继续经 `DeferXRedisWakeSubscriptionFactory` 自动分流（若为 `RedissonConnectionFactory` 仍走原生 `RTopic`）。
4. **Tier 3（默认复用兜底）**：
   - 前两档均未注册 → 回退既有逻辑，取容器唯一（或 `@Primary`）`RedisConnectionFactory`；
   - 缺失或存在多候选歧义 → **启动快失败**，列出候选 Bean 名，并提示可使用 `@Primary` 或注册 `DeferXRedisConnectionProvider` 显式隔离。

### 4.4 内部护栏、生命周期与关停顺序

- **命令有界执行护栏（`BoundedDeferXRedisIndex`）**：
  - 将现有 `LuaDeferXRedisIndex` 的有界执行通道（发现通道：1 线程 / `150ms` 预算；写入通道：4 线程 / 256 队列 / `500ms` 预算）抽为内部装饰器，对 `LuaDeferXRedisIndex` 与 Tier 1 `DeferXRedisAccelerator` **统一包裹**。
  - `LuaDeferXRedisIndex` 既有包私有测试构造签名保持兼容，零破坏既有测试。
- **SPI 订阅生命周期护栏（`SpiDeferXWakeSubscription`）**：
  - 仅在 `deferx.worker.enabled=true` 时创建（纯生产者实例 `worker.enabled=false` 不触发 `subscribeWake`）。
  - 后台守护线程 `deferx-redis-spi-bootstrap` 调用 `subscribeWake(safeWake, safeSubscribed)`。**重试所有权单一**：
    - `subscribeWake` 是一次订阅尝试：成功返回句柄，失败抛 `RuntimeException`。**只有抛异常时** DeferX 才每 `1s` 重试调用，不阻断启动；
    - 句柄返回后，断线重连由实现方在句柄生命周期内完成，并在重新订阅成功时回调 `onSubscribed`。DeferX **不再**对已返回的句柄套第二圈 `subscribeWake`；
    - 实现方禁止在 `subscribeWake` 返回前做无退避空转建连；客户端自带重连必须发生在句柄返回之后；
    - 回调带世代校验（`session == this`）与 `try/catch (Throwable)`，关停后迟到回调静默丢弃，异常绝不穿透回客户端 I/O 线程；
    - `stop()` 有界等待 `1s` 并安全调用 `handle.close()`（吞掉关停期瞬态断连异常）。
- **`managed(...)` 跨 Boot 3.0~3.5 生命周期兼容**：
  - 启动初始化：先调用 `InitializingBean.afterPropertiesSet()`（若实现），再检查若实现 `Lifecycle` 且 `!isRunning()` 则调用 `start()`。
  - 关停销毁：先检查若实现 `Lifecycle` 且 `isRunning()` 则调用 `stop()`，再调用 `DisposableBean.destroy()`（若实现），否则调用 `AutoCloseable.close()`（若实现）。
- **严格逆序关停**：
  - Spring Bean 依赖链为：`DeferXWorker` / `DeferXScheduler` / `DeferXWakeSubscription` → `DeferXRedisIndex` → 内部资源持有者 Bean（持有 `DeferXRedisAccelerator` 或 `managed` 工厂）。
  - 关停时确保先停 Worker 与订阅、关闭索引执行池，最后才关闭 `DeferXRedisAccelerator` 或销毁 `managed` 工厂；`shared` 工厂绝不被销毁。

### 4.5 框架责任边界自检（遵循 `AGENTS.md` 三问）

1. **框架能保证什么？**
   - 保证 Tier 2 不挤掉 `RedisAutoConfiguration`、不污染业务 `RedisTemplate`；
   - 保证禁用时 `managed(...)` 零初始化、`shared(...)` 关停时绝不被销毁；
   - 保证 Tier 1 SPI 命令享受同口径 `150ms/500ms` 超时预算、异步启动重试、回调异常隔离与 DB 兜底。
2. **外部行为失控时，影响能限制在哪里？**
   - 若外部 `DeferXRedisAccelerator` 或宿主 `RedisConnectionFactory` 在黑洞网络下卡死不响应中断，超时后仅放弃本次等待（`task.cancel(false)`），影响局限在 Redis 加速层（1 发现线程 + 4 写入线程），Worker 自动熔断切回 DB 兜底，不阻塞 DB 调度与业务事务提交；
   - 若 SPI 实现未在断连恢复后回调 `onSubscribed`，Worker 仍按 `>= 1s` 退避周期自动探测恢复；
   - 若能判定 `managed(...)` 的入参已是容器 Bean，**启动快失败**（不得在关停时拆掉业务客户端）。Spring 已管理的工厂只能 `shared()`；`managed()` 的工厂不得再注册为容器 Bean。
3. **接入方如何验证和排查？**
   - 接入方可通过快失败启动日志确认命中档位与配置冲突；
   - 通过既有指标 `deferx_worker_discovery_total{source=~"REDIS_.*|DB_FALLBACK"}` 与日志关键字 `DeferX Redis 发现失败，回退 DB` 验证加速命中、断连退避与恢复重查。

---

## 5. `smartboot/redisun` 源码预研结论（供阶段二参考）

已直接核查 `https://github.com/smartboot/redisun`（`master` 分支，核心 24 个 Java 文件）：

- **优势与可对接性**：
  - 极轻量（基于 `smart-socket` Java AIO，无 Netty / Spring Data 依赖），原生支持 `zadd` / `zrem` / `zrange` 及 `RedisunPubSub`（含 `onMessage`、`onSubscribe` 与 `resubscribe` 断线重订阅）；
  - 提供可扩展 `Command` 抽象基类，可在测试适配层用约 30 行自定义 `EvalCommand` 发送 DeferX 的 3 段短 Lua（与 `LuaDeferXRedisIndex` 语义一致）。
- **已识别局限与验证重点**：
  - `RedisunOptions` 仅支持单机 `host:port`（含 SSL/ACL/DB），**不支持 Sentinel 与 Cluster**；
  - `RedisunPubSub.resubscribe()` 断线后会直接同步递归重试 `redisun.subscribe(...)`，缺少退避节流，阶段二编写 `redisun` 适配验证时需重点实测**启动离线、运行停机、持续断连与重启恢复**下的 CPU/连接行为，必要时在适配器层加退避保护。
- **定位结论**：不把 DeferX 默认实现改为 `redisun`，而是将 `redisun` 作为**阶段二验证 Tier 1 原生 SPI 真实可用性（无 Spring Data Redis、真容器断连恢复）的标杆案例**。

---

## 6. 分阶段推进与验收计划

### 阶段一：核心契约（SPI + C2）+ L1 测试 + 正式文档

1. **代码实现**：
   - 在 `io.github.codingox.deferx.autoconfigure` 新增 `DeferXRedisTarget`、`DeferXRedisAccelerator`、`DeferXRedisAcceleratorFactory`、`DeferXRedisConnectionProvider`；
   - 在 `io.github.codingox.deferx.internal.redis` 抽取 `BoundedDeferXRedisIndex` 并新增 `SpiDeferXWakeSubscription`；
   - 重构 `DeferXAutoConfiguration` 的 Redis 装配分支，实现三档解析、冲突快失败与统一托管生命周期。
2. **L1 单元测试（JDK 17.0.15 `mvn clean test` 全绿）**：
   - **Tier 1**：`FilteredClassLoader` 屏蔽 `RedisConnectionFactory` 下仅凭 `DeferXRedisAcceleratorFactory` 启动与收发；与宿主 `RedisConnectionFactory` 共存时 Tier 1 优先；`create()` 返回 `null` 快失败；`subscribeWake` 启动失败后台重试、超时预算生效、回调抛异常隔离、`worker.enabled=false` 不订阅；关停顺序验证（先停订阅/索引再关 `accelerator.close()`）。
   - **Tier 2**：`DeferXRedisConnectionProvider.shared / managed` 与 Spring Boot `RedisAutoConfiguration` 同容器共存，断言业务默认 `RedisConnectionFactory` 未被挤掉且 DeferX 使用独立工厂；多 `RedisConnectionFactory` 场景精确选中；`deferx.enabled=false` / `deferx.redis.enabled=false` 时 `managed` 零初始化；关停时 `managed` 调 `stop/destroy`、`shared` 不调 `destroy`；传入 `RedissonConnectionFactory` 时仍自动路由至 `RedissonDeferXWakeSubscription`。
   - **冲突与依赖回归**：Tier 1 + Tier 2 并存快失败；Factory 或 Provider 多于 1 个快失败（**不用 `@Primary` 消歧**）；验证 `deferx-core` 与 `deferx-spring-boot-starter` 依赖树零新增传递依赖；既有 L1 全量零回归。
3. **正式文档沉淀**：
   - [ADR-0021](../adr/0021-redis-isolation-and-native-accelerator-spi.md) 已落盘（已确认，待工程实现）；
   - 实现阶段再更新 `docs/guides/usage-guide.md`、`docs/guides/operations-guide.md` 与 `AGENTS.md`（补充隔离接入示例与启动快失败排查项）。

### 阶段二：`smartboot/redisun` 真实端到端验证（阶段一验收通过后执行）

> 已确认：`redisun` **只**进 `examples/` 独立示范工程，不进 `deferx-spring-boot-autoconfigure` 的 `scope=test`，也不进 Starter 运行时依赖。主矩阵不把无 Cluster/Sentinel 的客户端当 CI 门禁。

1. 在 `examples/` 下新建独立示范工程并引入 `tech.smartboot:redisun`；
2. 基于 `DeferXRedisAcceleratorFactory` 编写最小 `RedisunDeferXAccelerator`（自定义 `EvalCommand` 执行 `enqueue`/`popDue`/`remove` Lua + `zrange` 查队头 + `RedisunPubSub` 订阅与退避）；
3. 跑通真实容器验收（Docker Redis 6.2 + MySQL/PostgreSQL）：
   - 类路径屏蔽 `spring-data-redis` 下正常调度、更早队头低延迟唤醒与 `popDue` 领取；
   - 启动时 Redis 离线 → DB 兜底执行 → Redis 拉起后自动恢复订阅；
   - 运行中 `SHUTDOWN` / 暂停黑洞 → 自动熔断切回 DB 兜底零丢失 → 重启后无新通知自动重查队头恢复 Redis 加速；
4. 沉淀阶段二核验记录至 `docs/reviews/2026-12-29-redis-spi-and-redisun-verification.md`（仅留精简摘要，原始日志不入仓）。

---

## 7. 已确认项

1. **公开命名（已确认）**：`DeferXRedisTarget`、`DeferXRedisAccelerator`、`DeferXRedisAcceleratorFactory`、`DeferXRedisConnectionProvider`（位于 `io.github.codingox.deferx.autoconfigure`）。
2. **冲突策略（已确认）**：Factory 与 Provider 同时存在、或任一类多于 1 个，一律启动快失败；**不用 `@Primary` 在 SPI / Provider 之间消歧**。`@Primary` 只用于 Tier 3 的业务 `RedisConnectionFactory`。
3. **SPI 方法粒度（已确认）**：5 个业务原语 `enqueue` / `popDue` / `headEpochMillis` / `remove` / `subscribeWake`，不暴露裸 `eval`/`subscribe`。`subscribeWake` 重试所有权归 DeferX（仅抛异常时每 1s 重试）；句柄返回后的重连归实现方。
4. **阶段二 `redisun` 验证形态（已确认）**：只进 `examples/` 独立示范工程，不进 autoconfigure 的 `scope=test`。
5. **三档范围（已确认）**：Tier 1 + Tier 2 + Tier 3 一起进 ADR-0021，不拆后续 ADR。
