# ADR-0021 阶段一 / 阶段二核验记录

2026-12-29 · **已实测（含已披露的 NOT VERIFIED）**。契约：[ADR-0021](../adr/0021-redis-isolation-and-native-accelerator-spi.md)。原始 Surefire XML 与完整日志不入仓。

不宣称无条件全项通过。

## 1. 范围

| 阶段 | 验收项 | 本轮结论 |
| --- | --- | --- |
| 一 | 4 个公开类型、三档解析、冲突快失败、`BoundedDeferXRedisIndex`、`managed()` 生命周期 | **VERIFIED**（本轮 L1：IsolationSupport 19/0/0/0、IsolationAutoConfiguration 12/0/0/0；Holder 为纯 `DisposableBean`，索引显式依赖） |
| 一 | 19 项配置与 `deferx-core` 15 个公开契约不变 | **VERIFIED**（`git diff --stat -- deferx-core` 为空；配置清单未增项） |
| 二 | `examples/redisun-accelerator-demo/` 无 Spring Data Redis | **VERIFIED**（L1 类路径契约 1/0/0/0） |
| 二 | MySQL 8.0.45 × Redis 6.2.24 到期唤醒快于 DB 扫描 | **VERIFIED** |
| 二 | PostgreSQL 15 × Redis 6.2.24 到期唤醒快于 DB 扫描 | **VERIFIED** |
| 二 | 启动 Redis 离线 → DB 兜底仍执行 | **VERIFIED**（双库） |
| 二 | 运行中 pause Redis → DB 兜底零丢失 | **VERIFIED**（双库） |
| 二 | `CLIENT KILL TYPE pubsub` 后恢复订阅并恢复 Redis 加速 | **VERIFIED**（双库场景 4：NUMSUB 归零再恢复，`scan-interval=10s` 下 due-now 亚秒完成） |
| 二 | 未到期成员不被 `popDue` 剥出索引 | **VERIFIED**（双库场景 5） |
| 二 | redisun EVAL Lua 原子弹出 | **NOT VERIFIED**（1.4.0 无公开 EVAL；示范 `popDue` 返回空、不 ZREM，唤醒后同轮走 DB `listDue`） |

## 2. 环境

- JDK 17.0.15，Spring Boot 3.0.13，Surefire 3.2.5
- Testcontainers 1.21.4（对齐主仓；1.19.8 对不上本机 Docker 29）
- Redis `6.2`（镜像 digest 固定），MySQL 8.0.45，PostgreSQL 15
- `tech.smartboot:redisun:1.4.0`（发布 jar 与 GitHub master 不是同一 API 面）

复现：

```bash
JAVA_HOME=$(/usr/libexec/java_home -v 17.0.15) mvn -B -DskipTests install
JAVA_HOME=$(/usr/libexec/java_home -v 17.0.15) mvn -B -f examples/redisun-accelerator-demo/pom.xml test
```

## 3. 阶段二实测数字

本轮 `mvn -B -f examples/redisun-accelerator-demo/pom.xml test`（JDK 17.0.15，BUILD SUCCESS；计数来自 Surefire XML，不是只看构建结果）：

| 类 | tests / failures / errors / skipped |
| --- | --- |
| `MySql80RedisunAcceleratorContainerTest` | 5 / 0 / 0 / 0（16.065 s） |
| `Postgres15RedisunAcceleratorContainerTest` | 5 / 0 / 0 / 0（7.107 s） |
| `RedisunDemoClasspathContractTest` | 1 / 0 / 0 / 0（0.003 s） |
| **合计** | **11 / 0 / 0 / 0** |

场景与观察：

1. `dueNowCompletesViaRedisWakeFasterThanScan`：`scan-interval=10s`，`Duration.ZERO` 任务亚秒进终态（MySQL elapsed=119ms，PostgreSQL elapsed=87ms）。证明唤醒快于 DB 扫描。
2. `redisOfflineAtStartupStillExecutesViaDb`：连关闭端口，日志 `Connection refused`；应用仍启动，任务经 DB 扫描落终态。
3. `redisPausedMidFlightStillExecutesViaDb`：飞行中 `redis.pause()`，任务仍落终态；`finally` 里 `unpause()`。只证明暂停期 DB 兜底，不证明恢复订阅。
4. `redisClientKillRestoresWakeFasterThanScan`：`CLIENT KILL TYPE pubsub` → 等到 NUMSUB=0 → 等到 NUMSUB>0 → 再 `schedule(Duration.ZERO)`，`scan-interval=10s` 下 MySQL 87ms / PostgreSQL 117ms 进终态。证明 pubsub 连接被杀后订阅重新建立且加速可用，不是 10s DB 扫描。未单独计数第二次 `onSubscribed` 回调。
5. `futureMemberStaysInRedisIndex`：调度 30s 后的任务，1.5s 后 ZSET 仍有该成员且行仍为 PENDING。证明 `popDue` 不再整批 ZREM。

## 4. 阶段一证据

本轮（JDK 17.0.15）重跑：

- `DeferXRedisIsolationSupportTest` → **19 / 0 / 0 / 0**
- `DeferXRedisIsolationAutoConfigurationTest` → **12 / 0 / 0 / 0**
- `BoundedDeferXRedisIndexTest` → **6 / 0 / 0 / 0**
- `LuaDeferXRedisIndexMutationTest` → **2 / 0 / 0 / 0**
- `DeferXWorkerAndRedisConfigTest` → **16 / 0 / 0 / 0**

本轮新增 / 收紧的生命周期契约：

- `DeferXManagedRedisConnectionFactory` 不再实现 `SmartLifecycle`，只实现 `DisposableBean`
- `deferXRedisIndex` 显式依赖 Holder；`shared()` 关停不销毁业务工厂；`enabled=false` 不初始化 managed 工厂
- `assertNoProvider` 走 `BeanClassLoader`；`isContainerBean` 不 `getBean` 提前实例化
- `SpiDeferXWakeSubscription` 有 `subscriptionSlot`，`subscribeWake` 返回 `null` 视为失败并重试，`stop()` 等待订阅线程退出
- `BoundedDeferXRedisIndex.close()` 在 `shutdownNow()` 后有 200ms 有界等待

此前本工作树（未在本轮重跑）：

- autoconfigure 默认 L1（排除 `@Tag("container")`）曾报 **228 / 0 / 0 / 0**

本轮没有把默认 L1 再跑一遍。

## 5. redisun 1.4.0 示范相对 ADR 的实现偏差

这些是示范工程相对 ADR 原语语义的收窄，**不是** Starter 生产路径（Lua 索引仍走 EVAL）：

| ADR 原语语义 | 示范实际 | 正确性影响 |
| --- | --- | --- |
| `enqueue` 仅空→非空或新分值早于队头才 PUBLISH | 每次 `zadd` 后都 `publish` | 多余唤醒，不丢任务 |
| `popDue` 按 cutoff 过滤到期成员 | 读不了分值则返回空、不 ZREM | 索引不被剥光；唤醒后同轮走 DB `listDue` |
| `headEpochMillis` 返回队头分值 | 一律 `null` | Worker 不按「已到期」短等；靠 PUBLISH 唤醒 |
| 必须 Lua | 无公开 EVAL，拆成 `zadd`/`zrem`/`publish` | 弹出非原子；示范选择不弹，也不走 `zrange` |
| 订阅与命令 | 必须两个独立 `Redisun` 客户端；命令加锁串行 | 同连接订+查会报 `invalid response:Doubles` |

`redisun` 不进 autoconfigure 的 `scope=test`，不是主矩阵门禁。

## 6. NOT VERIFIED

- autoconfigure L1 用 `FilteredClassLoader` 专门打 `assertNoProvider` 的 BeanClassLoader 路径（现有 `acceleratorFactoryWorksWithoutSpringDataRedisClass` 覆盖的是无 Spring Data Redis 时 Factory 装配，不是冲突探测的 ClassLoader）
- `worker.enabled=true` 时完整关停顺序（Worker → Subscription → Scheduler → Index → Holder）的集成观测；本轮 L1 只证明 Holder 不是 `SmartLifecycle`、索引显式依赖它
- Boot 3.5.16 / JDK 21、Sentinel / Cluster
- 主仓 L2 Redis 故障矩阵 `#10` 未因本次重跑
- 阶段一默认 L1 228 条本轮未重跑
- redisun EVAL Lua 原子弹出（1.4.0 无公开 EVAL）
- 场景 4 未单独断言第二次 `onSubscribed` 回调次数（用 NUMSUB 归零再恢复作代理）

## 7. 结论

ADR-0021 阶段一公开 SPI 与三档解析已落地；`managed()` 工厂收成被索引显式依赖的 `DisposableBean` Holder。阶段二 redisun 示范在 MySQL 8.0.45 / PostgreSQL 15 × Redis 6.2.24 上验证了 **唤醒快于扫描**、**断连 DB 兜底零丢失**、**`CLIENT KILL TYPE pubsub` 后恢复加速** 与 **未到期成员不被剥出索引**。不宣称 redisun 实现了 Lua 原子索引。
