# ADR-0021 阶段一 / 阶段二核验记录

2026-12-29 · **已实测（含已披露的 NOT VERIFIED）**。契约：[ADR-0021](../adr/0021-redis-isolation-and-native-accelerator-spi.md)。原始 Surefire XML 与完整日志不入仓。

不宣称无条件全项通过。

## 1. 范围

| 阶段 | 验收项 | 本轮结论 |
| --- | --- | --- |
| 一 | 4 个公开类型、三档解析、冲突快失败、`BoundedDeferXRedisIndex`、`managed()` 生命周期 | **VERIFIED**（L1，此前本工作树跑通；本轮重跑 `DeferXRedisIsolationSupportTest` 16/0/0/0，其余定向类与默认 L1 未重跑） |
| 一 | 19 项配置与 `deferx-core` 15 个公开契约不变 | **VERIFIED**（`git diff --stat -- deferx-core` 为空；配置清单未增项） |
| 二 | `examples/redisun-accelerator-demo/` 无 Spring Data Redis | **VERIFIED**（L1 类路径契约 1/0/0/0） |
| 二 | MySQL 8.0.45 × Redis 6.2.24 到期唤醒快于 DB 扫描 | **VERIFIED** |
| 二 | PostgreSQL 15 × Redis 6.2.24 到期唤醒快于 DB 扫描 | **VERIFIED** |
| 二 | 启动 Redis 离线 → DB 兜底仍执行 | **VERIFIED**（双库） |
| 二 | 运行中 pause Redis → DB 兜底零丢失 | **VERIFIED**（双库） |
| 二 | Redis unpause 后自动恢复订阅并恢复 Redis 加速 | **VERIFIED**（双库场景 4：`scan-interval=10s`，due-now 亚秒完成） |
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

本轮 `mvn -B -f examples/redisun-accelerator-demo/pom.xml clean test`（JDK 17.0.15，BUILD SUCCESS；计数来自 Surefire 摘要，不是只看构建结果）：

| 类 | tests / failures / errors / skipped |
| --- | --- |
| `MySql80RedisunAcceleratorContainerTest` | 5 / 0 / 0 / 0（12.78 s） |
| `Postgres15RedisunAcceleratorContainerTest` | 5 / 0 / 0 / 0（7.054 s） |
| `RedisunDemoClasspathContractTest` | 1 / 0 / 0 / 0（0.001 s） |
| **合计** | **11 / 0 / 0 / 0** |

场景与观察：

1. `dueNowCompletesViaRedisWakeFasterThanScan`：`scan-interval=10s`，`Duration.ZERO` 任务亚秒进终态（MySQL elapsed=122ms，PostgreSQL elapsed=87ms）。证明唤醒快于 DB 扫描。
2. `redisOfflineAtStartupStillExecutesViaDb`：连关闭端口，日志 `Connection refused`；应用仍启动，任务经 DB 扫描落终态。
3. `redisPausedMidFlightStillExecutesViaDb`：飞行中 `redis.pause()`，任务仍落终态；`finally` 里 `unpause()`。
4. `redisUnpauseRestoresWakeFasterThanScan`：pause → 等 1.2s → unpause → 等 NUMSUB > 0 → 再 `schedule(Duration.ZERO)`，`scan-interval=10s` 下 MySQL 83ms / PostgreSQL 103ms 进终态。证明加速已恢复，不是 10s DB 扫描。
5. `futureMemberStaysInRedisIndex`：调度 30s 后的任务，1.5s 后 ZSET 仍有该成员且行仍为 PENDING。证明 `popDue` 不再整批 ZREM。

## 4. 阶段一证据

本轮（JDK 17.0.15）重跑：

- `DeferXRedisIsolationSupportTest` → **16 / 0 / 0 / 0**（含 `subscribeWakeCallbacksSwallowExceptions`）

此前本工作树（未在本轮重跑）：

- 定向 5 类曾报 **47 / 0 / 0 / 0**（当时 IsolationSupport 为 15 条）
- autoconfigure 默认 L1（排除 `@Tag("container")`）曾报 **228 / 0 / 0 / 0**

本轮没有把 228 条再跑一遍。

## 5. redisun 1.4.0 示范相对 ADR 的实现偏差

这些是示范工程相对 ADR 原语语义的收窄，**不是** Starter 生产路径（Lua 索引仍走 EVAL）：

| ADR 原语语义 | 示范实际 | 正确性影响 |
| --- | --- | --- |
| `enqueue` 仅空→非空或新分值早于队头才 PUBLISH | 每次 `zadd` 后都 `publish` | 多余唤醒，不丢任务 |
| `popDue` 按 cutoff 过滤到期成员 | 读不了分值则返回空、不 ZREM | 索引不被剥光；唤醒后同轮走 DB `listDue` |
| `headEpochMillis` 返回队头分值 | 一律 `null` | Worker 不按「已到期」短等；靠 PUBLISH 唤醒 |
| 必须 Lua | 无公开 EVAL，拆成 `zadd`/`zrange`/`zrem`/`publish` | 弹出非原子；示范选择不弹 |
| 订阅与命令 | 必须两个独立 `Redisun` 客户端；命令加锁串行 | 同连接订+查会报 `invalid response:Doubles` |

`redisun` 不进 autoconfigure 的 `scope=test`，不是主矩阵门禁。

## 6. NOT VERIFIED

- autoconfigure L1 的 `FilteredClassLoader` 屏蔽 `RedisConnectionFactory`（ADR 阶段一已收窄；示范类路径契约覆盖「工程本身没有该类」）
- `worker.enabled=false` 不订唤醒、关停顺序、Boot 3.5.16 / JDK 21、Sentinel / Cluster
- 主仓 L2 Redis 故障矩阵 `#10` 未因本次重跑
- 阶段一默认 L1 228 条本轮未重跑
- redisun EVAL Lua 原子弹出（1.4.0 无公开 EVAL）

## 7. 结论

ADR-0021 阶段一公开 SPI 与三档解析已落地；阶段二 redisun 示范在 MySQL 8.0.45 / PostgreSQL 15 × Redis 6.2.24 上验证了 **唤醒快于扫描**、**断连 DB 兜底零丢失**、**unpause 后恢复加速** 与 **未到期成员不被剥出索引**。不宣称 redisun 实现了 Lua 原子索引。
