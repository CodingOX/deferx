# redisun 原生加速示范

独立 Maven 工程（不继承父 POM、不加入根 reactor），用 `tech.smartboot:redisun:1.4.0` 实现 [ADR-0021](../../docs/adr/0021-redis-isolation-and-native-accelerator-spi.md) **Tier 1**。类路径**没有** Spring Data Redis。

## 前置步骤

1. 本机 Docker 可用。
2. 先在仓根把 Starter 装进本地仓库（JDK 17）：

```bash
JAVA_HOME=$(/usr/libexec/java_home -v 17.0.15) mvn -B -DskipTests install
```

3. 权威 DDL 由测试按 `-Ddeferx.repo.root`（Surefire 默认指到仓根）加载，Starter 不自动建表。

## 跑测试

```bash
JAVA_HOME=$(/usr/libexec/java_home -v 17.0.15) mvn -B -f examples/redisun-accelerator-demo/pom.xml test
```

覆盖：

- L1 类路径契约：有 redisun、无 `RedisConnectionFactory`
- MySQL 8.0.45 × Redis 6.2.24：到期唤醒快于 DB 扫描、启动离线兜底、运行中 pause 兜底、`CLIENT KILL TYPE pubsub` 后恢复加速、未到期成员不被剥出索引
- PostgreSQL 15 × Redis 6.2.24：同上

## 接入要点

- 只注册唯一 `DeferXRedisAcceleratorFactory` Bean
- 连接地址用示范自有配置 `demo.redis.address`，不占用 19 项 `deferx.redis.*`
- 不要再挂 `DeferXRedisConnectionProvider`（与 Factory 并存会启动失败）。冲突快失败不针对业务侧自己的 `RedisConnectionFactory`；本示范类路径没有 Spring Data Redis，因此没有该 Bean
- `redisun` 1.4.0 无公开 EVAL / Sentinel / Cluster；示范用 `zadd`/`zrem`/`publish`，`popDue` 不读分值、不 `zrange`；命令与订阅必须拆成两个客户端且命令加锁串行
- 不进 autoconfigure 的 `scope=test`，不是主矩阵门禁
- 核验记录：[docs/reviews/2026-12-29-redis-spi-and-redisun-verification.md](../../docs/reviews/2026-12-29-redis-spi-and-redisun-verification.md)
