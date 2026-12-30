# Redis 显式启用，配置错误与服务故障分开处理

2026-12-23 · 已确认。补充 [ADR-0003](./0003-worker-scheduling-and-lease.md)，依据见[兼容性调研](https://github.com/CodingOX/deferx/blob/v0.2.0/docs/reviews/2026-12-23-redis-compatibility.md)。

V1 以 Redis 6.2.x 为最低正式验收目标，命令尽量兼容 5.0；这不是已验证的版本清单。默认纯 DB。自动配置模块的 Spring Data Redis 依赖为 Maven optional，聚合 Starter 不传递引入 Redis 客户端。现有应用即使有 Redis，也只有显式设置 `deferx.redis.enabled=true` 才使用加速。

启用时复用业务应用已有的 `RedisConnectionFactory`，不新建独立连接池或另设连接参数。缺依赖、缺工厂或无法确定唯一候选时，启动失败并指出配置问题。仅靠条件装配静默跳过会让接入方误以为已启用加速。

共享 Redis 时，由 [ADR-0013](./0013-application-resource-isolation.md) 约束任务 ZSET 与唤醒频道的应用和环境前缀。

连接工厂已配置而 Redis 暂时离线时，不因加速组件阻断应用启动或 DB 调度。运行中断连时同样依靠 DB 兜底；恢复后先恢复订阅，再主动重查队头。代价是故障期间发现可能变慢。业务应用其他模块自身对 Redis 的强依赖不在本 Starter 的控制范围内。

物理隔离工厂与原生加速 SPI 见 [ADR-0021](./0021-redis-isolation-and-native-accelerator-spi.md)：默认仍复用唯一工厂；仅显式 `managed(...)` 才允许 DeferX 托管一座独立工厂；类路径缺少 Spring Data Redis 时，若提供唯一 `DeferXRedisAcceleratorFactory` 亦可启用加速。
