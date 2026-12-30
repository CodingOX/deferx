# 不同应用使用独立数据库，共享 Redis 时隔离资源名称

2026-12-23 · 已确认隔离方向。补充 [ADR-0001](./0001-typed-events-within-application.md) 与 [ADR-0009](./0009-optional-redis-and-failure-policy.md)。

- **数据库**：不同应用使用各自的数据库，同一应用、同一环境的多个副本共用该环境的任务表。V1 不让跨应用任务共用同一表，不增加 `app_id` 或全局事件名约束。
- **Redis**：允许复用同一 Redis 服务，但任务 ZSET 和 Pub/Sub 唤醒频道均以应用和环境前缀隔离。同组副本前缀一致、滚动发布期间不换名，不同组不能重名。前缀是资源命名隔离，不是权限控制；不以 Redis 逻辑库号替代频道前缀。
- **前缀解析**：仅在 Starter 和 Redis 加速都开启时要求前缀。优先使用显式的 `deferx.redis.prefix`；未配置且能可靠确定应用名与环境标识时，自动生成 `deferx:<环境>:<应用名>`，供队列和频道共用。无法确定时启动失败并提示填写该项，不使用共享兜底值。不能凭多个激活的 profile 的排列顺序猜环境。前缀配置错误与连接暂时离线是两种情况。
- **验证**：后续让两个应用使用不同数据库和同一 Redis，检查同名事件互不影响、队头和频道互不干扰、同组副本可及时唤醒。不启动本轮实测，详见[方向对齐稿](https://github.com/CodingOX/deferx/blob/v0.2.0/docs/reviews/2026-12-23-v1-scope-alignment.md)。
- **物理实例隔离**：本决策只管同一 Redis 服务上的命名隔离。业务与 DeferX 需要连接不同 Redis 实例时，见 [ADR-0021](./0021-redis-isolation-and-native-accelerator-spi.md)。
