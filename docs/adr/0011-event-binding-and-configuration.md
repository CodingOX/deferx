# 隔离任务 JSON，通过 Spring 代理调用监听并复用明确匹配的 JDBC 资源

2026-12-23 · 已确认。详见[事件绑定与装配契约](https://github.com/CodingOX/deferx/blob/v0.2.0/docs/reviews/2026-12-23-event-binding.md)。不改变 [ADR-0010](./0010-java-api-contract.md) 的调用接口。

- Starter 私有 Jackson 2 编解码器，不借用或替换 Web mapper。按已注册的 `event_type` 绑定类型，不依赖持久化类名。容忍新增可选字段；已声明的业务标识必须存在、非 null，还原后的标识须与任务行等值。消费解码、路由或标识失败不调用业务，沿用已领取的有界重试。
- 从 Spring Bean 发现监听方法并在 Worker 领取前完成注册与校验，通过实际 Bean 可调用的方法执行，保留 AOP；不能绕过代理。重复注册、签名无效或代理不可调用时启动失败。
- 通过 Boot 3 自动装配入口接入，不另设启用注解。复用一组明确匹配的数据源与本地事务管理器，歧义或缺少任务表时明确报错；V1 不支持动态数据源路由，不自动执行 DDL。Redis 仍遵循 [ADR-0009](./0009-optional-redis-and-failure-policy.md)。
