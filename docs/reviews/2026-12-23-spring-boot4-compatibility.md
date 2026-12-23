# DeferX · Spring Boot 4 兼容前置设计

2026-12-23 · **讨论稿，待确认**。用户已确认纯 Java 17 实现，并提出后续支持 Spring Boot 4 的目标。本文只提出实现期边界与未来验证策略，不扩展 V1 的发布验收范围，不改动已确认 ADR 的调度、持久化及事件绑定语义。尚无 Starter 源码，未进行 Boot 4 工程或实库测试。

## 1. 已核对的版本差异

| 事项 | 已核对的事实 | 对 DeferX 的影响 |
| --- | --- | --- |
| Java 基线 | Boot 4.0 仍以 Java 17 为最低版本，基于 Spring Framework 7 | 现有 Java 17 编译目标可保留，不因支持 Boot 4 提升为 Java 21 |
| JSON | Boot 4 默认 Jackson 3；Jackson 2 的 Boot 自动配置仅为迁移提供，已弃用 | 任务 JSON 是持久化契约，不能跟随 Web mapper 或框架默认值变化 |
| 自动配置 | Boot 4 仍使用 `AutoConfiguration.imports`，但部分配置类按模块迁移 | 不能让 Worker 依赖 Boot 特定自动配置类；自动配置顺序要独立验证 |
| JDBC / Redis / Spring AOP | 底层 Spring 主版本变化 | API、事务语义、代理调用、Redis 条件隔离及驱动组合需要实际验证，不承诺天然兼容 |

例如 Boot 3 的 JDBC 自动配置类为 `org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration`，Boot 4 移至 `org.springframework.boot.jdbc.autoconfigure.DataSourceAutoConfiguration`。Redis 自动配置包也发生变化。

官方资料：[Boot 4 系统要求](https://docs.spring.io/spring-boot/4.0/system-requirements.html)、[JSON 支持](https://docs.spring.io/spring-boot/4.0/reference/features/json.html)、[Boot 4 自动配置](https://docs.spring.io/spring-boot/4.0/reference/using/auto-configuration.html)、[Boot 4 Redis 自动配置包](https://docs.spring.io/spring-boot/4.0/api/java/org/springframework/boot/data/redis/autoconfigure/package-summary.html)、[Boot 3 JDBC 自动配置](https://docs.spring.io/spring-boot/docs/3.0.0/api/org/springframework/boot/autoconfigure/jdbc/DataSourceAutoConfiguration.html)。

## 2. 推荐现在做的最小准备

1. **保留现有三个 Maven 模块。** `deferx-core` 只承载稳定 Java API 与领域类型；Worker、JDBC、Redis 与装配仍按现有规格放在 autoconfigure；starter 只聚合。不提前创建 Boot 4 工程或抽象所有 Spring API。
2. **把框架装配和调度逻辑分开。** Boot 注解、条件、资源选择、自动配置顺序集中在装配代码；Worker 普通实现不直接依赖 Boot 的具体自动配置类。继续复用应用数据源与匹配的事务管理器，不改变 DB 裁决语义。
3. **收口私有事件编解码器。** V1 仍按 [ADR-0011](../adr/0011-event-binding-and-configuration.md) 使用 Jackson 2。Mapper、树节点、Jackson 异常处理等具体类型不泄漏到领域 API 或 Worker；内部编解码边界只接受已注册事件类型及事件/任务 JSON，保留原始异常原因及业务标识校验语义。将来可替换 Codec 实现，不重写任务引擎。
4. **先冻结行为而非序列化库。** 按现有 [事件绑定契约](./2026-12-23-event-binding.md) 保存代表性持久化 JSON fixture：ISO-8601 时间、整数 0、空字符串、UUID、缺少或为 null 的标识、未知字段、新增可选字段。未来 Boot 4 Codec 必须双向读写相同语义的旧、新任务，不能仅以对象可构造作为通过依据。
5. **依赖保持最小。** 延续接入方 Boot 依赖管理。Redis 默认关闭且可缺类；不为未来适配主动引入 Jackson 3、Boot 4 依赖、Web starter、动态版本探测或反射垫片。

不增加任务表字段、JSON 格式版本字段、新公开配置项或业务 API。跨版本事件兼容仍遵循 [ADR-0018](../adr/0018-event-key-and-retry-evolution.md)。

## 3. 后续 Boot 4 验证与制品选择

建议工程骨架可运行后，先用独立测试接入应用探查 Boot 4 的自动装配与依赖边界（单独记录，不作为 V1 发布通过条件）。正式支持阶段才验证：

- 实际接入应用从 Maven 制品引入 Starter，按各自 Boot BOM 运行，不由测试框架手动拼接生产 Bean；检查依赖树、实际类加载、无 Redis 启动、显式启用 Redis 的失败和暂时离线的降级。
- Boot 3 创建任务 / Boot 4 消费，反向再做一遍；共享真实测试 DB，核对任务 ID、业务标识、事件内容、时间精度、去重、监听与事务回写。使用同一份权威 DDL。若不支持混合版本或回滚，必须在发布前明确限制并给出排空或迁移策略，不声称支持无损滚动升级。
- 使用同一份业务验收契约复验事务提交/回滚、代理监听、领取/租约、Redis 加速与离线恢复。验证目标数据库与 Boot BOM 实际管理的 JDBC 驱动组合，不能把 Boot 3 的 MySQL 5.7 支持未经测试外推至 Boot 4。

发布形态暂不定案：如同一制品能在两代 Boot 上基于受支持的依赖组合自然运行且不引入额外垫片，优先共享；如 Jackson 或装配依赖必须分叉，则仅隔离适配实现或发布对应 Boot 主版本的制品，复用同一份任务引擎与公开 API，不复制两套业务逻辑。不为追求单一 JAR 强制接入方降级 JSON 库或长期依赖已弃用的 Jackson 2 Boot 自动配置。

## 4. 当前边界

V1 仍以 [ADR-0008](../adr/0008-java-baseline-and-task-identity.md) 与 [Worker 规格](../specs/2026-12-23-deferx-v1-worker.md) 的 Boot 3.x 范围为准。以上 Boot 4 前置设计待确认后再转为实施约束；真实兼容性须由工程与集成验收证据证明。
