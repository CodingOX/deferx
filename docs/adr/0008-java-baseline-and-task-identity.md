# Java 17 兼容基线与任务、领取标识的生成

2026-12-23 · 已确认。补充 [ADR-0006](./0006-persistent-identity-retry-and-recovery.md) 和 [ADR-0007](./0007-database-and-storage-contract.md)。

V1 采用**纯 Java 17** 实现，面向 Spring Boot 3.0.x 起的 3.x。三个模块统一以 Maven `release=17` 编译，只依赖基线已有的公开 API，不要求接入方升级 Java 21 或启用虚拟线程。作为面向第三方的 Starter，优先减少接入方运行时依赖与跨 Boot 版本兼容负担；不以 Kotlin 实现 Starter 或引入 Kotlin 运行时依赖，公开 Java API 保持 Kotlin 可互操作。[最小应用核验](https://github.com/CodingOX/deferx/blob/v0.2.0/docs/reviews/2026-12-23-java17-compatibility.md)只证明已测组合可以启动和生成 UUIDv7，并非全版本验收。

MySQL 5.7 清理高位记录再重启后可能复用自增值；随机 UUIDv4 做聚簇主键又会分散写入位置。因此由应用在创建时生成 **UUIDv7 任务 ID**，重试不变，复用为业务幂等标识和 Redis 成员；**每轮领取独立生成 UUIDv4**，仅供续租和回写校验。两者都用标准 UUID 表示，不要求业务方提供的 UUID 类型业务标识使用特定版本。

UUIDv7 比 BIGINT 多占 8 字节，不保证全局递增或提交顺序；不从 ID 推导调度时间。见[双库建表说明](../sql/2026-12-23-deferx-schema.md)。具体生成库版本和实际写入性能待工程验证。
