# 用双库共同能力定义 V1 的持久化契约

2026-12-23 · 已确认，尚未实库验收。补充 [ADR-0006](./0006-persistent-identity-retry-and-recovery.md)。

为兼顾存量系统和维护成本，V1 正式验收下限为 MySQL 5.7.44（InnoDB）与 PostgreSQL 15。SQL 尽量兼容 MySQL 5.7、PG 10，不将语法兼容当作支持承诺。复用业务 DataSource，不指定或降级业务驱动；两库共用条件领取，不依赖 `SKIP LOCKED`。代价是多个实例可能争抢相同候选，需在集中到期时测锁等待和领取延迟。

- **标识**：事件名非空，最多 64 个 UTF-8 字节。业务标识最多 512 个 UTF-8 字节；String 保留原序列，int/Integer、long/Long 用十进制，UUID 用带连字符的小写标准文本。按声明类型编码，所有操作一致。超长拒绝，不能截断或只索引前缀，否则两个不同标识可能被当作同一活跃任务。
- **零字符**：因 PostgreSQL 文本不接受 `U+0000`，两库均在执行 SQL 前拒绝含此字符的业务标识或备注，不删除或替换；备注在截断前检查，空字符串仍是合法业务标识。错误摘要中的零字符转义后写入，不能让失败记录本身再次失败。
- **时间**：Java 使用 Instant、Duration，持久化和 Redis 分值统一 UTC 毫秒，MySQL 用 DATETIME(3)，PG 用 TIMESTAMPTZ(3)。到期与租约有效性由数据库裁决。
- **事件**：仅整体读写 JSON 文本，MySQL 用 utf8mb4 LONGTEXT，PG 用 TEXT。不依赖数据库 JSON 运算或索引。
- **重试**：监听方法仅覆盖最大领取次数、初始退避、最大退避；未覆盖项继承全局配置。执行池、续租等运行参数由应用控制。

依据见[版本调研](https://github.com/CodingOX/deferx/blob/v0.2.0/docs/reviews/2026-12-23-database-version-options.md)。[建表设计稿](../sql/2026-12-23-deferx-schema.md)中的主键实现后续由 [ADR-0008](./0008-java-baseline-and-task-identity.md) 确认。
