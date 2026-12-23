# DeferX V1 数据库最低版本与兼容成本

- 日期：2026-12-23
- 状态：保留原始调研建议。后续确认以 [ADR-0007](../adr/0007-database-and-storage-contract.md) 为准：MySQL 5.7.44 与 PG 15 均列为正式验收下限。以下为文档和上游源码核对结果，未在真实数据库、驱动或 Starter 上执行。

## 推荐范围

- 新项目推荐 MySQL 8.4 LTS；若有存量 5.7 接入方，单列 MySQL 5.7.44 / InnoDB 兼容目标。先保持一套 MySQL 调度算法，不为 5.7 单独写 Worker，不为此覆盖接入方 JDBC 驱动。5.7.44 通过测试不代表所有 5.7 小版本或 8.0 均已验证。
- PostgreSQL 建议以 15 为正式支持下限。SQL 不刻意使用 15 才有的特性。若存在更老的实际接入方，优先验证它的具体版本，不把语法可用写成维护承诺。

## 影响判断

1. **领取与租约**：MySQL [5.7.44 的锁定读语法](https://github.com/mysql/mysql-server/blob/mysql-5.7.44/sql/sql_yacc.yy#L9239-L9250) 不提供 [8.0 的 SKIP LOCKED](https://dev.mysql.com/doc/refman/8.0/en/innodb-locking-reads.html)。V1 可非锁定地按 `(status, execute_at, id)` 有界读取候选，Redis 也只给候选 ID。按主键和当前状态、到期时间、剩余次数条件更新，成功提交后才调用监听。多实例可能选中同一批候选、等待行锁或更新零行。重点测纯 DB 与 Redis 降级时的集中到期，不预判吞吐损失。续租、回写与过期恢复要验证锁等待跨过租约边界时的 DB 取时，不能仅凭事务开始时间判断。
2. **重复创建**：PG [9.5 已有 ON CONFLICT 和 SKIP LOCKED](https://www.postgresql.org/docs/9.5/release-9-5.html)，建议用 [ON CONFLICT (event_type, active_key) DO NOTHING](https://www.postgresql.org/docs/15/sql-insert.html)。MySQL [5.7.44 InnoDB 错误处理](https://github.com/mysql/mysql-server/blob/mysql-5.7.44/storage/innobase/row/row0mysql.cc#L740-L815) 区分重复键与死锁。只映射目标活跃唯一索引冲突；不得把其他约束、死锁或超时当作「已存在」。两库都要通过真实 Spring 事务验证冲突前后业务写能一起提交，且外层回滚时不留任务。
3. **唯一索引**：5.7.44 InnoDB [普通唯一二级索引允许多个 NULL](https://github.com/mysql/mysql-server/blob/mysql-5.7.44/storage/innobase/row/row0ins.cc#L2048-L2058)，[索引字段长度受行格式影响](https://github.com/mysql/mysql-server/blob/mysql-5.7.44/storage/innobase/include/dict0mem.h)。候选上限：`event_type` 64 个 UTF-8 字节、业务 key 512 个 UTF-8 字节。MySQL 两个索引列用 `VARBINARY`，合计最多 576 字节，不靠前缀截断；PG 可用精确比较的名称和 `BYTEA` 活跃键。DDL 仍要实建并验证大小写、尾空格、Unicode 组合、无键重复和终态释放。
4. **驱动与维护**：[Spring Boot 3.5.9 BOM](https://repo.maven.apache.org/maven2/org/springframework/boot/spring-boot-dependencies/3.5.9/spring-boot-dependencies-3.5.9.pom) 管理的 [Connector/J 9.5.0](https://dev.mysql.com/doc/relnotes/connector-j/en/news-9-5-0.html) 官方列出 Server 8.0+；[Connector/J 8.0.33](https://dev.mysql.com/doc/relnotes/connector-j/en/news-8-0-33.html) 明列 5.7，可作旧版兼容验证参照，不是建议全项目降级。此例不代表所有 Boot 3 版本或实际连接结果。[MySQL 5.7 于 2023-10-25 转入 Sustaining Support](https://www.mysql.com/support/eol-notice.html)。[PG 支持周期](https://www.postgresql.org/support/versioning/)：14 于 2026-11-12 结束，15 至 2027-11-11。

## 其他候选契约与验收

- key 首期仅支持 `String`、`int`/`Integer`、`long`/`Long`、`UUID`；整数用十进制，UUID 用标准小写文本，String 原样。按事件声明类型编码，创建与查询、改期、取消共用规则，超限拒绝，不截断。
- 时间统一为 UTC 毫秒；Java 用 `Instant`，MySQL 用 `DATETIME(3)` 并按 UTC 读写，PG 用 [`timestamptz(3)`](https://www.postgresql.org/docs/15/datatype-datetime.html)。计划时间若细于毫秒向上取整，避免提前执行；[PG 的 CURRENT_TIMESTAMP 为事务开始时间](https://www.postgresql.org/docs/15/functions-datetime.html)，租约裁决要区分实时取时和事务时间。
- payload 仅作为 JSON 整体读写，建议 MySQL `LONGTEXT`（utf8mb4）、PG `TEXT`，不依赖库内 JSON 运算。监听注解只覆盖总领取次数、初始退避、最大退避；不覆盖线程池或租约。
- 先在隔离环境以候选服务器与明确的驱动组合验证重复创建、索引与事务提交，再用两个 Worker 验证并发领取、租约恢复、纯 DB 和 Redis 降级路径。记录有效领取数、条件更新未命中数、锁等待和到期至领取 p99。当前没有实测结果。
