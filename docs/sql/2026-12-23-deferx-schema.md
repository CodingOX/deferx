# DeferX V1 双库建表设计 · 2026-12-23

状态：评审稿，未执行 DDL。已定契约见 [ADR-0006](../adr/0006-persistent-identity-retry-and-recovery.md) 和 [ADR-0007](../adr/0007-database-and-storage-contract.md)。

- [MySQL 5.7.44 / InnoDB](./deferx-mysql.sql)：连接须支持 utf8mb4，开启严格模式。不能依靠 5.7 的 CHECK 拦截非法状态。
- [PostgreSQL 15](./deferx-postgresql.sql)：数据库编码 UTF8；可在同一事务中建空表及三个普通索引，不用于在线改造已有大表。

每个应用独占一张 `deferx_task`，按方言二选一。不是升级脚本，不删除旧表，不用 `IF NOT EXISTS` 掩盖结构差异。Starter 必须在两库执行同样的入参校验和条件写入，PG 的 CHECK 只是额外防线，不能保证状态迁移合法或代替领取条件。

## 主键生成方式（已确认，见 [ADR-0008](../adr/0008-java-baseline-and-task-identity.md)）

**由应用生成 UUIDv7，不直接用数据库自增值。** MySQL 5.7 重启后从现存最大 ID 重建计数器。假设表中只有 41 和 42，清理终态 42 后重启，下一条可能又是 42；持有旧 ID 的调用方可能误取消新任务，下游也可能因旧幂等记录跳过新任务。依据：[官方说明](https://dev.mysql.com/doc/refman/8.0/en/innodb-auto-increment-handling.html#innodb-auto-increment-initialization)、[5.7.44 初始化实现](https://github.com/mysql/mysql-server/blob/mysql-5.7.44/storage/innobase/handler/ha_innodb.cc#L5845-L5848)。这是机制推演，未在实例重启复现。

[UUIDv7](https://www.rfc-editor.org/rfc/rfc9562.html#section-5.7) 高 48 位是 Unix 毫秒时间戳。相比随机 UUIDv4，相近时间生成的 ID 在索引中通常更集中；仍比 BIGINT 多 8 字节，实际写入收益待测。MySQL 5.7.44 用 BINARY(16)，按标准字节序绑定，不交换时间字段；PG 15 直接绑定 UUID。Redis member 和对外幂等标识使用同一任务 UUID 的标准小写文本。重试沿用原任务 ID；每轮领取独立生成随机 UUIDv4 作为 token，不需要排序。主键冲突不能当作活跃标识重复。

目标是改善索引写入局部性，不要求连续编号。可选用同一生成器内支持同毫秒递增的实现；不依赖跨实例、进程重启或时钟回拨时的严格顺序，也不能据此推断事务提交次序。调度仍以 `execute_at` 和 DB 时间为准，ID 仅用于同分值排序，不保证先进先出。

JDK 17 的 [UUID.randomUUID()](https://docs.oracle.com/en/java/javase/17/docs/api/java.base/java/util/UUID.html#randomUUID()) 生成 v4。v7 已在 [Java 17 最小应用](https://github.com/CodingOX/deferx/blob/v0.2.0/docs/reviews/2026-12-23-java17-compatibility.md)中验证 [UUID Creator](https://github.com/f4b6a3/uuid-creator/blob/uuid-creator-6.1.1/README.md) 的 `UuidCreator.getTimeOrderedEpoch()`，不自行实现发号器。尚未引入依赖或确定库版本。

## 零字符处理（已确认）

[PG 文本列不能存储零字符](https://www.postgresql.org/docs/15/datatype-character.html)。两库统一在执行 SQL 前拒绝含实际 `U+0000` 的业务标识和备注；检查完整备注后才按码点截断。JSON 字符串交给序列化器转义。空字符串仍是合法业务标识，字面文本 `\u0000` 不等于零字符。失败摘要见下一节。

## 失败摘要（`last_error`）

列类型仍为 `TEXT`，不新增列。落库以稳定原因分类为主（例如「租约过期」，不作为公开协议）；仅允许追加经白名单且脱敏的短技术摘要，不直接拼接原始异常消息、堆栈、载荷、业务标识、备注或凭据。写入前将实际 `U+0000` 转为字面 `\u0000`，再将完整摘要截断到最多 1000 个 Unicode 码点，不拆开 UTF-16 代理对。

## 写入与索引契约

`event_type` 和 `active_key` 绑定 UTF-8 字节，不做归一化。`business_key` 存可读文本，`VARCHAR(512)` 按字符计，不能替代应用的 512 字节校验。无标识写两个 NULL；空串对应零长度字节而非 NULL。终态只清空 `active_key`，保留原文。时间均按 UTC 毫秒绑定读写；`updated_at` 随每次变更更新，不靠会话时区或隐式默认值。计划时间入参窗口与对齐不在本文定义，见 [时间入参与持久化边界](https://github.com/CodingOX/deferx/blob/v0.2.0/docs/reviews/2026-12-23-java-api.md#时间入参与持久化边界)。

| 索引 | 键列 | 用途 |
| --- | --- | --- |
| `uk_deferx_task_active` | `event_type, active_key` | 同类型活跃唯一与按键定位，两个索引列最多 576 字节 |
| `idx_deferx_task_execute` | `status, execute_at, id` | 有界读取到期候选，按执行时间和 ID 排序 |
| `idx_deferx_task_lease` | `status, lease_until, id` | 有界扫描过期领取 |
| `idx_deferx_task_finished` | `status, finished_at, id` | 按终态、截止时间有界分批清理 |

| 变更 | 必须满足 | 同一次变更写入 |
| --- | --- | --- |
| 新建 → 0 PENDING | 业务事务内插入，监听配置已解析 | 两个计划时间相同，`attempts=0`，`max_attempts>0`，有键时占用 |
| 改期 → 0 | 仍为 0 | 首次等待同步两个计划时间；退避等待只改 `execute_at`，不重置次数 |
| 领取 → 1 PROCESSING | 仍为 0、到期、次数未耗尽 | 次数加一，设置全新 token、领取时间、租约截止和固定执行期限；提交后才进 Handler |
| 续租 → 1 | 仍为 1、token 相同、租约未到期 | 只延长至本轮固定期限以内，不缩短原租约 |
| 重试 → 0 | 普通失败且持有有效领取，或确认该轮租约已到期；两者均须仍有额度 | 更新退避后的 `execute_at` 和失败摘要，保留活跃标识与次数 |
| 成功 → 2 SUCCESS | 当前有效领取正常完成 | 进入终态 |
| 取消 → 3 CANCELLED | 仍为 0，含退避等待 | 进入终态 |
| 失败 → 4 FAILED | 有效领取明确不可重试或失败且次数耗尽，或过期恢复时次数耗尽 | 更新失败摘要，进入终态 |

离开 1 时统一清空 `claim_token`、`claimed_at`、`lease_until`、`execution_deadline`。所有终态同时写 `finished_at` 并释放 `active_key`，活跃时 `finished_at` 必为空。成功/失败回写必须校验任务、状态、token 和未过期租约；恢复则重新核对本轮 token 和 `lease_until <= DB 当前时间`，不能沿用扫描快照。锁等待跨过租约边界时要以取得行锁后的 DB 时间裁决。

成功任务可用 `finished_at - scheduled_at` 统计计划到成功终态的时延，不等于监听耗时；`claimed_at` 在离开处理中清空，不能作为历史执行耗时来源。监听耗时按实际调用入口与退出采运行指标，不增加列。取消及最终失败分别统计，清理后无法从任务表追溯。

## 终态清理契约

- 清理独立于 Worker，见 [ADR-0015](../adr/0015-starter-switches-and-retention.md)。对成功、取消、最终失败按各自的保留期分别查询；配置为 `never` 的最终失败不发起候选查询或删除。
- 每批使用 DB 当前时间减该状态保留期作为截止时间 `cutoff`。候选按 `status = ? AND finished_at < ?` 查询，`ORDER BY finished_at, id LIMIT ?`。删除仅作用于本批候选 ID，且重新核对相同的终态和同一截止时间；等于截止时间的不删，活跃任务不删。
- 批大小和每轮工作量有内部上限。多个副本可发现同一候选，其他实例已删除的行允许影响零行，不是失败，也不补删范围外记录。索引按上述查询形态设计，扫描量和吞吐待两库实测。

## 验收清单（未执行）

- 验证 UUIDv7 同毫秒批量生成、时钟回拨、多实例并发、任务重试 ID 稳定和两库字节序往返；比较 v4/v7 写入，不以 ID 顺序判定提交先后。
- 验证业务标识或完整备注含实际零字符时，写入前拒绝，字面 `\u0000` 不被误拒绝。失败摘要用含零字符、超长文字和补充平面字符的样本核对转义后的长度及无断裂代理对；含敏感原文的失败用例只保存分类或允许的脱敏摘要，失败状态仍能正常提交。
- 两库分别建空表，核对 19 列、主键和四个二级索引（`idx_deferx_task_finished` 为 `status, finished_at, id`）；验证字节边界、多字节字符、尾空格、空串、无键重复、终态释放及重新创建。验证清理后重启，新 ID 不会被旧句柄定位。
- PG 仅针对活跃唯一索引用 `ON CONFLICT (event_type, active_key) DO NOTHING`；MySQL 只识别指定唯一索引重复，不用 `INSERT IGNORE`。冲突分类、外层事务与验收归属 [活跃唯一冲突与事务](https://github.com/CodingOX/deferx/blob/v0.2.0/docs/reviews/2026-12-23-java-api.md#活跃唯一冲突与事务)。
- 两 Worker 验证同批争抢、跨租约边界的锁等待、过期重领、迟到回写、最后一次领取崩溃、取消与改期竞争；核对纯 DB 与 Redis 降级两条路径。记录数据库和驱动实际版本，静态解析不能替代这些验收。
- 清理（未执行）：混合三种终态与活跃/退避行时，只删各启用终态且 `finished_at <` 该状态 DB cutoff 的行；等于 cutoff 的行保留；`never` 即使更早积累的历史也跳过；删除复核不得误伤待执行或处理中。核对批上限与多副本并发可重复发现且幂等。双库对上述查询做 EXPLAIN，记录扫描量，不承诺性能。
