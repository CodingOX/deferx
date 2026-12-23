# 事件身份、重试计数与领取恢复语义

- 日期：2026-12-23
- 状态：已确认（字段长度由 [ADR-0007](./0007-database-and-storage-contract.md) 补齐，API 见 [ADR-0010](./0010-java-api-contract.md)，执行参数仍待实测）

## 背景

独立规格审查发现，强类型事件持久化后需要与 Java 类型解耦；重复任务的业务幂等标识不能和每轮领取的 fencing token 混为一谈；租约过期恢复也必须明确尝试次数和状态字段变化，否则崩溃循环可能绕过重试上限。

## 决策

### 持久化事件身份

1. `event_type` 必须来自稳定、非空的 `@DeferXType` 名称，不使用 Java 全限定类名作为 DB 路由标识。
2. 同一应用内按 `event_type` 名称校验监听方法唯一性；重复名称或缺少名称均导致启动失败。
3. 事件 payload 使用 JSON。V1 不增加 schema version；滚动部署期间旧、新消费者必须兼容读取旧、新 payload。仅允许向后兼容的新增可选字段；不兼容的字段删除、改名或改类型，须先排空/迁移仍可能被消费的旧任务。

### 业务 key 精确比较

1. String 类型业务 key 保持原 Unicode 字符序列，不自动 trim、折叠大小写或做 Unicode 规范化；精确不同的字符序列代表不同 key。未声明 `@DeferXKey` 才表示无业务 key；若显式声明的值为 `null` 或无法稳定序列化，schedule 抛出 `IllegalArgumentException`；空串仍是一个明确的 key 值，不等同于未声明。
2. 为避免数据库默认 collation 改变语义，`active_key` 存储规范 key 的 UTF-8 字节（MySQL 二进制列、PostgreSQL `BYTEA`）；`event_type` 也必须以跨库一致的精确比较语义建立唯一索引。
3. 类型、稳定格式与字节上限见 [ADR-0007](./0007-database-and-storage-contract.md)。两库都须验证完整索引及边界值。

### 尝试次数与租约恢复

1. 每次 DB 成功领取时，在同一原子状态变更中递增 `attempts`。`max-attempts` 表示最多成功领取次数且包含首次领取；领取后、Handler 入口前崩溃也计一次，避免无法进入 Handler 的崩溃循环无限恢复。
2. 监听正常返回→`SUCCESS`；普通异常按封顶指数退避；明确不可重试异常→`FAILED`；达到最大领取次数后不能再安排重试。
3. 租约过期恢复按同一已消耗的领取次数上限裁决：尚有额度时转为 `PENDING` 并设置退避后的 `execute_at`；没有额度时转终态 `FAILED`。恢复更新必须以 `status=PROCESSING` 且 `lease_until` 已到期为条件，防止覆盖仍有效的续租或并发终结。
4. 从 `PROCESSING` 回到 `PENDING` 时，在同一次 DB 更新中清空本轮 `claim_token`、`claimed_at`、`lease_until` 和 `execution_deadline`，并保持活跃 `active_key`。`PENDING` 同时表达首次等待与退避等待，不增设 `RETRYING` 存储状态。
5. 退避期间的改期只更新 `execute_at`，保留 `attempts`；取消退避任务按普通未领取任务取消。`PROCESSING` 上的改期/取消遵循 DB 领取先后，返回已领取时不得假称可撤销。

### 稳定幂等 ID 与本轮领取 token

1. `taskId` 在同一任务所有重试之间稳定，可作为 `DeferXContext.executionId()` 提供给业务幂等使用。
2. 每次成功领取生成全新的 `claimToken`，只用于续租和最终状态更新的 fencing，不用作跨重试的业务幂等键。
3. 同一业务 key 在终态后新建任务必须生成新 `taskId`，因此不会与旧任务的幂等标识混淆。

### Redis 成员与关停续租

1. ZSET member 使用每条任务唯一且不复用的 `taskId`，score 使用当前 `execute_at`；不使用 `business_key`/`active_key`。因此无业务标识任务也能使用 Redis 快路径，改期为更新同一成员的分值。
2. 优雅关停的等待窗口内，仍在执行的处理器继续租约续租；处理结束或等待超时后才停止续租。超时后由 DB 中真实租约决定恢复，不能由旧 Worker 强行续回。

### 唯一冲突与业务事务

在 MySQL 与 PostgreSQL 上分别实现不破坏外层事务的预期唯一冲突路径，并把冲突映射为「已存在」。非预期 SQL/约束错误不能被当作重复吞掉。两库都必须用真实事务验收：发生业务 key 冲突后，调用方同一业务事务仍可继续写入并提交。

## 后果

- 同一类业务 key 的比较规则在两库间显式一致，不依赖默认 collation；代价是 DDL 需分别配置二进制列/精确比较方式，并核验索引长度。
- Handler 尚未开始即崩溃仍消耗一次领取额度，牺牲少量潜在业务执行机会，换取上限对基础设施崩溃循环有效。
- 无 schema version 减少格式复杂度，但要求 V1 任务 payload 在其存活期间长期遵守向后兼容；若未来业务需要破坏性演进，需先排空/迁移，不可直接改字段。
- DDL、方言 SQL、序列化兼容、租约恢复及 fencing 仍须在隔离的 MySQL/PostgreSQL + Redis 两 Worker 集成测试中验证；本文不声称已经实测。
