# 使用 DeferX 命名空间，区分任务与事件类型

2026-12-23 · 已确认。将品牌与技术命名统一到 DeferX；本决策只改名称，不改变 V1 的调度语义。当前尚未实现或发布 Starter，因此不保留旧名称别名，也不提供表迁移脚本。

- **品牌与工程**：展示名为 `DeferX`，根目录为 `deferx`；Maven 模块为 `deferx-core`、`deferx-spring-boot-autoconfigure`、`deferx-spring-boot-starter`。Java 包名使用 `deferx` 作为项目名称段；完整包名和 Maven `groupId` 留待确定发布主体（已由 [ADR-0017](./0017-maven-coordinates.md) 确认为 `io.github.codingox` 与 `io.github.codingox.deferx`）。
- **接入契约**：Java 使用 `DeferXScheduler`、`@DeferXType`、`@DeferXKey`、`@DeferXListener`、`DeferXContext`、`DeferXSnapshot`、`NonRetryableDeferXException` 和 `ActiveTaskStatus`；示例变量名为 `deferX`。配置命名空间为 `deferx.*`，环境变量前缀为 `DEFERX_`，Redis 自动生成的前缀为 `deferx:<环境>:<应用名>`，显式前缀仍优先。
- **领域与存储**：Task 是一条具体的延迟执行计划，Event Type 是其携带的业务事件类型，例如 `ORDER_TIMEOUT`。两库任务表统一为 `deferx_task`，事件类型字段为 `event_type`。索引及具名约束按 `uk_deferx_task_*`、`idx_deferx_task_*`、`ck_deferx_task_*` 命名；列类型、索引列序和约束语义不变。
- **不变项**：保留 `taskId`、`executionId`、`claimToken`、状态值、操作方法及结果语义（注：`0.1.0-RC1` 发布前由 [ADR-0020](./0020-pre-release-api-consistency.md) 将 `DeferXContext.executionId()` 统一收口为 `taskId()`）。19 项公开配置只改前缀，默认值不变；数据库和 Redis 验收仍未执行。

接入示例见 [Java API 契约](../reviews/2026-12-23-java-api.md)，物理标识见[双库 DDL](../sql/2026-12-23-deferx-schema.md)，领域用语见[术语表](../../GLOSSARY.md)。
