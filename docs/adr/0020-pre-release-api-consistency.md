# 发布前公开 API 命名与 Record 可空风格一致性收口

2026-12-27 · **已确认**。局部修订 [ADR-0016](./0016-deferx-naming.md) 与 [ADR-0019](./0019-observability-bridge-and-failure-notifier.md) 中的公开标识符命名，以及 [ADR-0010](./0010-java-api-contract.md) 中 `DeferXSnapshot.remark` 的字段类型。当前尚未发布 `0.1.0-RC1`，不保留旧名称别名；不改变双库 DDL、五态模型、19 项公开配置与任何运行时调度语义。

## 背景

在准备首个公开发布（`0.1.0-RC1`）前的业务一致性复核中，发现三处对外公开契约存在命名或风格分叉，以及三处内部实现重复：

1. `DeferXContext.executionId()` 返回的是跨重试稳定的任务 UUID，但业界（Spring Batch / Quartz / Temporal / Airflow）通常把 `executionId` 理解为单次执行标识；全套公开 API 与文档其余位置均使用 `taskId`，导致调用方与手册需反复加括号解释「`executionId` 即 `taskId`」。
2. `DeferXTerminalFailureEvent` 使用 `sanitizedLastError`，而 DB 列（`last_error`）、Worker 内部变量与结构化日志键（`lastError=`）均使用 `lastError`；全系统不存在未脱敏的 `lastError`，在字段名中混入安全修饰词反而制造双字段错觉。
3. 同属 `deferx-core` 的两个公开 `record` 对可空字符串采用了两种风格：`DeferXSnapshot.remark` 为 `Optional<String>`，而 `DeferXTerminalFailureEvent.lastError` 为可空 `String`。

## 决策

- **统一任务标识为 `taskId`**：将 `DeferXContext.executionId()` 更名为 `DeferXContext.taskId()`。对外公开契约仅存在 `taskId`（跨重试稳定），内部仅存在 `claimToken`（单轮租约 fencing），彻底移除 `executionId`。
- **统一失败摘要字段名为 `lastError`**：将 `DeferXTerminalFailureEvent.sanitizedLastError`（及内部 `WorkerDiagnostics.TerminalFailureEvent.sanitizedLastError`）更名为 `lastError`，与 DB 列 `last_error` 及结构化日志键 `lastError=` 全链路一致；脱敏与限长保证继续通过类型契约与 Javadoc 明确声明。
- **统一公开 `record` 可空字符串风格为可空 `String`**：将 `DeferXSnapshot.remark` 从 `Optional<String>` 改为可空 `String`（无备注时为 `null`），遵循 Java Record 避免在组件中嵌套 `Optional` 的惯例，同时提升与 Jackson 序列化及 Kotlin 可空类型的互操作性。`DeferXScheduler.find(...)` 的方法返回值保持 `Optional<DeferXSnapshot>` 不变。
- **内部实现同步收口**：
  - 最终失败回写遇 `EXPLICIT_REFUSAL` 时跳过外层通用 WARN（与成功/重试回写一致），保留事务内失权告警、诊断事件与 `ownershipLost` 停续租逻辑。
  - 删除 `WorkerDiagnostics` 中重复的内部 `TerminalFailureCategory` / `TerminalFailureSubReason` 枚举，直接复用 `deferx-core` 公开枚举；继续保持内部 `TerminalFailureEvent`（含 `claimToken`）与公开 `DeferXTerminalFailureEvent` 的载荷边界。
  - 同包复用 `WorkerObservability.safeEventType()` 统一空白 `eventType` 兜底为 `UNKNOWN`。

## 边界

- `deferx-core` 公开契约总数仍严格保持 15 个，公开配置仍严格保持 19 项，零 DDL 变更。
- 本决策属于 `0.1.0-RC1` 正式发布前的最后一次破坏性 API 整理；正式发版后上述公开签名进入向后兼容约束。
