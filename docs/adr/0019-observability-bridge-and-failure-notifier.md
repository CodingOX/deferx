# 可选指标桥接与尽力而为通知回调（不引入物理死信队列）

2026-12-25 · **已确认并实测**（L1 132/132 + MySQL 5.7.44 / PostgreSQL 15.20 双库 L2 14/14，含 C3 回归）。补充 [ADR-0014](./0014-final-failure-and-compensation.md)，沿用 [ADR-0004](./0004-single-table-active-key.md)、[ADR-0008](./0008-java-baseline-and-task-identity.md) 与 [ADR-0015](./0015-starter-switches-and-retention.md)。不修改既有双库 DDL、五态模型、19 项公开配置与重试/租约语义。

## 背景

[ADR-0014](./0014-final-failure-and-compensation.md) 确立了「最终失败由 Starter 记录，告警和补偿由接入方负责」的边界。当前实现已在内部完成五阶段低基数聚合（`WorkerObservability`）与最终失败提交后的单行脱敏 `ERROR` 日志，但接入方仍缺少两个轻量、可编程的扩展口子：

1. 将现有内部运行指标桥接到应用自己的监控系统（如 Micrometer / Prometheus / OpenObserve），按业务需要在平台侧配置单次告警或时间窗口阈值告警。
2. 在最终失败已提交后获得一次可选回调，用于将事件桥接到应用自身的告警网关或审计通道，而无需解析文本日志。

同时，需明确评估是否在当前阶段引入物理死信队列（DLQ / 独立死信表）。

## 决策

- **不引入物理死信队列**：不新增 `deferx_dlq` 表或外部死信队列，也不在终态流转时跨表搬运记录。
  - `deferx_task` 的 `status=4 (FAILED)` 已具备逻辑死信集的关键属性：调度与恢复索引均以 `status` 为前导列，不会干扰活跃任务领取；终态同事务释放 `active_key`，不阻塞同业务标识重新创建任务；`deferx.cleanup.failed-retention=never` 已支持独立永久保留（清理器本轮不查询 `status=4`）。
  - 引入物理死信表会打破 [ADR-0004](./0004-single-table-active-key.md) 单表契约，增加双库 DDL 与搬运事务复杂度，且容易制造「可从死信一键重放」的误导，违背 [ADR-0014](./0014-final-failure-and-compensation.md) 先核实外部副作用再补偿的原则。
  - 若未来出现千万级历史压主表，演进方向是**冷热归档**；若要求每条最终失败 100% 可靠外发工单/MQ，演进方向是**持久化投递游标 / Outbox**，而非简单挪表。
- **可选 Micrometer 指标桥接**：在 `deferx-spring-boot-autoconfigure` 中以 `<optional>true</optional>` 引入 Micrometer，仅在类路径存在 `MeterRegistry` 且容器内存在对应 Bean 时自动装配。
  - 直接复用 `WorkerObservability` 既有低基数计数与耗时聚合，通过事件驱动的增量 `MetricsSink` 桥接（不基于 `snapshot()` 轮询），不新增第二套采样口径，不改变现有日志发射行为。
  - 成功任务计划到终态时延指标 `deferx.task.scheduled_to_finished` 按 **`event_type`** 拆分（保留内部全局 `scheduledToFinishedStats` 以兼容既有测试）；Micrometer `Timer` 中若出现负时钟差则截断为 `0L` 以保证计数一致。
  - 标签严格限定为低基数枚举与 `event_type`，严禁包含 `taskId`、`businessKey`、`claimToken`、异常原文、`payload` 或 `remark`。
  - Starter 不内置告警阈值、静默规则或钉钉/邮件/Webhook 发送器；「单次即报」「窗口阈值」「值班升级」继续由接入方观测平台配置。
- **可选「尽力而为」最终失败通知回调 SPI**：在 `deferx-core` 新增零 Spring/Micrometer 依赖的函数式通知接口及最小脱敏事件记录类型，在 `deferx-spring-boot-autoconfigure` 中通过 `ObjectProvider` 收集多个可选 Bean；无实现时零开销。
  - **触发时机**：仅在 `COMPLETE_TERMINAL_FAILED` 或过期租约恢复将任务写入 `status=4 (FAILED)` 且 DB 确认 `COMMITTED` **之后**调用。等待重试、失权被拒、连接失败、锁超时或提交结果未知均不触发。
  - **载荷最小化**：仅携带 `taskId`、`eventType`、`attempts`、`maxAttempts`、`category`（`deferx-core` 公开枚举 `TerminalFailureCategory`）、`subReason`（`deferx-core` 公开枚举 `TerminalFailureSubReason`）、`lastError`（原名 `sanitizedLastError`，`0.1.0-RC1` 发布前由 [ADR-0020](./0020-pre-release-api-consistency.md) 统一收口为 `lastError`，脱敏限长语义不变）、`finishedAt`，不传递 `payload`、`businessKey`、`remark`、`claimToken` 或原始异常对象。
  - **执行模型**：在 Worker 收尾线程**同步调用**，框架不内置异步队列或额外线程池；外部 IO、阻塞与异步化由接入方实现自行负责（并在 Javadoc 中明确提示阻塞会占用收尾线程及执行槽释放时机）。
  - **可靠性与故障隔离**：契约明确为 **at-most-once（尽力通知，不保必达）**。DB 提交后进程立即崩溃或回调抛出异常均可能漏通知，精确事实始终以 DB `status=4` 为准。回调异常必须被独立捕获隔离，绝不回滚任务终态、不阻断其他通知 Bean、不阻止执行槽释放。

## 代价与边界

- **不是可靠失败投递**：本决策不解决「DB 已提交但进程崩溃导致通知丢失」；仍要求逐条必达的业务场景需另立需求评估持久化通道。
- **不替代精确账本**：内存指标会随重启清零并按副本分散，区间精确失败总数与单条历史排查仍以 DB `status=4`（保留期内）为准。
- **保留期约束不变**：默认 `failed-retention=30d` 仍会按 `finished_at` 分批清理已进入 `FAILED` 终态的行；`PENDING` 与 `PROCESSING` 活跃任务永不被清理。需要长期保留的业务应显式调大或设为 `never`（永久保留不等于已完成归档）。
- **设计草案详情**：公开接口签名、指标映射清单、口径红线、验收项与待确认点见[设计草案](https://github.com/CodingOX/deferx/blob/v0.2.0/docs/reviews/2026-12-25-observability-and-failure-notifier-draft.md)。
