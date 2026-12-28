---
name: deferx-integration
description: 为 Java 或 Kotlin 的 Spring Boot 3 应用生成 DeferX 接入脚手架，或只读审查调度接入改动。适用于 MySQL/PostgreSQL 建表、同事务调度、幂等监听、事件改期和兼容演进、最终失败通知、19 项配置及上线容量核算。
---

# DeferX 接入与审查

## 开始前

1. 确认目标工程实际使用的 DeferX 版本、Java/Kotlin、数据库方言、相关事件与改动范围，以及是**生成**还是**只读审查**。能从依赖声明、迁移或变更中核实的先核实；否则列出待确认项，不猜生产参数。
2. 阅读对应版本的 [使用手册](../../docs/guides/usage-guide.md)（公开签名见 §8）、[运维排障手册](../../docs/guides/operations-guide.md)（容量见 §2）、[术语表](../../GLOSSARY.md) 和 [配置清单](../../docs/reviews/2026-12-23-v1-configuration.md)。以该版本的源码、已确认 ADR/规格和对应方言 DDL 为准；缺少版本或权威资料时不要凭印象补接口、配置或容量数字。此 Skill 面向 V1：只使用 `deferx-core` 的 15 个公开契约与固定 19 项 `deferx.*` 配置，不引用 Starter 内部类。
3. 新接入默认纯 DB。在外部输出中使用通用名称和占位符，不收集或复述凭据、内部地址、真实业务标识或载荷。本 Skill 不执行数据库迁移、不修改已部署应用，不替代上线验证。

## 模式 A · 生成接入脚手架

按 [Java/Kotlin 接入参考](references/scaffold.md) 产出可审查的文件或补丁，明确哪些部分需要接入方实现。只有用户要求修改目标工程时才落盘。

1. **依赖与迁移**：按目标版本引入 Starter，确认应用提供 Spring JDBC、匹配的 `DataSource` / 本地 `ResourceTransactionManager`；在启用 Starter 前由接入方运行 [MySQL DDL](../../docs/sql/deferx-mysql.sql) 或 [PostgreSQL DDL](../../docs/sql/deferx-postgresql.sql)。不设计变体、不自动建表。Redis 或 Micrometer 只在需要时另接入。
2. **事件与投递**：声明稳定的 `@DeferXType` 和语义稳定的 `@DeferXKey`。在可代理的业务事务中先写业务数据，再用同数据源调用 `schedule`；区分 `Created`（外层提交后才生效）和 `AlreadyExists`（不覆盖、不破坏外层事务）。Kotlin 明确字段注解与私有 Jackson 的构造参数绑定；检查事务代理确实生效。
3. **监听**：使用 Spring Bean 的 public、非 static、同步 `void`/Kotlin `Unit` 方法。按业务标识用 DB 最新状态与截止时间做原子条件更新；已无须处理就正常返回。外部副作用另做幂等，区分同任务的 `context.taskId()` 与跨任务的业务操作标识。修改业务截止时间时，单独处理 `reschedule` 的结果，不从旧载荷取值裁决。
4. **通知与配置**：需要通知时生成 `DeferXTerminalFailureNotifier` 和应用自管的有界异步执行器；不在回调里执行外部 IO 或等待。清单内已有默认时不强行配置；单列 Spring/HikariCP 等外部配置，不能冠以 `deferx.*`。容量数字只作对应测试情形的参考。
5. **交付**：列出待替换的业务条件和验证项（同事务回滚无任务、活跃重复不覆盖、重复消费/已完成/截止时间变化、DDL/代理生效；若启用通知，再测队列饱和不阻塞与 DB 对账）。按下面七条自审并区分已验证与未验证。

## 模式 B · 审查接入改动

1. 只读追踪改动及其上下游：依赖、迁移和部署顺序，事件/历史版本、事务入口、监听及其 DB 写入和副作用、改期路径、失败通知的实际调用链，以及各环境的有效配置和容量证据。配置要展开 YAML、profile、环境变量和部署模板；仅搜 `deferx.` 字面量不能覆盖这些入口。
2. 逐项执行 [七条护栏](references/review-guardrails.md)，为 **R1–R7** 各给一个结论：`PASS`（有证据）、`BLOCK`（命中反例或必要的放行证据缺失）、`N/A`（路径确实未使用，说明依据）。例如找不到外部迁移记录不是「确认未建表」，而是「缺证据，不能放行」。没有执行测试不得写「实测通过」。
3. 先列阻断项，每项写出**编号、位置或缺失证据、影响、最小修复、复验方式**；再列其余结论。只要有一个 `BLOCK` 就不建议合入/上线，不自动修复、推送或发布。无需执行真实业务 SQL、发外部通知或访问生产环境才能完成审查。
