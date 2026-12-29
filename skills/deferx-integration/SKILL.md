---
name: deferx-integration
description: >
  DeferX 是 Spring Boot 延迟任务调度 Starter：在同一应用、同一数据库里安排「过一段时间再做」的业务动作
  （如订单超时关单），任务以 DB 为真相源，到期后至少执行一次；不是 Cron，不是消息队列。
  当用户要接入 DeferX、问接入注意点、按启动失败/到期不执行/AlreadyExists/重复投递排障，
  或只读审查调度接入改动时使用。覆盖 Java/Kotlin、Spring Boot 3、MySQL/PostgreSQL 建表、
  同事务调度、幂等监听、改期取消、事件兼容、最终失败通知与 19 项配置。
  复制本目录即可在目标工程独立使用，不依赖 DeferX 仓库 docs。
---

# DeferX 接入、排障与审查

**DeferX 干什么：** 把「到期后再按最新业务状态做一次」做成同应用、同库的延迟任务。典型场景是订单超时关单、预约占用到期释放。业务写入和 `schedule()` 走同一事务；到期后 Worker 调用同步监听。**DB 是唯一真相源**，Redis 只是可选低延迟唤醒。不是 Cron、不是 MQ；监听至少一次，业务必须自己做幂等条件更新。

> 本目录是**可独立复制的闭包**。所有 `references/` 路径相对本 `SKILL.md` 所在目录解析，不相对目标工程 cwd，也不依赖 DeferX 仓库的 `docs/`、`examples/` 或 ADR。只复制本文件会丢失建表脚本、配置契约和排障手册，必须整目录复制。

适用 DeferX **V1**：`deferx-core` 15 个公开契约、固定 19 项 `deferx.*` 配置，及 `io.github.codingox.deferx.autoconfigure` 的 4 个可选 Redis SPI。目标工程的 Starter 版本须与此契约一致；对不上时列出差异，不凭印象补接口。

## 适用 / 不适用

**用本 Skill，当用户要：**

- 在业务工程里接入 DeferX（生成依赖、DDL、事件、调度、监听、可选通知）
- 问接入要注意什么、怎么验证
- 按启动报错或运行现象排查（到期不执行、AlreadyExists、重复投递、Redis、最终失败）
- 只读审查已有接入改动是否可上线

**不要用本 Skill：**

- 修改 DeferX 框架本身、Worker 内部类、ADR / 规格 / 本仓文档
- 自动建表、手工改 `deferx_task.status` / `attempts` / `execute_at`、向 Redis ZSET 塞成员
- 把 DeferX 当 Cron、通用 MQ、跨应用队列或“保证只执行一次”的框架

## 开始前

1. 确认目标工程的 DeferX 版本、Java 还是 Kotlin、MySQL 还是 PostgreSQL、是**接入**、**排障**还是**只读审查**。能从 `pom.xml` / `build.gradle`、迁移脚本、启动日志核实的先核实；否则列出待确认项，不猜生产参数。
2. 只读本目录：按下方路由打开对应 `references/`，不要去目标工程或网络上找 `docs/guides/usage-guide.md`。完整人类手册（GitHub `CodingOX/deferx`）是可选补充，不是运行本 Skill 的前提。
3. 新接入默认纯 DB（`deferx.redis.enabled` 保持默认 `false`）。外部输出用通用名称和占位符；不收集凭据、内部地址、真实业务标识或载荷。
4. 本 Skill 不执行生产库迁移、不改已部署应用、不替代上线压测。只有用户要求修改目标工程时才落盘。

## 路由（先读对应参考，再动手）

| 用户意图 | 必读 | 按需 |
| --- | --- | --- |
| 接入 / 生成脚手架 | [integrate.md](references/integrate.md) → [scaffold.md](references/scaffold.md) | [config.md](references/config.md)、[sql/](references/sql/) |
| 接入时要注意什么 / 怎么验证 | [integrate.md](references/integrate.md) | [config.md](references/config.md) |
| 启动失败、到期不跑、重复执行、Redis、最终失败 | [troubleshoot.md](references/troubleshoot.md) | [config.md](references/config.md) |
| 只读审查能否合入/上线 | [review-guardrails.md](references/review-guardrails.md) | [integrate.md](references/integrate.md)、[config.md](references/config.md) |

生成代码时只使用 `io.github.codingox.deferx` 公开类型及 `io.github.codingox.deferx.autoconfigure` 的 4 个可选 Redis SPI，禁止引用 Starter 内部包（`...internal...`）。

## 三条硬边界（始终生效）

1. **DB 是唯一真相源**。`deferx_task` 保存活跃与终态；Redis 只是可选低延迟唤醒，默认关闭。Redis 暂时离线不得丢任务；无可用 Redis 接入源/依赖却打开开关则启动失败。
2. **Starter 不建表、不建连接池**。接入方先按方言执行本目录 [sql/deferx-mysql.sql](references/sql/deferx-mysql.sql) 或 [sql/deferx-postgresql.sql](references/sql/deferx-postgresql.sql)，再启用 Starter。业务写入与 `schedule` 必须走同一 `DataSource` + 本地 `ResourceTransactionManager`。
3. **监听至少一次、框架不对业务副作用去重**。用 DB 最新状态做原子条件更新；不要信事件快照，不要用 `claimToken` 当幂等键，不要手工改任务表“修复”。

## 模式 A · 接入

1. 读 [integrate.md](references/integrate.md)，按目标语言/方言从 [scaffold.md](references/scaffold.md) 产出可审查的文件或补丁，并标明哪些部分必须由接入方改成真实业务条件。
2. 依赖、DDL、事件、同事务 `schedule`、同步幂等监听、验证项按 integrate 的顺序交付；Redis / Micrometer / 最终失败通知只在用户明确需要时追加。
3. 交付时列出：待替换的业务条件、验证清单、已验证 vs 未验证。不要宣称“已在生产跑通”。

## 模式 B · 排障

1. 读 [troubleshoot.md](references/troubleshoot.md)。先分流：**启动失败**还是**运行时**，再按关键字/现象落到具体条目。
2. 证据来自目标工程的启动日志、配置（YAML / profile / `DEFERX_`）、只读 SQL 和线程栈。证据不足就说“根因待确认”并给一条最小验证，不编造。
3. 禁止建议 `UPDATE deferx_task SET status=...`、重置次数、复制旧 payload 重插、手工改 Redis 索引。补偿只走业务入口或新的 `schedule()`。

## 模式 C · 审查

1. 只读追踪改动及其上下游：依赖、迁移顺序、事件/历史版本、事务入口、监听 SQL 与副作用、改期路径、通知回调链、各环境有效配置。
2. 逐项执行 [七条护栏](references/review-guardrails.md)，**R1–R7** 各给 `PASS` / `BLOCK` / `N/A`。找不到迁移记录不是“确认未建表”，而是“缺证据，不能放行”。没跑测试不得写“实测通过”。
3. 先列阻断项（编号、位置或缺失证据、影响、最小修复、复验方式），再列其余结论。有一个 `BLOCK` 就不建议合入。不自动修复、推送或发布。

## 给 DeferX 仓维护者

改公开契约（含 `deferx-core` 与 autoconfigure 公开 Redis SPI）、19 项配置或权威 DDL 时，必须同步本目录（尤其 `references/sql/` 与 `docs/sql/` 保持一致，`config.md` 与配置清单一致）。不要在本 Skill 里重新加上对 `docs/` 的相对链接——那会让复制到业务仓的副本立刻失效。
