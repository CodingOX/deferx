# DeferX AGENTS.md

## 仓库定位与真相源

- DeferX 是 Spring Boot 延迟任务调度 Starter：DB 为任务真相源，Redis 为可选低延迟唤醒组件。
- 领域术语：`GLOSSARY.md`；架构决策：`docs/adr/`；V1 整体实施及验收：`docs/specs/2026-12-23-deferx-v1.md`；Worker 实现与验收契约：`docs/specs/2026-12-23-deferx-v1-worker.md`；接口与配置评审：`docs/reviews/`；建表脚本：`docs/sql/`；V1 叙事总览：`docs/2026-12-22-v1-design.md`（不是可实现契约）。
- 当前阶段：**设计与规格**。仓库内没有代码、`pom.xml` 或构建脚本，唯一可实现契约是 `docs/specs/` 与 ADR。

## 核心命令

目前**没有**构建、测试或 Lint 命令（无 `pom.xml`）。不要凭经验臆造 `mvn` 命令；骨架落地后补进本节，并同时更新 `README.md`。

## 架构与修改红线

- **不重开已批准的 ADR**：ADR 标题下标注「已确认」的内容视为定案；待决项集中在 `docs/reviews/2026-12-23-v1-scope-alignment.md`。
- **文档状态如实标注**：区分「已确认」「讨论中」「待工程/实库验证」。当前所有验收结论都**未实测**（无容器运行、无 DDL 执行、无 DB/Redis 实测），不得写成已验证。
- **双库 DDL 是唯一来源**：`docs/sql/deferx-mysql.sql` 与 `docs/sql/deferx-postgresql.sql` 必须语义同步；验收直接用这两份脚本，禁止复制出只为测试过关的方言变体；Starter 不自动建表。
- **持久化与调度契约禁止偏离**（见 ADR-0002/0004/0007/0012）：单表 `deferx_task` 保存活跃与终态任务，唯一约束只限制活跃任务；不引入 Leader、额外待执行队列或 `SKIP LOCKED`；租约以 DB 时间裁决。
- **事件路由键**：`event_type` 必须来自显式稳定的 `@DeferXType` 名称，禁止用 Java 全限定类名作持久化路由键（ADR-0001/0011）。
- **技术基线**：纯 Java 17（不引入 Kotlin 运行时依赖）、Spring Boot 3.0.x 起的 3.x，三个 Maven 模块 `deferx-core` / `deferx-spring-boot-autoconfigure` / `deferx-spring-boot-starter`，统一 `maven.compiler.release=17`；不引入 Java 21 独有 API 或虚拟线程（ADR-0008）。
- **Redis 可选且默认关闭**：只有显式 `deferx.redis.enabled=true` 才启用；配置错误启动失败，Redis 暂时离线不得阻断启动或 DB 调度；ZSET 与唤醒频道前缀按应用+环境隔离，无可靠前缀时启动失败，不用共享兜底值（ADR-0009/0013）。
- **命名契约**（ADR-0016/0017）：Maven `groupId` `io.github.codingox`、基础包名 `io.github.codingox.deferx`；配置前缀 `deferx.*`、环境变量前缀 `DEFERX_`、表名 `deferx_task`、索引与约束 `uk_deferx_task_*` / `idx_deferx_task_*` / `ck_deferx_task_*`；公开配置 V1 仅 19 项（见 `docs/reviews/2026-12-23-v1-configuration.md`）。
- **术语**：写作与命名使用 `GLOSSARY.md` 的定义，注意其 `_Avoid_` 条目（如避免把业务标识称作「任务 ID」「执行标识」）。

## 文档与 Git 约定

- 日期前缀：`docs/reviews/` 与 `docs/specs/` 的文件以 `YYYY-MM-DD-` 开头；ADR 命名 `docs/adr/NNNN-slug.md`，编号递增不复用。
- 提交信息采用 Conventional Commits 风格（`docs:`、`feat:`、`fix:`）。
- 远端：`origin` = `github.com:CodingOX/deferx`，默认分支 `main`。
- 变更权威文档（ADR/DDL/规格）时，同步检查 `README.md` 与 `GLOSSARY.md` 中的相关表述与链接。

## Agent skills

### Issue tracker

使用 GitHub Issues（`CodingOX/deferx`）管理规格与工单。详见 [issue-tracker.md](docs/agents/issue-tracker.md)。

### Domain docs

采用 single-context 布局，统一维护根目录 `GLOSSARY.md` 与 `docs/adr/`。详见 [domain.md](docs/agents/domain.md)。
