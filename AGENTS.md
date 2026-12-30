# DeferX AGENTS.md

## 仓库定位与真相源

- DeferX 是 Spring Boot 延迟任务调度 Starter：DB 为任务真相源，Redis 为可选低延迟唤醒。
- 领域术语：`GLOSSARY.md`；架构决策：`docs/adr/`；可实现契约：`docs/specs/`（V1 总规格与 Worker 规格）。历史评审与核验见 [v0.2.0 归档](https://github.com/CodingOX/deferx/tree/v0.2.0/docs/reviews)，不作为当前接入契约；建表：`docs/sql/`。`docs/2026-12-22-v1-design.md` 只是叙事，不是契约。
- **当前制品**：Maven Central 正式版 `0.2.0`（tag `v0.2.0`）；`main` 的 reactor / 各模块 POM 仍为 `0.1.0-SNAPSHOT` 与 `<tag>HEAD</tag>`。日常开发不要把 POM 改成已发布号。给人看的指南写适用下限 `0.2.0+`；Maven 坐标与 `-Ddeferx.version=` 才写真实已发布号。发版扫描见「文档与 Git 约定」。
- **V1 状态**：核心基线与优先矩阵已实测通过，仍有明确披露的 `NOT VERIFIED` 项，禁止写成无条件全项通过。验收总览：[issue16](https://github.com/CodingOX/deferx/blob/v0.2.0/docs/reviews/2026-12-25-issue16-v1-acceptance.md)；版本增量：`CHANGELOG.md`。历史范围对齐见 [V1 范围记录](https://github.com/CodingOX/deferx/blob/v0.2.0/docs/reviews/2026-12-23-v1-scope-alignment.md)。

## 目录速查

委派子代理或写评审交接单时必须传**仓根相对路径**，不要只传裸文件名。

- `deferx-core/src/main/java/io/github/codingox/deferx/` — 15 个公开契约（V1 原 11 个 + ADR-0019 最终失败通知 SPI 4 个）
- `deferx-spring-boot-autoconfigure/src/main/java/io/github/codingox/deferx/autoconfigure/` — 自动装配、`DeferXProperties`、禁用占位调度器，以及 ADR-0021 的 4 个 Redis SPI（`DeferXRedisTarget` / `Accelerator` / `AcceleratorFactory` / `ConnectionProvider`，不进 `deferx-core`）
- `deferx-spring-boot-autoconfigure/src/main/java/io/github/codingox/deferx/internal/{worker,scheduler,event,jdbc,redis,cleanup,metrics}/` — 实现
- `deferx-spring-boot-autoconfigure/src/test/java/io/github/codingox/deferx/` — L1 在 `internal/*`；L2 容器测试在 `probe/` 与 `scheduler/`；夹具在 `scheduler/support/`
- `examples/order-timeout-demo/`、`examples/kotlin-demo/` — 独立消费者示范（只依赖公开 Starter 坐标）
- `examples/redisun-accelerator-demo/` — ADR-0021 Tier 1，不进根 reactor / autoconfigure 测试依赖
- `skills/deferx-integration/` — 给业务仓复制的自包含闭包；接入/排障/审查只读该目录 `references/`（含双库 DDL），禁止相对链接到本仓 `docs/`

## 核心命令

本机默认 JDK 常为 21，Maven **必须**显式 JDK 17（以下以 `17.0.15` 为例）：

```bash
# 编译与 L1 快测（默认排除 @Tag("container")）
JAVA_HOME=$(/usr/libexec/java_home -v 17.0.15) mvn clean test

# 核验字节码 major version: 61
javap -v deferx-core/target/classes/io/github/codingox/deferx/internal/DeferXCoreMarker.class | grep "major version"
javap -v deferx-spring-boot-autoconfigure/target/classes/io/github/codingox/deferx/autoconfigure/DeferXAutoConfiguration.class | grep "major version"

# 核验聚合 Starter 依赖树（未 mvn install 时带 -am）
JAVA_HOME=$(/usr/libexec/java_home -v 17.0.15) mvn dependency:tree -pl deferx-spring-boot-starter -am

# 定向容器测试（需 Docker；直接加载 docs/sql/ 权威 DDL）
JAVA_HOME=$(/usr/libexec/java_home -v 17.0.15) mvn test -Pcontainer-test -pl deferx-spring-boot-autoconfigure -am -Dsurefire.failIfNoSpecifiedTests=false -Dtest=MySqlBaselineProbeContainerTest
JAVA_HOME=$(/usr/libexec/java_home -v 17.0.15) mvn test -Pcontainer-test -pl deferx-spring-boot-autoconfigure -am -Dsurefire.failIfNoSpecifiedTests=false -Dtest=PostgresBaselineProbeContainerTest
```

- `-Dsurefire.failIfNoSpecifiedTests=false` 在**找不到** `-Dtest` 指定类时仍以成功退出（0 测试）。单看 exit code 不能当绿；必须核对 Surefire 实际跑到的类。隔离 worktree 里必须在 **worktree 目录内**跑 Maven，从主仓跑会得到 0 测试假绿。
- TDD 工单：RED 的原始 Surefire 报告在跑 GREEN 前必须另存，避免被后续构建覆盖。

## 设计与评审原则：框架责任边界

> 框架保证自己能够控制的行为；对于无法控制的外部行为，提供隔离机制、可观测性、明确的接入契约和排查指引，而不是无限增加兜底逻辑。

设计或评审故障处理方案时，先回答三个问题：

1. **框架能保证什么？** 用代码落实，并用失败场景的回归测试证明。
2. **外部行为失控时，影响能限制在哪里？** 说明资源上限、失败信号和剩余风险（例如租约过期后拒绝旧执行者回写，但不能保证业务线程已退出，见 [ADR-0012](docs/adr/0012-worker-capacity-lease-and-shutdown.md)）。
3. **接入方如何验证和排查？** 更新[使用手册](docs/guides/usage-guide.md)或[接入审查护栏](skills/deferx-integration/references/review-guardrails.md)。新增重试、线程池或配置项前，先说明它提供什么可验证的新保证、代价由谁承担。

## 架构与修改红线

- **不重开已批准的 ADR**：标题下「已确认」视为定案。文档状态区分「已确认」「讨论中」「待工程/实库验证」，不要把历史核验报告里的数字抄成当前 SLA。
- **双库 DDL 是唯一来源**：`docs/sql/deferx-mysql.sql` 与 `docs/sql/deferx-postgresql.sql` 必须语义同步；验收直接用这两份脚本，禁止测试专用方言变体；Starter 不自动建表。改权威 DDL 时，`skills/deferx-integration/references/sql/` **必须与 `docs/sql/` 字节同步**。
- **时间口径**（ADR-0007）：公开 API 只收 `Instant` / `Duration`（相对延迟从**调用时读到的数据库时间**起算）。MySQL 列是无时区 `DATETIME(3)`，按 UTC 毫秒写字面量、当前时间用 `UTC_TIMESTAMP(3)`，**禁止改成 `TIMESTAMP`**（会跟会话 `time_zone` 走，且 5.7 卡在 2038）。PostgreSQL 为 `TIMESTAMPTZ(3)`，绑 `OffsetDateTime` + `ZoneOffset.UTC`。到期与租约由 DB 时间裁决。
- **持久化与调度契约禁止偏离**（ADR-0002/0004/0007/0012）：单表 `deferx_task` 保存活跃与终态；唯一约束只限制活跃任务；不引入 Leader、额外待执行队列或 `SKIP LOCKED`。
- **事件路由键**：`event_type` 必须来自显式稳定的 `@DeferXType` 名称，禁止用 Java 全限定类名（ADR-0001/0011）。
- **技术基线**：纯 Java 17（不引入 Kotlin 运行时）、Spring Boot 3.0.x 起的 3.x，三模块 `deferx-core` / `deferx-spring-boot-autoconfigure` / `deferx-spring-boot-starter`，`maven.compiler.release=17`；不引入 Java 21 独有 API 或虚拟线程（ADR-0008）。
- **Redis 可选且默认关闭**：只有显式 `deferx.redis.enabled=true` 才启用；配置错误启动失败，暂时离线不得阻断启动或 DB 调度；前缀按应用+环境隔离，无可靠前缀则启动失败（ADR-0009/0013）。三档解析见 [ADR-0021](docs/adr/0021-redis-isolation-and-native-accelerator-spi.md)（核验：[2026-12-29](https://github.com/CodingOX/deferx/blob/v0.2.0/docs/reviews/2026-12-29-redis-spi-and-redisun-verification.md)）：唯一 `DeferXRedisAcceleratorFactory` → 唯一 `DeferXRedisConnectionProvider`（`shared`/`managed`）→ 唯一或 `@Primary` 的 `RedisConnectionFactory`。Factory/Provider 多于 1 个或两类并存一律快失败，**不用 `@Primary` 消歧 SPI**。`managed(...)` 是对 ADR-0009「不新建连接池」的局部修订；入参若已是容器 Bean 则快失败。
- **命名契约**（ADR-0016/0017）：`groupId` `io.github.codingox`、包名 `io.github.codingox.deferx`；配置前缀 `deferx.*`、环境变量 `DEFERX_`、表名 `deferx_task`、索引/约束 `uk_deferx_task_*` / `idx_deferx_task_*` / `ck_deferx_task_*`；公开配置 V1 **仅 19 项**（[配置速查](docs/guides/usage-guide.md#3-19-项配置逐项速查)）。
- **活跃唯一冲突**：只把已识别的 `uk_deferx_task_active` 在内层 JDBC 转为 `AlreadyExists`；不吞主键冲突、死锁与超时，且不得把外层业务事务标成 rollbackOnly。
- **术语**：写作与命名用 `GLOSSARY.md`，注意 `_Avoid_`（不要把业务标识叫「任务 ID」「执行标识」）。

## 文档与 Git 约定

- `docs/specs/` 文件名用 `YYYY-MM-DD-` 前缀；ADR 为 `docs/adr/NNNN-slug.md`，编号递增不复用。
- Conventional Commits（`docs:`、`feat:`、`fix:`）。无用户显式授权时 **不** `commit` / 建分支 / 合并 / `push` / 提 PR。
- 远端：`origin` = `github.com:CodingOX/deferx`，默认分支 `main`。
- 改 ADR / DDL / 规格时，同步检查 `README.md`、`GLOSSARY.md` 与 `skills/deferx-integration/references/`。
- **对外版本文案**：指南只写适用下限（当前 `0.2.0+`），不要写「当前正式版 / `main` 仍为 SNAPSHOT / 历史版本列表」。Maven 坐标与 `-Ddeferx.version=` 必须是真实已发布号（Maven 不认 `0.2.0+`）。
- **每次发版必扫**（按类处理，禁止漏扫、禁止改历史记录）：
  - **跟最新已发布号走**：`README.md` / `README.zh-CN.md` / `docs/guides/usage-guide.md` 的 `<version>`；`examples/*/README.md` 里给独立消费者的 Maven Central 号与 `-Ddeferx.version=`；本文件「当前制品」。徽章若仍指向具体版本目录或 tag，一并改到最新号，或改成不钉版本的动态徽章。
  - **默认不改号**：指南头「适用版本 / 适用制品」保持下限 `0.2.0+`，只有破坏性抬高兼容地板时才改；「自 x.y.z 起」的特性引入句只在该特性首次出现时写一次。
  - **不要改**：`CHANGELOG.md` 历史节、ADR、历史核验归档、各模块 POM 的 SNAPSHOT。`skills/deferx-integration/` 用 `${deferx.version}` 占位，不要写死号。使用手册「代码基线 / 与 vX 源码核对」只在对照新 tag 重核签名后才刷新。
- 验收产物：不要重建 `docs/reviews/`。源码 Git 只保留与相关规格、指南或变更直接相关的精简摘要及必要的脱敏证据。全量 Surefire `TEST-*.xml`、原始日志与其他临时产物保存在本地忽略目录 `.scratch/`、仓外归档或 CI 制品中，不提交到源码 Git。

## Agent skills

- Issue tracker：GitHub `CodingOX/deferx`。[issue-tracker.md](docs/agents/issue-tracker.md)
- Domain docs：根目录 `GLOSSARY.md` + `docs/adr/`。[domain.md](docs/agents/domain.md)
- 业务仓接入：复制 `skills/deferx-integration/` 整目录，不要只复制 `SKILL.md`。
