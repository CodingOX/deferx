# DeferX AGENTS.md

## 仓库定位与真相源

- DeferX 是 Spring Boot 延迟任务调度 Starter：DB 为任务真相源，Redis 为可选低延迟唤醒组件。
- 领域术语：`GLOSSARY.md`；架构决策：`docs/adr/`；V1 整体实施及验收：`docs/specs/2026-12-23-deferx-v1.md`；Worker 实现与验收契约：`docs/specs/2026-12-23-deferx-v1-worker.md`；接口与配置评审：`docs/reviews/`；建表脚本：`docs/sql/`；V1 叙事总览：`docs/2026-12-22-v1-design.md`（不是可实现契约）。
- 当前阶段：**Java 17 骨架、双库基础探针（`#2`）、V1 公开 API / 自动装配 / 双库事务创建（`#3`）与活跃唯一冲突 `AlreadyExists` 及外层事务保护（`#4`，覆盖 MySQL 5.7.44 / 8.0.45 与 PostgreSQL 15）、Worker W-01 到期可执行与满载不预领（`#5`，MySQL 5.7.44 / PostgreSQL 15.20 × 纯 DB / Redis 6.2.24）、W-02 跨租约续租拒绝与过期恢复（`#6`，MySQL 5.7.44 / PostgreSQL 15.20 纯 DB）、W-03 关停跨越领取提交（`#7`，MySQL 5.7.44 / PostgreSQL 15.20 纯 DB）、活跃快照 / 改期 / 取消（`#8`，MySQL 5.7.44 / PostgreSQL 15 × 纯 DB + Redis 6.2 正常路径索引维护）、C2 普通失败重试与最终失败（`#9`，用户接受历史例外后已关票）、连接饥饿 / 锁等待 / 提交结果未知与集中到期争抢（`#13`，MySQL 5.7.44 / PostgreSQL 15.20 × 纯 DB + Redis 6.2.24 离线兜底）、C3 分阶段运行观测与最终失败诊断（`#14`，MySQL 5.7.44 / PostgreSQL 15.20 × 纯 DB + Redis 6.2.24 来源区分）、独立订单关单示范与 `#16` 四层验收报告（含 JDK 17/21 × Boot 3.0.13/3.5.16 兼容矩阵复测 Run 2b/3b/4b 与干净全量 L2 `225/0/0/0`）已落地**（已完成 11 个公开契约、19 项配置、全局禁用零探测、JDBC 唯一匹配与方言/缺表校验、私有 Jackson 隔离、监听注册、4 个 `schedule` 重载、双库活跃唯一键冲突分类/不破坏外层事务，以及 W-01 领取循环 / 固定执行池 / 满载不预领 / Redis Lua 弹出 / 独立 DB 兜底 / 缺 Redis 依赖快速失败与参数校验，W-02 执行期独立续租 / 过期恢复循环 / `claim_token`+`lease_until` 栅栏，W-03 关停不打断领取提交 / 闸门关闭后跳过交接，以及 `#8` 活跃快照 / 改期 / 取消（改期更新 ZSET、取消 ZREM）；`#15` R-01～R-04 已实测（回归锁，生产代码未改）、`#12` 终态分批清理已实测（MySQL 5.7.44 / PostgreSQL 15.20，夹具终态行，不依赖 `#9`）、`#11` C1 事件兼容发布已实测（消费端按 `business_key` 复核，MySQL 5.7.44 / PostgreSQL 15.20 纯 DB）；Redis 故障矩阵 `#10` 已实测（MySQL 5.7.44 / PostgreSQL 15.20 与 Redis 6.2.24 单机，见 [核验记录](docs/reviews/2026-12-24-redis-failure-verification.md)）；`#13` 数据库调用时限、四类失败分类、明确失权停续租、有界回写重试、双池连接饥饿与集中到期争抢已实测（见 [核验记录](docs/reviews/2026-12-24-issue13-verification.md)）；`#14` C3 五阶段归因、低基数聚合、最终失败三分类脱敏日志与只读 DB 定位、成功计划到终态时延分离已实测（见 [核验记录](docs/reviews/2026-12-24-issue14-c3-verification.md)）；`#16` 验收报告见 [docs/reviews/2026-12-25-issue16-v1-acceptance.md](docs/reviews/2026-12-25-issue16-v1-acceptance.md)，**V1 整体核心基线与优先矩阵已实测通过，存在明确披露的 `NOT VERIFIED` 项，不宣称无条件全项 V1 通过**；后续 [ADR-0019](docs/adr/0019-observability-bridge-and-failure-notifier.md) 可选 Micrometer 指标桥接（含 `scheduled_to_finished` 按 `event_type` 拆分）与同步「尽力而为」最终失败通知回调 SPI 已实现并实测（L1 `132/0/0/0`，MySQL 5.7.44 / PostgreSQL 15.20 双库 L2 与 C3 回归 `14/0/0/0`，`deferx-core` 现含 15 个公开契约：原 11 个 + 新增 4 个最终失败通知 SPI，配置仍严格保持 19 项，零 DDL 变更））。W-01 核验见 [docs/reviews/2026-12-23-w01-verification.md](docs/reviews/2026-12-23-w01-verification.md)；W-02 核验见 [docs/reviews/2026-12-24-w02-verification.md](docs/reviews/2026-12-24-w02-verification.md)；W-03 核验见 [docs/reviews/2026-12-24-w03-verification.md](docs/reviews/2026-12-24-w03-verification.md)；R-01～R-04 核验见 [docs/reviews/2026-12-24-w01-r01-r04-verification.md](docs/reviews/2026-12-24-w01-r01-r04-verification.md)；终态清理核验见 [docs/reviews/2026-12-24-issue12-cleanup-verification.md](docs/reviews/2026-12-24-issue12-cleanup-verification.md)；C1 核验见 [docs/reviews/2026-12-24-issue11-c1-verification.md](docs/reviews/2026-12-24-issue11-c1-verification.md)。唯一可实现契约仍是 `docs/specs/` 与 ADR。

## 目录速查

委派子代理或编写评审交接单时，**必须传入仓根相对路径**，不要只传 `DeferXWorker.java` 等裸文件名。

- `deferx-core/src/main/java/io/github/codingox/deferx/` — 15 个公开契约（V1 原 11 个 + ADR-0019 新增 4 个最终失败通知 SPI：`DeferXTerminalFailureNotifier`、`DeferXTerminalFailureEvent`、`TerminalFailureCategory`、`TerminalFailureSubReason`）
- `deferx-spring-boot-autoconfigure/src/main/java/io/github/codingox/deferx/autoconfigure/` — 自动装配、`DeferXProperties`、`DisabledDeferXScheduler`
- `deferx-spring-boot-autoconfigure/src/main/java/io/github/codingox/deferx/internal/{worker,scheduler,event,jdbc,redis,cleanup,metrics}/` — Worker、调度实现、事件编解码、JDBC 仓储/方言、Redis Lua 索引、终态清理、可选 Micrometer 指标桥接
- `deferx-spring-boot-autoconfigure/src/test/java/io/github/codingox/deferx/` — L1 单测在 `internal/*`；L2 容器测试在 `probe/` 与 `scheduler/`；公共夹具在 `scheduler/support/`
- `examples/order-timeout-demo/` — 基于真实 Starter 的独立订单关单示范工程
- `examples/redisun-accelerator-demo/` — ADR-0021 Tier 1：无 Spring Data Redis 的 redisun 原生加速示范（不进根 reactor / autoconfigure 测试依赖）

## 核心命令

本机默认 JDK 若为 21，所有 Maven 命令务必显式指定 JDK 17（以下以 `17.0.15` 为例）：

```bash
# 编译与 L1 快测（默认排除 @Tag("container")）
JAVA_HOME=$(/usr/libexec/java_home -v 17.0.15) mvn clean test

# 核验编译产物字节码版本（均应输出 major version: 61）
javap -v deferx-core/target/classes/io/github/codingox/deferx/internal/DeferXCoreMarker.class | grep "major version"
javap -v deferx-spring-boot-autoconfigure/target/classes/io/github/codingox/deferx/autoconfigure/DeferXAutoConfiguration.class | grep "major version"

# 核验聚合 Starter 依赖树（未执行 mvn install 时需带 -am）
JAVA_HOME=$(/usr/libexec/java_home -v 17.0.15) mvn dependency:tree -pl deferx-spring-boot-starter -am

# 定向运行双库基础探针（需本机 Docker；直接加载 docs/sql/ 权威 DDL）
JAVA_HOME=$(/usr/libexec/java_home -v 17.0.15) mvn test -Pcontainer-test -pl deferx-spring-boot-autoconfigure -am -Dsurefire.failIfNoSpecifiedTests=false -Dtest=MySqlBaselineProbeContainerTest
JAVA_HOME=$(/usr/libexec/java_home -v 17.0.15) mvn test -Pcontainer-test -pl deferx-spring-boot-autoconfigure -am -Dsurefire.failIfNoSpecifiedTests=false -Dtest=PostgresBaselineProbeContainerTest
```

## 设计与评审原则：框架责任边界

> 框架保证自己能够控制的行为；对于无法控制的外部行为，提供隔离机制、可观测性、明确的接入契约和排查指引，而不是无限增加兜底逻辑。

设计或评审故障处理方案时，先回答三个问题：

1. **框架能保证什么？** 用代码落实，并用失败场景的回归测试证明。例如，Worker 能控制自己写入日志的内容，不能只提醒业务方别在异常中携带敏感信息。
2. **外部行为失控时，影响能限制在哪里？** 说明资源上限、失败信号和剩余风险。例如，租约过期后框架能拒绝旧执行者回写，但不能保证业务线程已经退出（[ADR-0012](docs/adr/0012-worker-capacity-lease-and-shutdown.md)）。
3. **接入方如何验证和排查？** 写清接入方需要设置的边界、可观察的信号和复验方法，更新[使用手册](docs/guides/usage-guide.md)或[接入审查护栏](skills/deferx-integration/references/review-guardrails.md)。新增重试、线程池或配置项前，先说明它能提供什么可验证的新保证，以及代价由谁承担。

## 架构与修改红线

- **不重开已批准的 ADR**：ADR 标题下标注「已确认」的内容视为定案；待决项集中在 `docs/reviews/2026-12-23-v1-scope-alignment.md`。
- **文档状态如实标注**：区分「已确认」「讨论中」「待工程/实库验证」。当前骨架编译、Starter 依赖树、双库基础探针、`#3` 公开 API / 自动装配 / 双库事务创建与时间边界、`#4` 活跃唯一冲突 `AlreadyExists`（MySQL 5.7.44 / 8.0.45 与 PostgreSQL 15）、`#5` W-01（双库纯 DB + Redis 6.2.24 到期/满载/独立 DB 兜底/`@Transactional` 代理）、`#6` W-02（双库纯 DB 跨租约拒绝 / 过期恢复 / 旧快照不覆盖已续租行）、`#7` W-03（双库纯 DB 关停跨越领取提交：迟到提交消耗次数、不交接监听、租约到期后另一副本恢复再领）、`#8` 活跃快照 / 改期 / 取消（双库纯 DB + Redis 6.2 正常路径索引维护）及 `#15` R-01～R-04（双库纯 DB + Redis 6.2.24 回归锁，生产代码未改）、`#12` 终态分批清理（双库夹具终态行，独立于 Worker）、`#11` C1（消费端 `business_key` 复核，双库纯 DB）、Redis 断连/隔离矩阵 `#10`（双库与 Redis 6.2.24 单机）、`#13` 与 `#14` 已实测；`#16` 独立示范与四层验收报告已落盘（[docs/reviews/2026-12-25-issue16-v1-acceptance.md](docs/reviews/2026-12-25-issue16-v1-acceptance.md)），V1 整体核心基线与优先矩阵已通过但仍含已披露的 `NOT VERIFIED` 项，不宣称无条件全项 V1 通过。
- **双库 DDL 是唯一来源**：`docs/sql/deferx-mysql.sql` 与 `docs/sql/deferx-postgresql.sql` 必须语义同步；验收直接用这两份脚本，禁止复制出只为测试过关的方言变体；Starter 不自动建表。
- **持久化与调度契约禁止偏离**（见 ADR-0002/0004/0007/0012）：单表 `deferx_task` 保存活跃与终态任务，唯一约束只限制活跃任务；不引入 Leader、额外待执行队列或 `SKIP LOCKED`；租约以 DB 时间裁决。
- **事件路由键**：`event_type` 必须来自显式稳定的 `@DeferXType` 名称，禁止用 Java 全限定类名作持久化路由键（ADR-0001/0011）。
- **技术基线**：纯 Java 17（不引入 Kotlin 运行时依赖）、Spring Boot 3.0.x 起的 3.x，三个 Maven 模块 `deferx-core` / `deferx-spring-boot-autoconfigure` / `deferx-spring-boot-starter`，统一 `maven.compiler.release=17`；不引入 Java 21 独有 API 或虚拟线程（ADR-0008）。
- **Redis 可选且默认关闭**：只有显式 `deferx.redis.enabled=true` 才启用；配置错误启动失败，Redis 暂时离线不得阻断启动或 DB 调度；ZSET 与唤醒频道前缀按应用+环境隔离，无可靠前缀时启动失败，不用共享兜底值（ADR-0009/0013）。物理隔离工厂与原生加速 SPI 见 [ADR-0021](docs/adr/0021-redis-isolation-and-native-accelerator-spi.md)（阶段一已落地；阶段二 redisun 示范已实测，核验见 [docs/reviews/2026-12-29-redis-spi-and-redisun-verification.md](docs/reviews/2026-12-29-redis-spi-and-redisun-verification.md)）：默认仍复用唯一 `RedisConnectionFactory`；`managed(...)` 才允许独立连接；缺 Spring Data Redis 时走 `DeferXRedisAcceleratorFactory`。
- **命名契约**（ADR-0016/0017）：Maven `groupId` `io.github.codingox`、基础包名 `io.github.codingox.deferx`；配置前缀 `deferx.*`、环境变量前缀 `DEFERX_`、表名 `deferx_task`、索引与约束 `uk_deferx_task_*` / `idx_deferx_task_*` / `ck_deferx_task_*`；公开配置 V1 仅 19 项（见 `docs/reviews/2026-12-23-v1-configuration.md`）。
- **术语**：写作与命名使用 `GLOSSARY.md` 的定义，注意其 `_Avoid_` 条目（如避免把业务标识称作「任务 ID」「执行标识」）。

## 文档与 Git 约定

- 日期前缀：`docs/reviews/` 与 `docs/specs/` 的文件以 `YYYY-MM-DD-` 开头；ADR 命名 `docs/adr/NNNN-slug.md`，编号递增不复用。
- 提交信息采用 Conventional Commits 风格（`docs:`、`feat:`、`fix:`）。
- 远端：`origin` = `github.com:CodingOX/deferx`，默认分支 `main`。
- 变更权威文档（ADR/DDL/规格）时，同步检查 `README.md` 与 `GLOSSARY.md` 中的相关表述与链接。
- 验收产物最小入仓集：`docs/reviews/artifacts/<topic>/` 仅入仓精简摘要（`.md`/`.tsv`、关键失败片段、`.diff`/`.patch`、`.sha256`）；后续新增的全量原始 Surefire `TEST-*.xml` 与完整原始 `*.log` 默认本地留存或走 Release 附件，不新增入仓（不回溯删除已跟踪历史证据）。

## Agent skills

### Issue tracker

使用 GitHub Issues（`CodingOX/deferx`）管理规格与工单。详见 [issue-tracker.md](docs/agents/issue-tracker.md)。

### Domain docs

采用 single-context 布局，统一维护根目录 `GLOSSARY.md` 与 `docs/adr/`。详见 [domain.md](docs/agents/domain.md)。
