# DeferX

Spring Boot 延迟任务调度 Starter。V1 以数据库为任务真相源，在同一应用内完成任务创建与消费，支持多实例部署；Redis 是可选的低延迟唤醒组件，不可用时自动退回 DB 兜底调度。

> [!WARNING]
> 当前进度：**V1 需求与技术设计已确认；Java 17 三模块骨架与双库基础探针（`#2`）、公开 API / 自动装配与双库事务创建（`#3`）、活跃唯一冲突 `AlreadyExists` 与外层事务保护（`#4`，覆盖 MySQL 5.7.44 / 8.0.45 与 PostgreSQL 15）、Worker W-01 到期可执行与满载不预领（`#5`，MySQL 5.7.44 / PostgreSQL 15.20 × 纯 DB / Redis 6.2.24）、W-02 跨租约续租拒绝与过期恢复（`#6`，MySQL 5.7.44 / PostgreSQL 15.20 纯 DB）、W-03 关停跨越领取提交（`#7`，MySQL 5.7.44 / PostgreSQL 15.20 纯 DB）、活跃快照 / 改期 / 取消（`#8`，双库纯 DB + Redis 6.2 正常路径索引维护）、C2 重试与最终失败（`#9`）、`#13` 时限与争抢、`#14` C3 观测及 `#16` 独立订单关单示范与四层验收报告已落地**。R-01～R-04（`#15`）已实测（回归锁，生产代码未改）；`#12` 终态分批清理已实测（MySQL 5.7.44 / PostgreSQL 15.20，夹具终态行）；`#11` C1 事件兼容发布已实测（消费端按 `business_key` 复核，MySQL 5.7.44 / PostgreSQL 15.20 纯 DB）；Redis 故障矩阵 `#10` 已实测（MySQL 5.7.44 / PostgreSQL 15.20 与 Redis 6.2.24 单机，见 [核验记录](docs/reviews/2026-12-24-redis-failure-verification.md)）；`#16` 四层验收与 JDK 17/21 × Boot 3.0.13/3.5.16 兼容矩阵见 [`docs/reviews/2026-12-25-issue16-v1-acceptance.md`](docs/reviews/2026-12-25-issue16-v1-acceptance.md)——**V1 核心基线与优先矩阵已实测通过，存在明确披露的 `NOT VERIFIED` 项，不宣称无条件全项 V1 通过**；尚未发布任何 Maven 制品。W-01 核验见 [`docs/reviews/2026-12-23-w01-verification.md`](docs/reviews/2026-12-23-w01-verification.md)；W-02 核验见 [`docs/reviews/2026-12-24-w02-verification.md`](docs/reviews/2026-12-24-w02-verification.md)；W-03 核验见 [`docs/reviews/2026-12-24-w03-verification.md`](docs/reviews/2026-12-24-w03-verification.md)；R-01～R-04 核验见 [`docs/reviews/2026-12-24-w01-r01-r04-verification.md`](docs/reviews/2026-12-24-w01-r01-r04-verification.md)；终态清理核验见 [`docs/reviews/2026-12-24-issue12-cleanup-verification.md`](docs/reviews/2026-12-24-issue12-cleanup-verification.md)；C1 核验见 [`docs/reviews/2026-12-24-issue11-c1-verification.md`](docs/reviews/2026-12-24-issue11-c1-verification.md)。

## 已确认的核心能力

- **强类型事件模型**：业务方定义一个事件类型（`@DeferXType` 显式稳定名称）并用注解声明监听方法，发送方与监听方法在同一应用内通过该类型关联。
- **仅对活跃任务去重**：未声明业务标识时每次独立创建。声明后，同一「事件类型 + 业务标识」至多存在一条活跃任务；终态（成功 / 取消 / 终态失败）后标识释放，可创建新任务。
- **有界重试**：最大领取次数在创建时固定，退避由决定重试的副本按当前配置计算；显式不可重试异常直接终止为最终失败。最终失败由 Starter 记录，告警与业务补偿由接入方负责。
- **全实例调度**：不选 Leader，所有启用 Worker 的实例独立参与调度与消费；领取有最大执行期限并自动续租，关停不提前释放执行权。
- **纯 DB 可独立运行**：默认不启用 Redis 加速；Redis 只传递「需要检查」的信号，不承载业务载荷、状态与可靠性语义。
- **双库一致契约**：用 MySQL 与 PostgreSQL 的共同能力定义持久化契约，不引入 `SKIP LOCKED`、Leader 或额外待执行队列。

## 目标基线

| 项 | 约束 |
| --- | --- |
| Java | 纯 Java 17（三个模块统一 `maven.compiler.release=17`，不引入 Kotlin 运行时依赖、虚拟线程或 Java 21 API） |
| Spring Boot | 3.0.x 起的 3.x，复用接入方的 Boot 依赖管理 |
| 数据库 | V1 仅 MySQL 与 PostgreSQL；首批验收基线 MySQL 5.7.44 + InnoDB、PostgreSQL 15 |
| Redis | 可选，显式启用；验证加速时使用 Redis 6.2 |
| Maven 坐标 | `io.github.codingox`；模块 `deferx-core`、`deferx-spring-boot-autoconfigure`、`deferx-spring-boot-starter`；基础包名 `io.github.codingox.deferx` |
| 模块划分 | `deferx-core`（稳定 API 与领域类型）、`deferx-spring-boot-autoconfigure`（自动配置、Worker、持久化与 SQL 方言）、`deferx-spring-boot-starter`（仅聚合依赖） |

## 目录结构

```text
.
├── pom.xml                               # 多模块父工程（Java 17 / Spring Boot 3.0.13 / Testcontainers 1.21.4）
├── deferx-core/                          # 核心模块（15 个公开 API 契约：V1 原 11 个 + ADR-0019 最终失败通知 SPI 4 个，零 Spring/Micrometer/Redis/Kotlin 运行时依赖）
├── deferx-spring-boot-autoconfigure/     # 自动配置模块（19 项配置、禁用态、JDBC 匹配、监听注册、双库 schedule 与容器测试）
├── deferx-spring-boot-starter/           # 依赖聚合 Starter（无源码，不强制引入 Redis/JDBC/Kotlin）
├── examples/
│   └── order-timeout-demo/               # 独立订单超时关单示范与联调验证工程（不加入根 pom <modules>）
├── GLOSSARY.md                           # 领域术语表（延迟事件、延迟任务、活跃/终态任务、业务补偿…）
└── docs/
    ├── 2026-12-22-v1-design.md           # V1 技术设计总览（叙事，非实现契约）
    ├── adr/                              # 架构决策记录
    ├── specs/                            # V1 整体及 Worker 实施与验收规格
    ├── reviews/                          # 设计评审记录（Java API、配置、失败策略、兼容性…）
    └── sql/                              # 双库建表脚本与 DDL 说明
```

## 本地构建与基础探针

以下命令显式指定 JDK 17（本机默认 JDK 若为 21 请勿省略 `JAVA_HOME`）：

```bash
# 编译与 L1 快测（默认排除 container 标签）
JAVA_HOME=$(/usr/libexec/java_home -v 17.0.15) mvn clean test

# 核验 Starter 聚合依赖树
JAVA_HOME=$(/usr/libexec/java_home -v 17.0.15) mvn dependency:tree -pl deferx-spring-boot-starter -am

# 双库基础探针（需要 Docker；直接读取执行 docs/sql/ 权威 DDL）
JAVA_HOME=$(/usr/libexec/java_home -v 17.0.15) mvn test -Pcontainer-test -pl deferx-spring-boot-autoconfigure -am -Dsurefire.failIfNoSpecifiedTests=false -Dtest=MySqlBaselineProbeContainerTest
JAVA_HOME=$(/usr/libexec/java_home -v 17.0.15) mvn test -Pcontainer-test -pl deferx-spring-boot-autoconfigure -am -Dsurefire.failIfNoSpecifiedTests=false -Dtest=PostgresBaselineProbeContainerTest
```

## 文档导航

| 文档 | 说明 |
| --- | --- |
| [GLOSSARY.md](./GLOSSARY.md) | 领域术语与统一语言 |
| [V1 技术设计](./docs/2026-12-22-v1-design.md) | 叙事总览：问题陈述、解决方案、创建与消费规则、业务接入示例；实现以 ADR / specs / DDL 为准 |
| [V1 需求与技术方向](./docs/reviews/2026-12-23-v1-scope-alignment.md) | 订单超时关单示范、跨版本规则与分阶段观测 |
| [V1 整体规格](./docs/specs/2026-12-23-deferx-v1.md) · [父 Issue #1](https://github.com/CodingOX/deferx/issues/1) | Starter 的交付范围、验收矩阵和整体完成条件；未实测 |
| [V1 Worker 规格](./docs/specs/2026-12-23-deferx-v1-worker.md) | Worker 调度与消费的可实现契约与验收边界 |
| [ADR 目录](./docs/adr/) | 架构决策，含[业务标识与重试策略演进](./docs/adr/0018-event-key-and-retry-evolution.md)；[可选指标桥接与通知回调](./docs/adr/0019-observability-bridge-and-failure-notifier.md)（已确认并实测） |
| [建表说明](./docs/sql/2026-12-23-deferx-schema.md) · [MySQL](./docs/sql/deferx-mysql.sql) · [PostgreSQL](./docs/sql/deferx-postgresql.sql) | 双库 DDL 与字段说明 |
| [Java API 契约](./docs/reviews/2026-12-23-java-api.md) · [V1 配置](./docs/reviews/2026-12-23-v1-configuration.md) | 当前接口与配置契约；公开 API、配置绑定、禁用态、`schedule` 创建、`#4` 活跃唯一冲突 `AlreadyExists`、`#5` W-01、`#6` W-02、`#7` W-03 及 `#8` 改期/取消/查询已实现并实测；`#15` R-01～R-04 已实测（回归锁）；`#12` 终态分批清理已实测（双库夹具终态行）；`#11` C1 已实测（消费端 `business_key` 复核，双库纯 DB） |
| [设计评审目录](./docs/reviews/) | 当前契约、历史评审与讨论稿同目录存放，以各文件的状态标记及规格引用为准 |

## 术语速览（详见 [GLOSSARY.md](./GLOSSARY.md)）

- **延迟事件**：到期时希望处理的业务数据，本身不代表业务动作已完成。
- **延迟任务**：为一次延迟事件安排的具体执行计划；可经历多次尝试，但始终是同一条任务。
- **活跃任务**：待执行、处理中或等待重试的任务；有业务标识时持续占用。
- **终态任务**：已成功、已取消或最终失败的任务，释放业务标识，保留期间可作历史记录。
