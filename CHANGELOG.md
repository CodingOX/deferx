# Changelog

本文件记录 DeferX 的主要变更，格式遵循 [Keep a Changelog](https://keepachangelog.com/zh-CN/1.1.0/)。

## [Unreleased]

暂无新增内容；下一版本变更将在此记录。

## [0.2.0] - 2026-12-29

> **状态：已发布。** 相对 [`0.1.0`](https://github.com/CodingOX/deferx/releases/tag/v0.1.0) 的功能版本，收录 [ADR-0021](docs/adr/0021-redis-isolation-and-native-accelerator-spi.md) Redis 三档接入与原生加速 SPI。
> 正式附注 Tag `v0.2.0` 指向 `245378433202bdb1b2cabdbc472119547828cfe6`，已触发 [`.github/workflows/release.yml`](.github/workflows/release.yml)（Run [`52534799691`](https://github.com/CodingOX/deferx/actions/runs/52534799691) / Job [`162537186168`](https://github.com/CodingOX/deferx/actions/runs/52534799691/job/162537186168)，`success`）。GitHub Release [`DeferX v0.2.0`](https://github.com/CodingOX/deferx/releases/tag/v0.2.0) 为正式版（非 Pre-release、非 draft）。
> `2026-12-30` 已核验 `repo1.maven.org` 4 个 POM + 9 个 JAR 返回 `HTTP 200`，下载的 `deferx-parent-0.2.0.pom` 含 `<tag>v0.2.0</tag>`。发版 Job 内 L1 合计 `243/0/0/0`（`core` 3 + `autoconfigure` 236 + `starter` 4）。Maven Central Deployment ID、对应 `.sha1` 与独立消费者验收本轮未核验，不编造。
> `main` 源码保持 `0.1.0-SNAPSHOT` 与 `<tag>HEAD</tag>`。Maven Central 正式版本一经 Portal 发布即不可覆盖。

相对 `0.1.0` 的增量：

### Added

- **Redis 物理隔离与原生加速 SPI（[ADR-0021](docs/adr/0021-redis-isolation-and-native-accelerator-spi.md)）**：在 `deferx-spring-boot-autoconfigure` 公开 4 个类型（`DeferXRedisTarget`、`DeferXRedisAccelerator`、`DeferXRedisAcceleratorFactory`、`DeferXRedisConnectionProvider`），三档接入——无 Spring Data Redis 的原生客户端（Tier 1）、显式 `shared` / `managed` 独立工厂（Tier 2）、默认复用宿主唯一或 `@Primary` 工厂（Tier 3）。不改 19 项配置、`deferx-core` 既有 15 个公开契约与双库 DDL。核验见 [2026-12-29-redis-spi-and-redisun-verification.md](https://github.com/CodingOX/deferx/blob/v0.2.0/docs/reviews/2026-12-29-redis-spi-and-redisun-verification.md)。
- **redisun 原生加速示范**：独立工程 `examples/redisun-accelerator-demo/` 验证 Tier 1（不进根 reactor / autoconfigure 测试依赖）。双库 × Redis 6.2 已测唤醒快于扫描、断连 DB 兜底与 `CLIENT KILL TYPE pubsub` 后恢复加速；redisun 1.4.0 无公开 EVAL，示范不宣称 Lua 原子弹出。

### Changed
- `deferx.redis.enabled=true` 且类路径缺少 `RedisConnectionFactory` 时：存在唯一 `DeferXRedisAcceleratorFactory` 则走 Tier 1，不再一律启动失败。
- `managed(...)` 工厂生命周期收成纯 `DisposableBean` Holder，由索引显式依赖；`shared()` 关停不销毁业务工厂。
- GitHub Release 说明改为基于 CHANGELOG 摘要与提交历史自动生成。

### Fixed
- redisun 示范断连恢复改为 `CLIENT KILL TYPE pubsub`（禁止用 `docker pause` / `unpause` 冒充恢复），并以 NUMSUB 归零再恢复作为恢复代理指标。

### 发布检查清单（0.2.0，已发布；部分项本轮未核验）

- [x] **正式 Tag 与 GitHub Release**：附注 Tag `v0.2.0`（`2453784`）与 GitHub Release [`DeferX v0.2.0`](https://github.com/CodingOX/deferx/releases/tag/v0.2.0) 已存在（正式版，非 Pre-release、非 draft）。
- [x] **版本替换、L1、签名与上传**：Run `52534799691` / Job `162537186168` 结论 `success`（2026-12-29）。Job 日志 L1 合计 `243/0/0/0`。
- [x] **Central 手动 Publish**：`repo1.maven.org` 上 4 个 POM + 9 个 JAR 已返回 `HTTP 200`（2026-12-30）。Deployment ID 未回填。
- [x] **repo1.maven.org 同步核验**：4 个 POM、9 个 JAR 返回 `HTTP 200`；`deferx-parent-0.2.0.pom` 含 `<tag>v0.2.0</tag>`。对应 `.sha1` 本轮未逐一核验。
- [ ] **独立消费者验收**：本轮文档更新未用全新空本地仓库 `-Ddeferx.version=0.2.0` 复跑示范工程。
- [x] **发布后收尾**：状态已改为已发布并回填 Run / Job / L1 计数；Deployment ID 与独立消费者验收仍待回填。

## [0.1.0] - 2026-12-28

> **状态：已发布。** 首个正式版，包含 [`0.1.0-RC1`](https://github.com/CodingOX/deferx/releases/tag/v0.1.0-RC1) 的全部能力。
> 正式附注 Tag `v0.1.0`（指向 `2445616`）已触发 [`.github/workflows/release.yml`](.github/workflows/release.yml)（Run `52327367634`），GitHub Release [`DeferX v0.1.0`](https://github.com/CodingOX/deferx/releases/tag/v0.1.0) 为正式版（非 Pre-release）。
> `2026-12-29` 已核验 `https://repo1.maven.org/maven2/io/github/codingox/deferx-parent/0.1.0/deferx-parent-0.1.0.pom` 返回 `HTTP 200`。完整 4 POM + 9 JAR 集合、Central Deployment ID 与独立消费者验收未在本次 `0.2.0` 发版准备中重跑，不在此编造。
> `main` 源码保持 `0.1.0-SNAPSHOT` 与 `<tag>HEAD</tag>`。Maven Central 正式版本一经 Portal 发布即不可覆盖。

相对 `0.1.0-RC1` 的增量：

### Added
- **Redisson 唤醒订阅**：`RedisConnectionFactory` 为 `RedissonConnectionFactory` 时，唤醒频道走原生 `RTopic`，无需另引 Lettuce 或新增配置项；Lettuce 路径保持不变。双库 × Redis 6.2 容器验收覆盖到期执行、W-02/C2/C1 与 W-03 关停跨越领取提交。
- **可独立复制的接入 Skill**：`skills/deferx-integration/` 收成自包含闭包（接入步骤、注意点、排障、19 项配置、公开 API、双库权威 DDL），业务仓整目录复制即可，不再依赖本仓 `docs/`。
- **公开契约 Javadoc**：补齐公开 API 注释，构建期排除 `internal` 包以实现零 Javadoc 警告。

### Changed
- 同步 Lettuce 与 Redisson 客户端兼容说明及验证边界（使用手册 / 运维手册）。
- 补齐 Spring Boot 3.1～3.4 中间小版本，以及 Connector/J 9.x 连 MySQL 5.7.44 的验收记录（基于已发布 `0.1.0-RC1` 制品）。

### Fixed
- 续租失权单测在 `countDown` 与状态更新之间的竞态，避免偶发红灯。

### 发布检查清单（0.1.0，已发布；部分项未在 0.2.0 准备中重跑）

- [x] **正式 Tag 与 GitHub Release**：附注 Tag `v0.1.0`（`2445616`）与 GitHub Release [`DeferX v0.1.0`](https://github.com/CodingOX/deferx/releases/tag/v0.1.0) 已存在（正式版，非 Pre-release）。
- [x] **版本替换、L1、签名与上传**：Run `52327367634` 结论 `success`（2026-12-28）。本轮未重读 Job 日志，不回填 L1 计数。
- [x] **Central 手动 Publish**：`deferx-parent-0.1.0.pom` 在 `repo1.maven.org` 返回 `HTTP 200`（last-modified 2026-12-28）。Deployment ID 未回填。
- [ ] **repo1.maven.org 同步核验**：完整 4 个 POM、9 个 JAR 及 `.sha1` 未在本次重跑。
- [ ] **独立消费者验收**：未在本次用 `-Ddeferx.version=0.1.0` 重跑示范工程。
- [ ] **发布后收尾**：状态已改为已发布；Deployment ID 与完整制品集合仍待回填。

## [0.1.0-RC1] - 2026-12-28

> **状态：已发布（候选版 Pre-release）。**
> 仓库源码 `main` 保持 `0.1.0-SNAPSHOT` 与 `<tag>HEAD</tag>`；正式附注 Tag `v0.1.0-RC1`（指向 `364e698`）触发 [`.github/workflows/release.yml`](.github/workflows/release.yml)（Run `52277482993` / Job `161670915591`），
> 已完成构建期版本替换（`0.1.0-RC1`）与 SCM `<tag>v0.1.0-RC1</tag>` 注入、L1 全量测试（199/0/0/0）、GPG 签名与 Maven Central 发布（Deployment `39551248-eb6f-4238-b154-1d7a8cf88152`，状态 `PUBLISHED`），
> GitHub Pre-release 已创建（[`DeferX v0.1.0-RC1`](https://github.com/CodingOX/deferx/releases/tag/v0.1.0-RC1)）。
> `2026-12-28` 已核验 `repo1.maven.org` 全部 4 个 POM + 9 个 JAR 及 `.sha1` 校验和返回 `HTTP 200`，并通过全新空本地 Maven 仓库完成两个独立示范工程的双库容器验收。

### Added
- **V1 核心调度与持久化**：三模块结构（`deferx-core` / `deferx-spring-boot-autoconfigure` / `deferx-spring-boot-starter`），基于 Java 17 与 Spring Boot 3.x，支持 MySQL 5.7/8.0（InnoDB）与 PostgreSQL 15 双库一致单表契约（`deferx_task`）。
- **强类型事件与公开 API**：提供 `DeferXScheduler`、`@DeferXType`、`@DeferXKey`、`@DeferXListener`、`DeferXContext`、`NonRetryableDeferXException` 与活跃任务查询/改期/取消能力；同活跃业务标识唯一冲突返回 `ScheduleResult.AlreadyExists` 且不破坏外层事务。
- **无中心 Worker 调度引擎**：支持满载不预领、独立续租与租约栅栏、过期租约恢复、优雅关停不中断领取提交、有界指数退避重试及最终失败脱敏诊断；支持可选 Redis 6.2 低延迟唤醒与断连自动退回 DB 兜底。
- **终态历史自动清理与观测**：支持按终态独立保留期分批清理（最终失败支持 `never` 永久保留）以及五阶段低基数运行观测聚合。
- **可选 Micrometer 指标桥接与最终失败通知 SPI（ADR-0019）**：新增 4 个公开契约（`DeferXTerminalFailureNotifier`、`DeferXTerminalFailureEvent`、`TerminalFailureCategory`、`TerminalFailureSubReason`），支持在 DB 确认提交 `FAILED` 终态后执行同步 at-most-once 尽力通知；类路径存在 `MeterRegistry` 时自动桥接低基数指标（`deferx.task.scheduled_to_finished` 按 `event_type` 拆分）。
- **19 项配置元数据与 IDE 补全**：引入编译期可选依赖 `spring-boot-configuration-processor`，补齐 `META-INF/additional-spring-configuration-metadata.json`（覆盖全部 19 项公开配置与 `deferx.cleanup.failed-retention` 候选值提示）及元数据契约单测。
- **基础 CI 护栏**：新增 `.github/workflows/ci.yml`，在 `push`（`main`）与 `pull_request` 上执行全仓 L1 测试、Java 17 字节码版本（`major version: 61`）校验与 `deferx-spring-boot-starter` 依赖树纯净性检查。
- **独立示范工程与项目文档**：提供独立订单超时关单示范（`examples/order-timeout-demo/`），补齐面向使用者的 `README.md`、`LICENSE` 与 `CHANGELOG.md`。
- **Kotlin 兼容验证样例（`examples/kotlin-demo/`）**：独立 Maven 工程（不继承父 POM、不加入根 reactor），仅依赖公开 Starter 坐标并显式声明样例端自己的 Kotlin 1.9.25 编译器、`kotlin-stdlib` 与 `kotlin-reflect`（不向 Starter 传播任何 Kotlin 依赖）。验证 Kotlin `@Transactional` 公共服务调度带 `@field:DeferXKey` 的 data class、真实 `@DeferXListener` 精确重建完整载荷、活跃键去重与事务回滚；在 JDK 17.0.15 / 21.0.11 × Spring Boot 3.0.13 / 3.5.16 × MySQL 8.0.45 / PostgreSQL 15.20 矩阵下每组 10 个容器测试（每库 5 个）通过。测试使用显式绑定当次 Testcontainers 的可关闭 Hikari 测试池（不依赖 Boot `spring.datasource.*` 绑定），并以 Worker 禁用的生产者上下文完成全部活跃态断言后再由独立 Worker 启用消费者上下文真实投递，消除领取竞态；外部 `SPRING_DATASOURCE_HIKARI_JDBC_URL` 覆盖被忽略并有先红后绿回归证据。私有 Jackson mapper 的最小显式注解方案与 BigDecimal 标度注意事项见样例说明。
- **发布准备附件与 POM 元数据**：`mvn -B clean verify` 默认在 `package` 阶段为三个可发布模块挂载 `-sources.jar` 与 `-javadoc.jar` 附件；`deferx-core` 与 `deferx-spring-boot-autoconfigure` 产出真实源码与 Javadoc 归档，零源码聚合模块 `deferx-spring-boot-starter` 的附件不含源码或 API 文档。父 POM 声明 `url`、`inceptionYear`、`licenses`、`developers` 与 `scm`，三模块显式声明正确仓库 URL/SCM（避免 Maven 自动拼接出不存在的子路径）。

### Changed
- **发布前公开 API 与内部写法一致性收口（[ADR-0020](docs/adr/0020-pre-release-api-consistency.md)）**：将 `DeferXContext.executionId()` 统一更名为 `taskId()`，消除单次执行与跨重试任务 ID 的命名歧义；将 `DeferXTerminalFailureEvent.sanitizedLastError` 统一更名为 `lastError`（与 DB 列 `last_error` 及结构化日志键 `lastError=` 对齐，保持已脱敏限长契约）；将 `DeferXSnapshot.remark` 由 `Optional<String>` 统一为可空 `String`，与 `DeferXTerminalFailureEvent.lastError` 保持一致的 Java Record 风格；内部收口最终失败回写 `EXPLICIT_REFUSAL` 重复 WARN、复用 `deferx-core` 终态失败枚举并同包复用 `WorkerObservability.safeEventType()`。
- 收口 `README.md` 门面，移除顶部过程性研发流水账，改为精简版本说明、5 分钟快速接入示例、19 项配置概览表与分类文档导航。
- 当前版本由 Apache-2.0 切换为 [MITNC-1.1](LICENSE)（`LicenseRef-MITNC-1.1`，源码可用，非 OSI 开源），版权署名为 `Copyright (c) 2026 CodingOX`。此前已按 Apache-2.0 公开的修订不受此变更影响。三个发布模块的主 JAR、源码与 Javadoc 附件均附带 `META-INF/LICENSE`。

### 发布检查清单（0.1.0-RC1，已发布）

- [x] **构建与附件**：JDK 17.0.15 下 `mvn -B clean verify` 通过，三模块 L1 测试共 140 项（`core` 3、`autoconfigure` 133、`starter` 4；0 失败、0 错误、0 跳过）。三模块主 JAR、`-sources.jar`、`-javadoc.jar` 共 9 个归档的 `META-INF/LICENSE` 均与仓库根许可证逐字节一致；`core` 和 `autoconfigure` 的源码归档与 `src/main/java` 的 Java 文件集合一致，Javadoc 附件包含真实 API 页面；`starter` 的归档仅含许可证与 Maven 归档元数据。
- [x] **有效 POM 元数据**：父 POM 与三个模块的有效 POM 均声明 `MITNC-1.1`，仓库 URL、SCM、开发者与 `0.1.0-SNAPSHOT` 版本保持一致。
- [x] **聚合 Starter 依赖树**：以 `dependency:tree -pl deferx-spring-boot-starter -am` 检查聚合 Starter 的实际有效依赖树，`spring-jdbc`、`spring-data-redis`、`lettuce`、`jedis`、`redisson`、`kotlin-stdlib`、`kotlin-reflect`、`micrometer-core`、`spring-boot-configuration-processor` 命中数均为 0；JDBC/Redis/Micrometer/配置处理器仅保留在自动配置模块的 optional/test 范围。
- [x] **Kotlin 兼容矩阵**：独立 Kotlin 样例在真实 Temurin JDK 17.0.15 / 21.0.11 × Spring Boot 3.0.13 / 3.5.16 四格中，每格均对 MySQL 8.0.45 与 PostgreSQL 15.20 各执行 5 个真实容器测试（共 10 个/格，全部通过）。测试夹具在上下文 refresh 前显式注册直连当次容器的可关闭 HikariDataSource（经实际 `DatabaseMetaData.url`、JdbcTemplate 与事务管理器同实例核对），外部 `SPRING_DATASOURCE_HIKARI_JDBC_URL` 覆盖回归在 Boot 3.0.13 与 3.5.16 双库先真实红、修复夹具后双库绿；切片 1/3/4 由 Worker 禁用的生产者上下文完成调度、`find`、`AlreadyExists`、原载荷与外层事务审计断言，再由独立 Worker 启用消费者上下文真实投递与终态确认，不依赖短延时抢跑。原始红/绿日志与 Surefire 报告已归档供本次发布准备复核（不入仓原始日志）。
- [x] **版本替换（完整 reactor，CI 构建期执行）**：`v0.1.0-RC1` 流水线（Run `52277482993` / Job `161670915591`）通过 `versions:set` 将父 POM `deferx-parent` 与三个模块 POM 统一替换为 `0.1.0-RC1`，并将四处 `<tag>HEAD</tag>` 替换为 `<tag>v0.1.0-RC1</tag>`；`main` 源码保持 `0.1.0-SNAPSHOT`（与 `CodingOX/forest` 惯例一致）。
- [x] **正式 Tag 与 GitHub Pre-release**：基于 `364e698` 创建并推送附注 Tag `v0.1.0-RC1`；GitHub Pre-release [`DeferX v0.1.0-RC1`](https://github.com/CodingOX/deferx/releases/tag/v0.1.0-RC1) 已自动创建（`isPrerelease: true`、`isDraft: false`）。
- [x] **签名、上传与 Central 校验发布**：Run `52277482993` / Job `161670915591` 通过全量 L1 测试（`core` 3、`autoconfigure` 192、`starter` 4，合计 199/0/0/0）、GPG 签名与校验上传，正式 Deployment `39551248-eb6f-4238-b154-1d7a8cf88152` 达到 `validated` 后由发布人手动点击 `Publish` 并变为 `PUBLISHED`（此前草稿 `201ecc0c-71f9-4b10-9aeb-5dccc8497113` 与首次 Tag 上传 `eb674df5-edb2-47ac-8ec3-e5d4f80f32db` 均已 `Drop`）。
- [x] **完整发布制品集合（远端同步核验）**：直连 `https://repo1.maven.org/maven2/io/github/codingox/` 核验 4 个 POM（`deferx-parent` + 3 模块）、9 个 JAR（各模块主 JAR、`-sources.jar`、`-javadoc.jar`）以及全部对应 `.sha1` 与 `deferx-parent` `.asc` 均返回 `HTTP 200`（`MISSING=0`）；下载的 4 个 POM 均含 `<tag>v0.1.0-RC1</tag>`。
- [x] **正式发布后独立消费者验收**：在 JDK 17.0.15 下使用全新空本地 Maven 仓库（`-Dmaven.repo.local=.../scratch/clean-m2-rc1`，不含任何本地 SNAPSHOT）显式传入 `-Ddeferx.version=0.1.0-RC1`（经本机 Maven `settings.xml` 所配置的远端镜像解析下载已同步制品）运行两个独立示范工程：`examples/order-timeout-demo` **24/0/0/0**（MySQL 8.0 / MySQL 5.7 / PostgreSQL 15 各 7 项 + 契约单测 3 项，BUILD SUCCESS），`examples/kotlin-demo` **10/0/0/0**（PostgreSQL 15 与 MySQL 8.0 各 5 项，BUILD SUCCESS）。
- [x] **分发许可确认**：MITNC-1.1（`LicenseRef-MITNC-1.1`，源码可用、非 OSI 开源）已随 Deployment `39551248-eb6f-4238-b154-1d7a8cf88152` 发布上线；已于 `2026-12-28` 经维护者人工核对并确认其与 Sonatype [制品分发条款](https://central.sonatype.org/publish/producer-terms/#b-license-grant)兼容。
- [x] **发布后收尾**：`0.1.0-RC1` 状态已更新为 `2026-12-28` 已发布并留存 Deployment ID `39551248-eb6f-4238-b154-1d7a8cf88152` 与 `repo1.maven.org` 验收结果；既有源码 Javadoc 的缺注释/缺 `@param` 警告不影响本次发版，后续按需清理。
