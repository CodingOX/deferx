# Changelog

本文件记录 DeferX 的主要变更，格式遵循 [Keep a Changelog](https://keepachangelog.com/zh-CN/1.1.0/)。

## [Unreleased]

暂无新增内容；下一版本变更将在此记录。

## [0.1.0-RC1] - 待发布

> **状态：待发布（尚未发布）。** 本节仅记录 0.1.0-RC1 的发布准备内容；当前源码与 Maven 版本仍为 `0.1.0-SNAPSHOT`，
> 尚未创建正式 Git Tag，未对 POM 做发布版本替换或 GPG 签名，未向 Maven Central、GitHub Packages 或任何远端仓库部署制品。
> 在发布执行者完成下方清单前，不应把本节理解为已发布版本。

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

### 发布检查清单（0.1.0-RC1，待发布）

- [x] **构建与附件**：JDK 17.0.15 下 `mvn -B clean verify` 通过，三模块 L1 测试共 140 项（`core` 3、`autoconfigure` 133、`starter` 4；0 失败、0 错误、0 跳过）。三模块主 JAR、`-sources.jar`、`-javadoc.jar` 共 9 个归档的 `META-INF/LICENSE` 均与仓库根许可证逐字节一致；`core` 和 `autoconfigure` 的源码归档与 `src/main/java` 的 Java 文件集合一致，Javadoc 附件包含真实 API 页面；`starter` 的归档仅含许可证与 Maven 归档元数据。
- [x] **有效 POM 元数据**：父 POM 与三个模块的有效 POM 均声明 `MITNC-1.1`，仓库 URL、SCM、开发者与 `0.1.0-SNAPSHOT` 版本保持一致。
- [x] **聚合 Starter 依赖树**：以 `dependency:tree -pl deferx-spring-boot-starter -am` 检查聚合 Starter 的实际有效依赖树，`spring-jdbc`、`spring-data-redis`、`lettuce`、`jedis`、`redisson`、`kotlin-stdlib`、`kotlin-reflect`、`micrometer-core`、`spring-boot-configuration-processor` 命中数均为 0；JDBC/Redis/Micrometer/配置处理器仅保留在自动配置模块的 optional/test 范围。
- [x] **Kotlin 兼容矩阵**：独立 Kotlin 样例在真实 Temurin JDK 17.0.15 / 21.0.11 × Spring Boot 3.0.13 / 3.5.16 四格中，每格均对 MySQL 8.0.45 与 PostgreSQL 15.20 各执行 5 个真实容器测试（共 10 个/格，全部通过）。测试夹具在上下文 refresh 前显式注册直连当次容器的可关闭 HikariDataSource（经实际 `DatabaseMetaData.url`、JdbcTemplate 与事务管理器同实例核对），外部 `SPRING_DATASOURCE_HIKARI_JDBC_URL` 覆盖回归在 Boot 3.0.13 与 3.5.16 双库先真实红、修复夹具后双库绿；切片 1/3/4 由 Worker 禁用的生产者上下文完成调度、`find`、`AlreadyExists`、原载荷与外层事务审计断言，再由独立 Worker 启用消费者上下文真实投递与终态确认，不依赖短延时抢跑。原始红/绿日志与 Surefire 报告已归档供本次发布准备复核（不入仓原始日志）。
- [ ] **版本替换（完整 reactor）**：发布执行者将父 POM `deferx-parent` 与三个模块 POM（`deferx-core`、`deferx-spring-boot-autoconfigure`、`deferx-spring-boot-starter`）的版本统一从 `0.1.0-SNAPSHOT` 更新为 `0.1.0-RC1` 并在最终提交上重新构建；当前版本与本节以上验证均保持 `0.1.0-SNAPSHOT`，不代表 RC1 已发布。
- [ ] **完整发布制品集合**：正式发布须包含完整 reactor 的 **4 个 POM**（父 POM `deferx-parent`，packaging 为 `pom`，不产出也不应上传 JAR 附件；三个模块 POM）以及每个模块的 **主 JAR、`-sources.jar`、`-javadoc.jar` 共 9 个 JAR**，即合计 13 个制品；发布执行者须核对目标仓库中 4 个 POM 与 9 个 JAR 均存在、坐标/版本为 `0.1.0-RC1`、校验和与发布回执一致。本次仅验证本地 SNAPSHOT 构建产出上述 4 个 POM 与 9 个 JAR，未执行正式部署。
- [ ] **正式发布后独立消费者验收**：仅在 0.1.0-RC1 制品实际发布后，发布执行者使用隔离/干净本地 Maven 仓库（全新空仓库或专用仓库，不预置 DeferX SNAPSHOT 或本地构建产物，也不依赖根 reactor）运行独立消费者（`examples/kotlin-demo` 及既有独立 Java 示范），显式传入 `-Ddeferx.version=0.1.0-RC1`，确认实际解析到已发布的 RC1 制品并完成双库验证；本次未发布 RC1，因此该项尚未执行，现有四格矩阵仅使用本地 `0.1.0-SNAPSHOT` 工件。
- [ ] **正式 Tag**：发布执行者基于最终发布提交创建并推送正式 Git Tag（如 `v0.1.0-RC1`），并确认 SCM `tag` 与目标仓库中的最终 POM 一致；本次仅将 SCM `tag` 记录为 `HEAD`，未获授权且未创建、未推送任何 Tag。
- [ ] **分发许可确认**：若选择 Maven Central，先向 Sonatype 确认 MITNC-1.1 的限制与其[制品分发条款](https://central.sonatype.org/publish/producer-terms/#b-license-grant)是否兼容，再上传。
- [ ] **签名与部署**：发布执行者配置并核验发布凭据/GPG 签名后，将完整 reactor 的 4 个 POM（父 POM + 三模块 POM）与 9 个 JAR（各模块主 JAR、sources、javadoc）部署至目标仓库（如 Maven Central 发布流程）；本次未配置发布凭据、未签名、未执行 `deploy`、未上传任何制品。
- [ ] **发布后收尾**：核对远端正交校验和与 Release Notes，将本节状态从「待发布」改为实际发布日期并留存远端发布回执；若发布目标要求修复既有源码 Javadoc 的缺注释警告，由发布执行者另行评估（本次受工单范围限制未修改 Java 生产源码）。
