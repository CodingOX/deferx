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
- **独立示范工程与开源基础文件**：提供独立订单超时关单示范（`examples/order-timeout-demo/`），补齐面向使用者的 `README.md`、`LICENSE`（Apache 2.0）与 `CHANGELOG.md`。
- **Kotlin 兼容验证样例（`examples/kotlin-demo/`）**：独立 Maven 工程（不继承父 POM、不加入根 reactor），仅依赖公开 Starter 坐标并显式声明样例端自己的 Kotlin 1.9.25 编译器、`kotlin-stdlib` 与 `kotlin-reflect`（不向 Starter 传播任何 Kotlin 依赖）。验证 Kotlin `@Transactional` 公共服务调度带 `@field:DeferXKey` 的 data class、真实 `@DeferXListener` 精确重建完整载荷、活跃键去重与事务回滚；在 JDK 17.0.15 / 21.0.11 × Spring Boot 3.0.13 / 3.5.16 × MySQL 8.0.45 / PostgreSQL 15.20 矩阵下每组 8 个容器测试通过。私有 Jackson mapper 的最小显式注解方案与 BigDecimal 标度注意事项见样例说明。
- **发布准备附件与 POM 元数据**：`mvn -B clean verify` 默认在 `package` 阶段为三个可发布模块挂载 `-sources.jar` 与 `-javadoc.jar` 附件；`deferx-core` 与 `deferx-spring-boot-autoconfigure` 产出真实源码与 Javadoc 归档，零源码聚合模块 `deferx-spring-boot-starter` 产出仅含标准 MANIFEST / Maven 元数据的空占位归档并明确披露。父 POM 补齐 `url`、`inceptionYear`、`licenses`（Apache-2.0）、`developers` 与 `scm`，三模块显式声明正确仓库 URL/SCM（避免 Maven 自动拼接出不存在的子路径）。

### Changed
- 收口 `README.md` 门面，移除顶部过程性研发流水账，改为精简版本说明、5 分钟快速接入示例、19 项配置概览表与分类文档导航。

### 发布检查清单（0.1.0-RC1，待发布）

- [x] **构建与附件**：JDK 17.0.15 下执行 `mvn -B clean verify` 成功；三模块 L1 测试通过（`core` 3、`autoconfigure` 133、`starter` 4，0 失败/0 错误/0 跳过），并实际检查三模块主 JAR、`-sources.jar`、`-javadoc.jar` 的条目内容与校验和。`core`/`autoconfigure` 的源码归档与磁盘 `src/main/java` 文件集合逐一相等，Javadoc 归档包含真实 API 页面；`starter` 的三种归档均为零源码聚合模块的空占位内容（仅 `META-INF/MANIFEST.MF` 与 Maven 描述符）。
- [x] **有效 POM 元数据**：逐模块生成有效 POM 并核对 `url`、`scm`、`licenses`、`developers` 与版本：仓库为 `https://github.com/CodingOX/deferx`（来自 `origin` 远端），License 为 `Apache-2.0`（来自根 `LICENSE`），开发者 `CodingOX / alistar <liuchunfu@outlook.com>`（来自仓库提交作者与 GitHub 归属），`project.scm.tag` 求值为 `HEAD`（未创建正式 Tag）。
- [x] **聚合 Starter 依赖树**：以 `dependency:tree -pl deferx-spring-boot-starter -am` 检查聚合 Starter 的实际有效依赖树，`spring-jdbc`、`spring-data-redis`、`lettuce`、`jedis`、`redisson`、`kotlin-stdlib`、`kotlin-reflect`、`micrometer-core`、`spring-boot-configuration-processor` 命中数均为 0；JDBC/Redis/Micrometer/配置处理器仅保留在自动配置模块的 optional/test 范围。
- [x] **Kotlin 兼容矩阵**：独立 Kotlin 样例在 JDK 17.0.15 / 21.0.11 × Spring Boot 3.0.13 / 3.5.16 四格中，每格均对 MySQL 8.0.45 与 PostgreSQL 15.20 各执行 4 个真实容器行为测试（共 8 个/格，全部通过）；每个新增行为的 TDD 红 → 绿日志与 Surefire 报告已归档供本次发布准备复核（不入仓原始日志）。
- [ ] **版本替换**：发布执行者将父 POM 与三模块版本从 `0.1.0-SNAPSHOT` 更新为 `0.1.0-RC1`（本次明确保持 SNAPSHOT，未修改版本）。
- [ ] **正式 Tag**：发布执行者基于最终提交创建并推送正式 Git Tag（如 `v0.1.0-RC1`），并确认 SCM `tag` 与目标仓库中的最终 POM 一致（本次未创建、未推送任何 Tag，未做 git commit/push）。
- [ ] **签名与部署**：发布执行者配置并核验发布凭据/GPG 签名后，将三模块主 JAR 及 sources/javadoc 附件部署至目标仓库（如 Maven Central 发布流程）；本次未配置发布凭据、未签名、未执行 `deploy`、未上传任何制品。
- [ ] **发布后收尾**：核对远端正交校验和与 Release Notes，将本节状态从「待发布」改为实际发布日期并留存远端发布回执；若发布目标要求修复既有源码 Javadoc 的缺注释警告，由发布执行者另行评估（本次受工单范围限制未修改 Java 生产源码）。
