# Changelog

本文件记录 DeferX 的主要变更，格式遵循 [Keep a Changelog](https://keepachangelog.com/zh-CN/1.1.0/)。

## [Unreleased]

### Added
- **V1 核心调度与持久化**：三模块结构（`deferx-core` / `deferx-spring-boot-autoconfigure` / `deferx-spring-boot-starter`），基于 Java 17 与 Spring Boot 3.x，支持 MySQL 5.7/8.0（InnoDB）与 PostgreSQL 15 双库一致单表契约（`deferx_task`）。
- **强类型事件与公开 API**：提供 `DeferXScheduler`、`@DeferXType`、`@DeferXKey`、`@DeferXListener`、`DeferXContext`、`NonRetryableDeferXException` 与活跃任务查询/改期/取消能力；同活跃业务标识唯一冲突返回 `ScheduleResult.AlreadyExists` 且不破坏外层事务。
- **无中心 Worker 调度引擎**：支持满载不预领、独立续租与租约栅栏、过期租约恢复、优雅关停不中断领取提交、有界指数退避重试及最终失败脱敏诊断；支持可选 Redis 6.2 低延迟唤醒与断连自动退回 DB 兜底。
- **终态历史自动清理与观测**：支持按终态独立保留期分批清理（最终失败支持 `never` 永久保留）以及五阶段低基数运行观测聚合。
- **可选 Micrometer 指标桥接与最终失败通知 SPI（ADR-0019）**：新增 4 个公开契约（`DeferXTerminalFailureNotifier`、`DeferXTerminalFailureEvent`、`TerminalFailureCategory`、`TerminalFailureSubReason`），支持在 DB 确认提交 `FAILED` 终态后执行同步 at-most-once 尽力通知；类路径存在 `MeterRegistry` 时自动桥接低基数指标（`deferx.task.scheduled_to_finished` 按 `event_type` 拆分）。
- **19 项配置元数据与 IDE 补全**：引入编译期可选依赖 `spring-boot-configuration-processor`，补齐 `META-INF/additional-spring-configuration-metadata.json`（覆盖全部 19 项公开配置与 `deferx.cleanup.failed-retention` 候选值提示）及元数据契约单测。
- **基础 CI 护栏**：新增 `.github/workflows/ci.yml`，在 `push`（`main`）与 `pull_request` 上执行全仓 L1 测试、Java 17 字节码版本（`major version: 61`）校验与 `deferx-spring-boot-starter` 依赖树纯净性检查。
- **独立示范工程与开源基础文件**：提供独立订单超时关单示范（`examples/order-timeout-demo/`），补齐面向使用者的 `README.md`、`LICENSE`（Apache 2.0）与 `CHANGELOG.md`。

### Changed
- 收口 `README.md` 门面，移除顶部过程性研发流水账，改为精简版本说明、5 分钟快速接入示例、19 项配置概览表与分类文档导航。
