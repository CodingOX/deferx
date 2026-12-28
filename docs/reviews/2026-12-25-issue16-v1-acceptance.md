# DeferX V1 · 订单关单示范与整体验收报告（#16）

- 日期：2026-12-25
- 对应工单：`CodingOX/deferx#16`（`[V1 15] 订单关单示范与 V1 整体验收`）
- 执行现场：隔离 worktree `/Users/alistar/.worktrees/deferx/feat-issue-16-order-demo-v1-acceptance`（分支 `feat/issue-16-order-demo-v1-acceptance`，基线提交 `a366950e5de482fdb3cb7ee6276fe2936b83ce7a`）
- Execution ID：`751abbf2-1829-4f64-bbd6-39b96ead7522`
- 决策日志：[2026-12-25-issue16-decision-log.tsv](artifacts/2026-12-25-issue16-decision-log.tsv)
- 本次代码改动（含方案 A 与独立评审后方案 1 整改）：
  1. 测试同步屏障（规划裁定方案 A）：仅在 `MySqlIssue12CleanupContainerTest.java` 与 `PostgresIssue12CleanupContainerTest.java` 的 `startUp()` 中补齐等待后台 `deferx-cleanup` 首轮空表清理完成的有界同步屏障；
  2. 示范工程与日志配置（独立评审后方案 1 整改）：修复 `examples/order-timeout-demo` 中的 `F2`、`F3`、`F5` 并新增 `src/test/resources/logback-test.xml` 静音 `docker-java` wire/headers 日志。
  - 未修改任何 Starter 生产代码、权威 DDL、`deferx-core`、`deferx-spring-boot-starter` 或根 `pom.xml`。
- 归档脱敏提示：以下 4 个早期归档目录含 `docker-java` HTTP 调试线日志或密码字段，已按 `#9` 先例完成 Git 脱敏副本处理（见各目录 `REDACTION.md` 与 `raw.sha256`；原件保存在仓库外 scratch 目录，不能从 Git 副本反推原始字节）：[cleanup-race-fix](artifacts/2026-12-25-issue16-cleanup-race-fix/)、[demo-java17-boot30](artifacts/2026-12-25-issue16-demo-java17-boot30/)、[full-l2-java17-boot30](artifacts/2026-12-25-issue16-full-l2-java17-boot30/)、[full-l2-java17-boot30-rerun](artifacts/2026-12-25-issue16-full-l2-java17-boot30-rerun/)。

## 总体结论

- **`#16` 联调示范与整体验收审计交付：`VERIFIED`**（独立消费者示范工程、JDK 17/21 × Boot 3.0.13/3.5.16 兼容矩阵、干净全量 L2 回归 `225/0/0/0`、改动后全量 L1 `126/0/0/0`、失败原件留档与四层盘点均已落盘核实）。
- **DeferX V1 整体发布结论：核心基线与优先矩阵已实测通过，存在明确披露的未覆盖/未验证项，不宣称无条件全项 V1 通过。**

> **非授权声明**：`examples/order-timeout-demo/` 仅作接入示范，**不代表首个真实应用接入**（首个真实应用须另按 [2026-12-23-first-app-checklist.md](2026-12-23-first-app-checklist.md) 逐项填写核实）。本报告**不授权**生产发布、向远端 Maven 仓库发布制品、修改业务补偿策略或配置真实生产告警。

---

## 第一层：工程与基础探针结论

| 检查项 | 状态 | 关键证据与事实 |
| --- | --- | --- |
| 三模块骨架与双库基础探针（`#2`） | `VERIFIED` | 提交 `d8ef49f`；`MySqlBaselineProbeContainerTest`（4/4）与 `PostgresBaselineProbeContainerTest`（4/4）在本次 Run 5b 中再次通过，直接加载 `docs/sql/deferx-mysql.sql` 与 `docs/sql/deferx-postgresql.sql` |
| V1 公开 API、自动装配与双库事务创建（`#3`） | `VERIFIED` | 提交 `0e69699`；`DeferXSchemaValidationContainerTest`（2/2）、`MySqlScheduleTransactionContainerTest`（9/9）与 PG 对偶测试在 Run 5b 通过；全局禁用零探测、缺表报错不自动建表已在 Run 1/Run 2 独立复验 |
| 活跃唯一冲突 `AlreadyExists` 与外层事务保护（`#4`） | `VERIFIED` | 提交 `972cd3d`；`MySqlActiveKeyConflictClassificationTest`（21/21）在 Run 1 与 Post-Fix L1 通过；MySQL 5.7.44 / 8.0.45 与 PostgreSQL 15.20 活跃唯一冲突返回 `AlreadyExists` 不破坏外层事务在 Run 2 示范工程场景 2 再次实证 |
| JDK 17 字节码与构建（Run 1） | `VERIFIED` | `JAVA_HOME=$(/usr/libexec/java_home -v 17.0.15) mvn -B clean install` 退出 `0`；17 份 XML、`126/0/0/0`（core 1、autoconfigure 121、starter 4）；`javap -v` 核验 `DeferXCoreMarker.class` 与 `DeferXAutoConfiguration.class` 均为 `major version: 61`（见 [run1 归档](artifacts/2026-12-25-issue16-core-l1-and-build/)） |
| Starter 依赖树纯净性（Run 1） | `VERIFIED` | `starter-dependency-tree.txt` 确认 `spring-jdbc` 与 `spring-data-redis` 仅作为 `deferx-spring-boot-autoconfigure` 的 `optional` 依赖存在，`lettuce-core` 仅在 `test` 作用域；`deferx-spring-boot-starter` 无传递引入 `spring-jdbc`、`spring-data-redis`、`kotlin-stdlib`、`lettuce`、`jedis`、`redisson` |
| 架构护栏：11 公开契约 / 19 公开配置 | `VERIFIED` | `DeferXIssue14ArchitectureGuardUnitTest`（2/2）在 Run 1 与 Post-Fix L1 通过，递归核验 `deferx-core` 仅含既有 11 个公开契约与 `package-info`/`internal/DeferXCoreMarker`，`DeferXProperties` 严格保持 19 个叶子配置项 |

---

## 第二层：首批垂直切片结论（W-01～W-03）

| 切片 / 工单 | 状态 | 原始报告与范围 | 当前基线 Run 5b 回归 | 明确边界 |
| --- | --- | --- | --- | --- |
| W-01 到期可执行、满载不预领（`#5`） | `VERIFIED` | [2026-12-23-w01-verification.md](2026-12-23-w01-verification.md)（MySQL 5.7.44 / PG 15.20 × 纯 DB / Redis 6.2.24，8 类 10 例） | Run 5b 全数通过 | R-01～R-04 与 Redis 故障已另票覆盖 |
| W-02 跨租约续租拒绝与过期恢复（`#6`） | `VERIFIED`（纯 DB） | [2026-12-24-w02-verification.md](2026-12-24-w02-verification.md)（双库纯 DB 三切片 RED→GREEN） | Run 5b 全数通过 | **未测 Redis 路径**；JDBC 有限锁时限另见 `#13` |
| W-03 关停跨越领取提交（`#7`） | `VERIFIED`（纯 DB） | [2026-12-24-w03-verification.md](2026-12-24-w03-verification.md)（双库纯 DB 单垂直切片 RED→GREEN） | Run 5b 全数通过 | **未测 Redis 路径**；规格「附小对照：已开始的监听在关停窗口内完成或超时」双库容器未单开切片；原 GREEN 末快照为 `PROCESSING/attempts=2` 未断言终态 `SUCCESS`；同实例关停超时后再 `start` 仅 L1 覆盖 |

---

## 第三层：扩展与专项验收结论

| 主题 / 工单 | 状态 | 关键事实与证据链接 | 明确边界与遗留说明 |
| --- | --- | --- | --- |
| 活跃快照、改期与取消（`#8`） | `VERIFIED` | 提交 `5bd3229`、`fbb9278`、`0c7220a`；归档位于 `docs/reviews/evidence/issue-8/`（含 `slice-1..12` 与 `i8-r01`）；Run 5b 双库 `Issue8SnapshotRescheduleCancel` 与 `Issue8RedisIndex` 全数通过 | 仅覆盖正常路径 Redis 索引维护；Redis 故障路径归 `#10` |
| C2 普通失败重试与最终失败（`#9` / `#20` / `#21` / `#22`） | `VERIFIED`（含已接受历史例外，纯 DB） | 见 [2026-12-24-c2-verification.md](2026-12-24-c2-verification.md)、[2026-12-24-issue9-c2-acceptance.md](2026-12-24-issue9-c2-acceptance.md)、[2026-12-24-issue20-c2-rereview.md](2026-12-24-issue20-c2-rereview.md)、[2026-12-24-issue21-c2-verification.md](2026-12-24-issue21-c2-verification.md)、[2026-12-24-issue21-c2-01-replay.md](2026-12-24-issue21-c2-01-replay.md)、[2026-12-24-issue22-c2-verification.md](2026-12-24-issue22-c2-verification.md)；Run 5b 全部 C2 双库容器用例通过 | 1) 2026-12-24 用户已接受两项历史 TDD 例外（切片 8 PG RED 缺当轮 JUnit XML 仅留 TXT；切片 9 组合行为无独立 RED）并关票 `#9`；2) `#21` `red2` 原件的 Worker SHA-256 指向修复后版本，历史归属无法证实（虽已通过 `2b43078` vs `c56541b` 独立隔离重放补证）；3) 按主代理与仓库记录，GitHub `#20/#21/#22` **仍 OPEN**（本执行未调用 `gh issue`）；4) **未测 Redis 路径** |
| Redis 故障回退、重连与隔离（`#10`） | `VERIFIED` | [2026-12-24-redis-failure-verification.md](2026-12-24-redis-failure-verification.md)（MySQL 5.7.44 / PG 15.20 × Redis 6.2.24 单机，7 个故障矩阵容器用例）；Run 5b 双库 `Issue10` 容器用例通过 | 不外推到 Redis Cluster、哨兵、托管代理或 Redis 5.0 实机；不承诺容量与端到端时延 |
| C1 事件兼容发布（`#11` / `#19`） | `VERIFIED`（纯 DB） | [2026-12-24-issue11-c1-verification.md](2026-12-24-issue11-c1-verification.md)；`#19` 修复增/删 `@DeferXKey`、脱敏报错、标量类型校验与双库 7/7 扩展，归档 `2026-12-25-issue19-c1-fix-{red,green}`；Run 5b 双库 `Issue11C1` 全数通过 | **未测 Redis 路径**；发布/回滚门禁属接入方责任（AC2 不要求 Starter 自动探测他副本） |
| 终态分批清理（`#12` / `#18`） | `VERIFIED` | [2026-12-24-issue12-cleanup-verification.md](2026-12-24-issue12-cleanup-verification.md)；`#18` 修复预算公平/并发上限/时长校验并补双库 6/6，归档 `2026-12-25-issue18-cleanup-fix-{red,green}`；**本次修复双库测试 `startUp()` 等待首轮后台清理完成竞态**（[cleanup-race-fix](artifacts/2026-12-25-issue16-cleanup-race-fix/) 12/0/0/0）并在 Run 5b 复验通过 | 历史验证采用夹具终态 `FAILED` 行，**未联动实时 C2 失败写入路径再清理**；本次 Run 5 首次失败细节见第四层披露 |
| 连接饥饿、锁等待、提交未知与集中到期争抢（`#13`） | `VERIFIED`（存在已知模拟边界） | [2026-12-24-issue13-verification.md](2026-12-24-issue13-verification.md)（MySQL 5.7.44 / PG 15.20 × 纯 DB + Redis 6.2.24 离线兜底；终版 `2026-12-24-issue13-final-regression` 28/28）；Run 5b 全数通过 | 未模拟底层 TCP RST/网络丢包与物理连接池驱逐；`COMPLETE_RETRY_PENDING`/`COMPLETE_TERMINAL_FAILED` 有界重试由 L1 覆盖，容器重点覆盖 `CLAIM`/`RENEW`/`COMPLETE_SUCCESS`；仅 2 副本 × 20 条样本，非生产压测 |
| C3 分阶段运行观测与最终失败诊断（`#14`） | `VERIFIED` | [2026-12-24-issue14-c3-verification.md](2026-12-24-issue14-c3-verification.md)（五阶段归因、低基数聚合、三分类脱敏日志与纯 DB 成功时延分离；终版 `2026-12-24-issue14-final-regression` 26/26）；Run 5b 全数通过；Run 2/3/4 示范工程场景 7 日志再次核验脱敏字段 | 未接入 Micrometer/Prometheus/OTel 后端与真实告警通道；进程内计数不承诺崩溃前无损投递 |
| R-01～R-04 回归锁（`#15` / `#17`） | `VERIFIED` | [2026-12-24-w01-r01-r04-verification.md](2026-12-24-w01-r01-r04-verification.md)；`#17` 整改新增只读空闲等待回调与公共探针 `W01R0xProbeSupport`，归档 `2026-12-25-issue17-r01-r04-fix-green`（20 类 28/28）；Run 5b 全数通过 | 原 `#15` 为无独立 RED 的回归锁 |

---

## 第四层：订单关单示范、兼容矩阵与 V1 整体结论

### 1. 本轮全轮次执行总表（Execution ID: `751abbf2-1829-4f64-bbd6-39b96ead7522`）

| 轮次 | 范围与命令摘要 | 退出码 | XML 数 | tests / fail / err / skip | 实际版本（Java / Boot / 驱动 / DB 服务端） | 归档路径 |
| --- | --- | --- | --- | --- | --- | --- |
| Run 1 | 根仓 JDK 17 `mvn -B clean install` + `javap` + `dependency:tree` | `0` | `17` | `126 / 0 / 0 / 0` | Java `17.0.15` / Boot `3.0.13` / 字节码 `major version: 61` | [core-l1-and-build](artifacts/2026-12-25-issue16-core-l1-and-build/) |
| Run 2 | 示范工程 Java 17 + Boot 3.0.13（全 3 库 + L1） | `0` | `4` | `24 / 0 / 0 / 0` | Java `17.0.15` / Boot `3.0.13` / Connector/J `8.0.33` / PGJDBC `42.5.4` / MySQL `5.7.44` (`linux/amd64`)、MySQL `8.0.45` (`linux/arm64`)、PG `15.20` (`linux/arm64`) | [demo-java17-boot30](artifacts/2026-12-25-issue16-demo-java17-boot30/) |
| Run 3 | 示范工程 Java 17 + Boot 3.5.16（排除 `mysql57`） | `0` | `3` | `17 / 0 / 0 / 0` | Java `17.0.15` / Boot `3.5.16` / Connector/J `9.7.0` / PGJDBC `42.7.11` / MySQL `8.0.45` (`linux/arm64`)、PG `15.20` (`linux/arm64`) | [demo-java17-boot35](artifacts/2026-12-25-issue16-demo-java17-boot35/) |
| Run 4 | 示范工程 Java 21 + Boot 3.5.16（排除 `mysql57`，复用 Run 1 JDK 17 编译 Starter） | `0` | `3` | `17 / 0 / 0 / 0` | Java `21.0.11` / Boot `3.5.16` / Connector/J `9.7.0` / PGJDBC `42.7.11` / MySQL `8.0.45` (`linux/arm64`)、PG `15.20` (`linux/arm64`) | [demo-java21-boot35](artifacts/2026-12-25-issue16-demo-java21-boot35/) |
| Run 5（首次，保留失败原件） | 全量 L2 `mvn -B test -Pcontainer-test -pl deferx-spring-boot-autoconfigure -am`（耗时 `17:10 min`） | `1` | 实际 L2 `88`（另混入 Run 1 旧 L1 `14`） | 实际 L2 `225 / 1 / 0 / 0` | 仅 `MySqlIssue12CleanupContainerTest#shouldCapBatchWithoutShrinkingTruncateTailAndAvoidStarvation:257` 失败（`expected: 40 but was: 39`） | [full-l2-java17-boot30](artifacts/2026-12-25-issue16-full-l2-java17-boot30/) |
| 定向清理复跑 | 修复双库 `#12` 测试 `startUp()` 同步屏障后定向复跑 | `0` | `2` | `12 / 0 / 0 / 0` | Java `17.0.15` / Boot `3.0.13` / MySQL `5.7.44` (`linux/amd64`)、PG `15.20` (`linux/arm64`) | [cleanup-race-fix](artifacts/2026-12-25-issue16-cleanup-race-fix/) |
| Run 5b（干净全量复跑） | 清空 `surefire-reports` 后全量 L2（耗时 `16:48 min`） | `0` | `88`（纯 L2，`l1_overlap=0`） | `225 / 0 / 0 / 0` | Java `17.0.15` / Boot `3.0.13` / MySQL `5.7.44` (`linux/amd64`)、MySQL `8.0.45` (`linux/arm64`)、PG `15.20` (`linux/arm64`)、Redis `6.2.24` (`linux/arm64`) | [full-l2-java17-boot30-rerun](artifacts/2026-12-25-issue16-full-l2-java17-boot30-rerun/) |
| Post-Fix L1 | 清空三模块 `surefire-reports` 后根仓 `mvn -B test` | `0` | `17` | `126 / 0 / 0 / 0` | Java `17.0.15` / Boot `3.0.13`（耗时 `19.894s`） | [core-l1-post-fix](artifacts/2026-12-25-issue16-core-l1-post-fix/) |

### 2. 示范工程实测摘要与开发期修正披露

`examples/order-timeout-demo/` 独立于根 `pom.xml`，通过 `@SpringBootApplication` 自动发现 Starter、零 Redis/Kotlin 依赖、通过 `-Ddeferx.repo.root` 直接加载权威 DDL，7 个容器场景与 L1 错误矩阵在 Run 2（3 库）/ Run 3（2 库）/ Run 4（2 库）全部通过：

- L1 契约：无 Redis/Kotlin 类路径；`deferx.enabled=false` 时零探测 `getConnection()==0` 且全部 10 个 `DeferXScheduler` 方法抛含 `deferx.enabled=false` 的 `IllegalStateException`；缺 Redis 依赖、缺 `DataSource`、多 `DataSource` 歧义、H2 不支持方言、重复 `@DeferXListener`、缺 `@DeferXType`、`deferx.worker.concurrency=0`、`deferx.cleanup.failed-retention=invalid` 全部启动快速失败。
- 容器 7 场景：缺表启动失败且未自动建表；AOP 代理同事务提交/回滚/同键 `AlreadyExists` 不破坏外层审计写入；延期改期（早期 Run 2～4 为 `+1200ms → +4500ms`；`F5` 整改后 Run 2b～4b 为 `+1200ms → +6000ms`）防提前且到期后 `CLOSED`/`SUCCESS`；支付取消后跨多周期不触发关单；到期复核三分支（`CLOSED` / `SKIPPED_STATUS_PAID` / `SKIPPED_EXTENDED`）；第 1 次写入后抛异常回滚、第 2 次同 `executionId` 且更换 `claim_token` 幂等关单（`close_count=1`、台账 1 行）；`NonRetryableDeferXException` 与额度耗尽落 `FAILED` 且 `last_error` 不含原文敏感串。

**开发期两处非 Starter 修正及建模提醒**：
1. `OrderDemoStarterContractTest` 初版将内部辅助类标为 `@Configuration`，被同包 `@SpringBootApplication` 误扫引发 `BeanDefinitionOverrideException`；已移除内部类 `@Configuration` 注解。
2. **`reschedule` 与载荷不可变建模提醒**：`DeferXScheduler.reschedule(...)` 仅更新调度时间而不改写已持久化的 `payload`。初版 `OrderTimeoutListener` 仅比较 `row.expireAtMs() > event.expectedExpireAtMs()`，导致场景 3 延期改期订单在到期后被误判 `SKIPPED_EXTENDED` 而永不关单；已改为以惰性探测的数据库当前时间 `dbNowMs` 判断 `row.expireAtMs() > dbNowMs`（避免禁用态构造期探测 DB），并同步写入 `examples/order-timeout-demo/README.md`。若业务需要版本号使旧任务严格失效，应使用 `cancel` + `schedule` 新事件或独立业务版本号。

### 3. Run 5 首次失败披露与测试竞态修复

- 首次 Run 5（归档原件完整保留于 `2026-12-25-issue16-full-l2-java17-boot30/`）中，`MySqlIssue12CleanupContainerTest#shouldCapBatchWithoutShrinkingTruncateTailAndAvoidStarvation:257` 失败：`expected: 40 but was: 39`；且该目录因未清理旧报告混入了 14 份 Run 1 的 L1 XML（真实 L2 为 88 份 XML、`225/1/0/0`）。
- 高度可疑根因（未做 SQL 线程追踪证实，但与代码路径吻合）：`startUp()` 未等待异步 `deferx-cleanup` 守护线程完成空表首轮 `runOnceInternal(gen)` 即开始后续用例的逐条自动提交 `INSERT`。
- 经规划裁定采用方案 A：仅在 MySQL 与 PostgreSQL 两份 `#12` 清理容器测试的 `startUp()` 中追加 10s/20ms 有界等待 `!cleanup.lastQueriedStatuses().isEmpty()`；未修改 `DeferXCleanup` 生产代码、未调用 `cleanup.stop()`、未弱化任何断言。定向复跑 `12/0/0/0` 与干净全量 Run 5b `225/0/0/0`（88 份纯 L2 XML，`l1_overlap=0`）均退出 `0`。

### 4. 全部 `NOT VERIFIED` / 已知边界清单

下列项目在本次 V1 验收中**未覆盖或未验证**，不得外推为已通过：

1. **Spring Boot 3.1～3.4 中间小版本**：`VERIFIED`（历史 Run 3/4 仅测 Boot `3.0.13` 与 `3.5.16`；**已于 2026-12-28 基于已发布的 `0.1.0-RC1` 制品在 `examples/order-timeout-demo` 上补齐 `3.1.12` / `3.2.12` / `3.3.13` / `3.4.13` 全量双库验收，每格 `24/0/0/0`，见文末补充记录**）。
2. **Spring Boot 3.5.16 + Connector/J 9.x 对 MySQL 5.7.44**：`VERIFIED`（历史 Run 3/4 显式排除 `mysql57`；**已于 2026-12-28 基于已发布的 `0.1.0-RC1` 制品实测 Boot `3.5.16` + `mysql-connector-j:9.7.0` 对 MySQL `5.7.44`（`7/0/0/0`），以及 Boot `3.4.13` + `mysql-connector-j:9.5.0` 对 MySQL `5.7.44`（`7/0/0/0`），见文末补充记录**）。
3. **W-02 / W-03 / C1 / C2 的 Redis 路径**：`VERIFIED`（历史 Run 5b 仅测纯 DB 路径；**W-02 过期恢复、C2 失败重试/终态失败、C1 双向兼容发布与 W-03 关停跨越领取提交的 Redis 6.2 路径均已于 2026-12-28 补齐双库实测，见文末补充记录**）。
4. **W-03 规格「附小对照：已开始的监听在关停窗口内完成或超时」的双库容器用例**：`NOT VERIFIED`（历史 Run 5b 时未单开容器切片；**已于 2026-12-28 补充实测通过，见文末补充核验记录**）。
5. **`#13` 底层 TCP RST / 网络丢包与 `COMPLETE_RETRY_PENDING` / `COMPLETE_TERMINAL_FAILED` 容器提交未知**：`NOT VERIFIED`（历史 Run 5b 容器侧仅覆盖 `CLAIM`/`RENEW`/`COMPLETE_SUCCESS`；**`COMPLETE_RETRY_PENDING` / `COMPLETE_TERMINAL_FAILED` 容器提交未知已于 2026-12-28 补齐双库实测，见文末补充记录**；底层 TCP RST / 网络丢包仍未模拟）。
6. **Redis Cluster / 哨兵 / 托管代理 / Redis 5.0 实机**：`NOT VERIFIED`（仅实测单机 Redis `6.2.24`）。
7. **本轮原生 `linux/x86_64` 全量复验**：`NOT VERIFIED`（本机为 Docker `29.8.2 aarch64`；MySQL `5.7.44` 为 `linux/amd64` 仿真执行，PG `15.20`、MySQL `8.0.45` 与 Redis `6.2.24` 均为 `linux/arm64`）。
8. **历史与外部跟踪项**：
   - GitHub `#20`、`#21`、`#22`、`#1` 仍为 `OPEN`（按既有评审与主代理交接记录，本执行未调用 `gh issue`）；
   - `#21` 历史 `red2` 归属限制（已补充独立隔离重放，原文件不改）；
   - `#12` 历史夹具 `FAILED` 未联动实时 C2 写入后再清理；
   - `#9` 存在两项 2026-12-24 用户已接受的历史 TDD 例外；
   - 首个真实应用接入清单与生产容量/告警/补偿策略（`2026-12-23-first-app-checklist.md`）尚未启动。

---

## 独立只读评审发现（`F1`～`F5`）与方案 1 整改闭环

本轮收口前经独立只读评审检出 5 项问题（`F1`～`F5`），均已在不触碰 Starter 生产代码与权威 DDL 的前提下按方案 1 完成整改并复测留证：

### 1. 代码与测试日志整改（`F2` / `F3` / `F5` + wire 静音）

| 编号 | 文件 | 整改内容 |
| --- | --- | --- |
| `F2` | `examples/order-timeout-demo/src/main/java/io/github/codingox/deferx/demo/OrderTimeoutListener.java` | 调整 `onOrderTimeout` 写库顺序：先执行带状态与到期时间条件更新 `UPDATE demo_orders SET status = 'CLOSED', close_count = close_count + 1 WHERE order_no = ? AND status = 'UNPAID' AND expire_at_ms <= ?`；仅影响行数 `== 1` 时才写入 `demo_order_close_ledger` 并调用 `timeoutAfterWriteHook`、记录 `CLOSED`；影响行数为 `0` 时记录 `SKIPPED_CONCURRENT_UPDATE` 并返回。`scenario6` 抛出瞬时异常时订单 `UPDATE` 与台账 `INSERT` 处于同一事务仍一并回滚。 |
| `F3` | `examples/order-timeout-demo/src/main/java/io/github/codingox/deferx/demo/OrderTimeoutListener.java` | 重构 `detectMySql(DataSource)`：不再静默捕获异常返回 `false` 写入 `isMySql` 缓存；`DataSource` 为空或元数据探测异常时直接抛出 `IllegalStateException("探测数据库方言失败", ex)` 交由 Worker 重试且不缓存失败结果，并同步更新类与方法注释。 |
| `F5` | `examples/order-timeout-demo/src/test/java/io/github/codingox/deferx/demo/AbstractOrderTimeoutDemoContainerTest.java` | 将 `scenario3ExtendShouldPreventEarlyExecution` 中的 `newExpire` 从 `baseNow.plusMillis(4500)` 拉宽至 `baseNow.plusMillis(6000)`，增强 `linux/amd64` 仿真场景下的时间窗口抗抖动余量（未弱化任何断言）。 |
| 日志静音 | `examples/order-timeout-demo/src/test/resources/logback-test.xml` | 新增测试日志配置，将 `com.github.dockerjava.zerodep.shaded.org.apache.hc.client5.http.wire` 与 `com.github.dockerjava.zerodep.shaded.org.apache.hc.client5.http.headers` 设为 `WARN`，避免新跑示范测试输出宿主机容器 wire 日志。 |

### 2. 示范矩阵复测实测表（Run 2b / Run 3b / Run 4b）

保留原 Run 2 / Run 3 / Run 4 目录不覆盖；每次复测前均清空 `examples/order-timeout-demo/target/surefire-reports` 并改用 `"$JAVA_HOME/bin/java" -version` 记录 `run-meta.txt`：

| 轮次 | 命令摘要 | 退出码 | XML 数 | tests / fail / err / skip | `run-meta.txt` `java -version` 与实测版本 | 归档路径 |
| --- | --- | --- | --- | --- | --- | --- |
| Run 2b | `mvn -B -f examples/order-timeout-demo/pom.xml test -Dspring-boot.version=3.0.13`（全 3 库 + L1） | `0` | `4` | `24 / 0 / 0 / 0` | `openjdk version "17.0.15"` / Boot `3.0.13` / Connector/J `8.0.33` / PGJDBC `42.5.4` / MySQL `5.7.44` (`linux/amd64`)、`8.0.45` (`linux/arm64`)、PG `15.20` (`linux/arm64`) | [demo-java17-boot30-r2](artifacts/2026-12-25-issue16-demo-java17-boot30-r2/) |
| Run 3b | `mvn -B -f examples/order-timeout-demo/pom.xml test -Dspring-boot.version=3.5.16 -DexcludedGroups=mysql57` | `0` | `3` | `17 / 0 / 0 / 0` | `openjdk version "17.0.15"` / Boot `3.5.16` / Connector/J `9.7.0` / PGJDBC `42.7.11` / MySQL `8.0.45` (`linux/arm64`)、PG `15.20` (`linux/arm64`) | [demo-java17-boot35-r2](artifacts/2026-12-25-issue16-demo-java17-boot35-r2/) |
| Run 4b | `mvn -B -f examples/order-timeout-demo/pom.xml test -Dspring-boot.version=3.5.16 -DexcludedGroups=mysql57`（复用 Run 1 JDK 17 编译 Starter） | `0` | `3` | `17 / 0 / 0 / 0` | `openjdk version "21.0.11"` / Boot `3.5.16` / Connector/J `9.7.0` / PGJDBC `42.7.11` / MySQL `8.0.45` (`linux/arm64`)、PG `15.20` (`linux/arm64`) | [demo-java21-boot35-r2](artifacts/2026-12-25-issue16-demo-java21-boot35-r2/) |

方案 1 整改仅修改 `examples/` 与文档，未触碰根仓三模块；整改后在 worktree 根执行 `JAVA_HOME=$(/usr/libexec/java_home -v 17.0.15) mvn -B test` 复核全仓 L1，退出码 `0`、`17 XML / 126/0/0/0`（耗时 `20.294s`），未另建独立产物目录，沿用 `core-l1-post-fix` 归档并登记于 `decision-log.tsv`。

### 3. `F1` 脱敏归档汇总（覆盖全部 11 个 `2026-12-25-issue16-*` 目录）

按 `#9` 先例对命中的 4 个早期目录执行：先计算未脱敏原件 SHA-256 写入 `raw.sha256`、将原件备份至仓库外 scratch 目录，再生成脱敏 Git 副本并附 `REDACTION.md`（XML 全部通过 `ElementTree.parse` 与 `<testsuite>` 计数核验）：

| 目录 | 脱敏文件 | 剥离行数 | 密码值替换次数 | XML 校验 |
| --- | --- | ---: | ---: | --- |
| [cleanup-race-fix](artifacts/2026-12-25-issue16-cleanup-race-fix/) | `maven-output.txt` | 6319 | 89 | - |
| [cleanup-race-fix](artifacts/2026-12-25-issue16-cleanup-race-fix/) | `xml/TEST-io.github.codingox.deferx.scheduler.MySqlIssue12CleanupContainerTest.xml` | 6319 | 89 | `OK (6/0/0/0)` |
| [demo-java17-boot30](artifacts/2026-12-25-issue16-demo-java17-boot30/) | `maven-output.txt` | 4985 | 66 | - |
| [demo-java17-boot30](artifacts/2026-12-25-issue16-demo-java17-boot30/) | `xml/TEST-io.github.codingox.deferx.demo.MySql80OrderTimeoutDemoContainerTest.xml` | 4985 | 66 | `OK (7/0/0/0)` |
| [full-l2-java17-boot30](artifacts/2026-12-25-issue16-full-l2-java17-boot30/) | `maven-output.txt` | 1176 | 1 | - |
| [full-l2-java17-boot30](artifacts/2026-12-25-issue16-full-l2-java17-boot30/) | `xml/TEST-io.github.codingox.deferx.scheduler.PostgresIssue13TimeoutAndClassificationContainerTest.xml` | 1176 | 1 | `OK (3/0/0/0)` |
| [full-l2-java17-boot30-rerun](artifacts/2026-12-25-issue16-full-l2-java17-boot30-rerun/) | `maven-output.txt` | 1180 | 1 | - |
| [full-l2-java17-boot30-rerun](artifacts/2026-12-25-issue16-full-l2-java17-boot30-rerun/) | `xml/TEST-io.github.codingox.deferx.scheduler.PostgresIssue13TimeoutAndClassificationContainerTest.xml` | 1180 | 1 | `OK (3/0/0/0)` |

脱敏后全量复扫全部 11 个 `docs/reviews/artifacts/2026-12-25-issue16-*` 目录（含 Run 2b / 3b / 4b）：`http.wire`、`http-outgoing-`、`http.headers`、`mem0-server`、`renderd`、`NATS.io`、`ENV:MYSQL_PASSWORD`、`ENV:MYSQL_ROOT_PASSWORD`、`ENV:POSTGRES_PASSWORD`、`MYSQL_PASSWORD`、`MYSQL_ROOT_PASSWORD`、`POSTGRES_PASSWORD`、`dataSourceProperties.*password=(?!\[REDACTED\])`、`tc.docker.io/.*password=(?!\[REDACTED\])`、`DEBUG ...com.github.dockerjava.` 及 `*.log` 文件数均严格为 **`0`**。

### 4. `F4` 早期 `run-meta.txt` `java -version` 说明

6 份早期 `run-meta.txt`（`core-l1-and-build`、`demo-java17-boot30`、`full-l2-java17-boot30`、`cleanup-race-fix`、`full-l2-java17-boot30-rerun`、`core-l1-post-fix`）采集时调用了未限定路径的 `java -version`，因此打印了系统默认 JDK `21.0.11`；实际运行 JVM 均已通过同文件 `java_home`、`mvn -version`（前 5 份除 `cleanup-race-fix`）及 XML 属性 `java.version="17.0.15"` 核实确为 Eclipse Temurin `17.0.15`。原历史 `run-meta.txt` 保持不改写；后续 Run 2b / Run 3b / Run 4b 已统一改用 `"$JAVA_HOME/bin/java" -version` 采集，输出与目标 JVM 完全一致。

---

## 2026-12-28 后续补充核验记录（不改写历史 Run 5b 原表）

- **W-03 附小对照（已开始监听在关停窗口内完成或超时）**：`VERIFIED`（纯 DB，MySQL `5.7.44` + PostgreSQL `15.20`，JDK `17.0.15`）。新增 `AbstractW03ShutdownInFlightListenerContainerTest` 及双库子类 `MySqlW03ShutdownInFlightListenerContainerTest`（`3/0/0/0`、`20.82s`）与 `PostgresW03ShutdownInFlightListenerContainerTest`（`3/0/0/0`、`13.83s`），覆盖窗口内续租完成、窗口超时停续租由 B 接管并验证旧 A 迟到写回被拒、超时边沿在途续租按最终 DB 租约恢复，详见 [2026-12-24-w03-verification.md](2026-12-24-w03-verification.md#2026-12-28-补充实测w-03-附小对照已开始监听在关停窗口内完成或超时)。
- **`#13` 失败回写（`COMPLETE_RETRY_PENDING` / `COMPLETE_TERMINAL_FAILED`）双库容器提交未知**：`VERIFIED`（MySQL `5.7.44` + PostgreSQL `15.20`，JDK `17.0.15`）。扩展 `AbstractIssue13CommitUnknownContainerTest` 新增 4 条分支（已提交丢确认命中 `EXPLICIT_REFUSAL` 立即停止、未提交断连接同 `claimToken` 重试提交，核验 `last_error` 脱敏且监听仅执行 1 次），`MySqlIssue13CommitUnknownContainerTest`（`10/0/0/0`、`24.98s`）与 `PostgresIssue13CommitUnknownContainerTest`（`10/0/0/0`、`18.17s`）合计 `20/0/0/0` 全绿，详见 [2026-12-24-issue13-verification.md](2026-12-24-issue13-verification.md#2026-12-28-补充实测complete_retry_pending--complete_terminal_failed-双库容器提交未知)。
- **W-02 过期恢复 / C2 失败重试与终态失败 / C1 双向兼容发布的 Redis 6.2 加速路径**：`VERIFIED`（MySQL `5.7.44` / PostgreSQL `15.20` × Redis `6.2.24` 单机，JDK `17.0.15`）。新增 `AbstractRedisPathW02C2C1ContainerTest` 及双库子类 `MySqlRedisPathW02C2C1ContainerTest`（`3/0/0/0`、`17.25s`）与 `PostgresRedisPathW02C2C1ContainerTest`（`3/0/0/0`、`6.91s`），在 `scan-interval=20s` 下通过 `DiscoveryEvent` 逐条证实重试与过期恢复回灌 ZSET 后均由 `REDIS_HEAD_DUE` / `REDIS_WAKE_OR_RECHECK` 快速弹出（非 DB 兜底），终态 ZSET 零残留，且 C1 V1↔V2 双向兼容与活跃唯一去重在 Redis 路径通过。
- **W-03 关停跨越领取提交的 Redis 6.2 加速路径（同日续补）**：`VERIFIED`（MySQL `5.7.44` / PostgreSQL `15.20` × Redis `6.2.24` 单机，JDK `17.0.15`）。在 `AbstractRedisPathW02C2C1ContainerTest` 中新增第 4 个场景 `shouldSkipLateClaimHandoffOnShutdownAndRecoverViaRedisWithoutZsetResidue`（`GatedTransactionManager` 拦截 `"deferx-worker"` 提交前屏障）：验证副本 A 经 Redis 加速弹出后关停闸门先关闭、迟到提交消耗一次尝试但不进入 A 监听且 ZSET 无残留；租约到期后副本 B 恢复并回灌 ZSET，在 `scan-interval=20s` 下仍经 `REDIS_HEAD_DUE` 快速再领完成 `SUCCESS`（`executeAt` 到 `finishedAt` 均约 `57ms`、`attempts=2`、`lastError=LEASE:expired`、ZSET 零残留）。复跑 `MySqlRedisPathW02C2C1ContainerTest`（`4/0/0/0`、`20.70s`）与 `PostgresRedisPathW02C2C1ContainerTest`（`4/0/0/0`、`11.17s`）全部通过。至此 W-02/W-03/C1/C2 的单机 Redis 6.2 路径均已补齐双库实测（**不改变历史 Run 5b 表格，也不外推至 Redis Cluster / 哨兵 / 托管代理 / 5.0 实机**）。
- **Spring Boot `3.1`～`3.4` 中间小版本与 Boot `3.5.16` + Connector/J `9.x` 对 MySQL `5.7.44`（同日续补，基于已发布 `0.1.0-RC1`）**：`VERIFIED`（JDK `17.0.15`，`examples/order-timeout-demo` 显式传入 `-Ddeferx.version=0.1.0-RC1`，MySQL `5.7.44` 为 `linux/amd64` 仿真，MySQL `8.0.45` 与 PostgreSQL `15.20` 为 `linux/arm64`；**不改变历史 Run 3/4 表格**）：
  - Boot `3.1.12`（`mysql-connector-j-8.0.33`）：`24/0/0/0`（MySQL 8.0 `7` / MySQL 5.7 `7` / PG 15 `7` / 契约 `3`）
  - Boot `3.2.12`（`mysql-connector-j-8.3.0`）：`24/0/0/0`（MySQL 8.0 `7` / MySQL 5.7 `7` / PG 15 `7` / 契约 `3`）
  - Boot `3.3.13`（`mysql-connector-j-8.3.0`）：`24/0/0/0`（MySQL 8.0 `7` / MySQL 5.7 `7` / PG 15 `7` / 契约 `3`）
  - Boot `3.4.13`（`mysql-connector-j-9.5.0`）：`24/0/0/0`（MySQL 8.0 `7` / MySQL 5.7 `7` / PG 15 `7` / 契约 `3`）
  - Boot `3.5.16`（`mysql-connector-j-9.7.0`）定向 `MySql57OrderTimeoutDemoContainerTest`：`7/0/0/0`（`21.70s`）
  - 边界说明：本轮仅在 `examples/order-timeout-demo` 与 JDK `17.0.15` 上补齐上述 Boot 版本矩阵，未在 JDK 21 或 `examples/kotlin-demo` 上重跑 `3.1`～`3.4`（且不外推至 MySQL 5.7 官方不支持的 9.x 驱动未来小版本行为）。
