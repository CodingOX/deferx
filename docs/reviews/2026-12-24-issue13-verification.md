# DeferX V1 · 连接饥饿、锁等待与提交结果未知核验记录（#13）

2026-12-24 · 对应 GitHub Issue `#13`「[V1 12] 连接饥饿、锁等待与提交结果未知」。本文记录隔离工作树 `feat/issue-13-db-timeouts-starvation-unknown` 的实现、双库实测证据、实际生效时限与明确未验证边界；不宣称 V1 整体发布通过。

## 结论

三条验收标准已在 **MySQL 5.7.44/InnoDB** 与 **PostgreSQL 15.20**（直接加载 `docs/sql/deferx-mysql.sql`、`docs/sql/deferx-postgresql.sql` 权威 DDL）上完成实测；集中到期争抢另在 **Redis 6.2.24** 离线兜底路径实测。

- **AC 1 · 时限与四类失败分类（切片 1，RED → GREEN，已补齐 P1-1/P1-2/P2-1/P2-3/P2-4）**：新增 `DeferXDbTimeouts`、`DeferXTaskRepository.TxTimeoutScope` 与 `WorkerDiagnostics`，在 Worker 全部短事务与只读发现语句上施加有限锁等待、SQL 与事务时限；复用业务 `DataSource`（不引入 HikariCP 编译依赖、不改写连接池配置、用户路径 `queryDbNow()` 与 Worker 路径 `queryWorkerDbNow()` 严格分离）。显式短事务状态机区分 `CONNECTION_ACQUISITION_FAILED`（`writeStarted=false`）、`DB_LOCK_OR_SQL_FAILED`、`COMMIT_UNKNOWN`（保留真实 `ctx.writeStarted`）、`EXPLICIT_REFUSAL`（`writeStarted=false`）与 `COMMITTED`；`notifyDbCallSafely` 位于事务 `try/catch` 之外，观察者异常绝不反转已提交状态。`runOneRenew` 仅在 `EXPLICIT_REFUSAL` 时置 `ownershipLost=true` 并停止后续续租。
- **AC 1 + AC 2 · 提交结果未知与有界同轮回写重试（切片 2，RED → GREEN）**：新增 `DeferXWorker.retryWriteback`（最多 3 次，间隔 `150ms` / `300ms`，单调时钟总窗口 `min(max(leaseDuration / 2, 1s), 5s)`），覆盖 `completeSuccess` / `completeRetryPending` / `completeTerminalFailure`。`CLAIM` / `RENEW` / `COMPLETE_SUCCESS` 在真实双库下均验证「已提交丢确认」与「未提交断连接」双分支，监听绝不因回写重试重跑。
- **AC 2 · 连接池饥饿双池对照（切片 3，首跑即 GREEN，无独立 RED）**：A 池（`maxPoolSize=2`、`connectionTimeout=500ms`）借尽（`active=2`、`idle=0`），B 使用独立上下文与独立连接池。到期前恢复连接并续租成功后，旧快照恢复返回 `false`（0 行）；持续饥饿至真实 DB 租约到期后，B 完成恢复（`LEASE:expired`、不改 `attempts`）、退避、新领（`attempts=2`、`tokenB != tokenA`、同 `executionId`），A 迟到回写命中 `EXPLICIT_REFUSAL` 不覆盖 B。
- **AC 3 · 多副本集中到期争抢（切片 4，无独立 RED）**：2 个独立副本（`concurrency=4`，总槽 8）同步放行首轮发现，20 条无 `business_key` 到期任务在纯 DB 与 Redis 6.2.24 离线兜底两模式下均满足候选上限、首轮 4/4 重叠未打散、零双重领取/零重复执行（20 条 `SUCCESS`、`attempts=1`），并保留纯 DB 时钟延迟样本与受控主键行锁等待对照。

## 实际生效数据库时限与来源

| 操作维度 | MySQL 5.7.44 实际生效与来源 | PostgreSQL 15.20 实际生效与来源 |
| --- | --- | --- |
| 连接获取 | `pool.getConnectionTimeout`（只读反射读自业务池，不改写；切片 1 为 `1500ms`，切片 3 为 `500ms`） | `pool.getConnectionTimeout`（只读反射读自业务池，不改写；切片 1 为 `1500ms`，切片 3 为 `500ms`） |
| 锁等待（Worker 短事务） | `5000ms` · `mysql.session(innodb_lock_wait_timeout)`（仅当原会话 `<= 0` 或 `> 5s` 时临时收紧，仅 `prev > 0` 时在设置失败或回滚前恢复；实测 `[SQLState=40001, errorCode=1205]` 在约 `6051ms` 触发，受 InnoDB 1s 监控粒度影响） | `5000ms` · `pg.set_config(lock_timeout,local)`（事务级自动还原，与原配置取更小值；实测 `[SQLState=55P03, errorCode=0]` 在 `5010ms` 触发） |
| SQL 调用（Worker 语句） | `10000ms` · `jdbc.queryTimeout`（非锁定发现查询另附 `/*+ MAX_EXECUTION_TIME(10000) */`） | `10000ms` · `pg.set_config(statement_timeout,local)` + `jdbc.queryTimeout` |
| 事务超时 | `15s`（`PROPAGATION_REQUIRES_NEW`） | `15s`（`PROPAGATION_REQUIRES_NEW`） |
| 池归还无污染核验 | 全池 3 条连接 `@@SESSION.innodb_lock_wait_timeout` 均为 `[50s, 50s, 50s]` | 全池 3 条连接 `SHOW lock_timeout` 均为 `[0, 0, 0]` |

## 切片与归档证据（JDK 17.0.15）

| 切片 | 验收 | 状态 | RED 归档 | GREEN 归档 | 结果 |
| --- | --- | --- | --- | --- | --- |
| 切片 1 | 有限锁/SQL 时限、四类分类、明确失权停续租 | `VERIFIED` | [slice1-red](artifacts/2026-12-24-issue13-slice1-red/)（exit=1，2/2 失败：7057ms / 7056ms 未提前退出） | [slice1-green](artifacts/2026-12-24-issue13-slice1-green/)（exit=0，双库 6/6，L1 88/88） | 通过 |
| 切片 2 | `CLAIM`/`RENEW`/`COMPLETE_SUCCESS` 提交未知双分支 + 有界回写重试 | `VERIFIED` | [slice2-red](artifacts/2026-12-24-issue13-slice2-red/)（exit=1，2/2 失败：无回写重试超时） | [slice2-green](artifacts/2026-12-24-issue13-slice2-green/)（exit=0，双库 12/12，L1 90/90） | 通过 |
| 切片 3 | 连接池饥饿双池对照（到期前续租 vs 持续饥饿 B 恢复新领） | `VERIFIED`（无独立 RED） | 无（基于切片 1–2 首跑即绿） | [slice3-green](artifacts/2026-12-24-issue13-slice3-green/)（exit=0，双库 4/4） | 通过 |
| 切片 4 | 多副本集中到期争抢（纯 DB + Redis 6.2 离线兜底 + 行锁等待对照） | `VERIFIED`（无独立 RED） | 无（首跑 PG 离线兜底因测试断言 `doesNotContainAnyElementsOf(empty)` 抛异常，改为 `Collections.disjoint` 后重跑） | [slice4-green](artifacts/2026-12-24-issue13-slice4-green/)（exit=0，双库 6/6） | 通过 |

全量决策日志见 [2026-12-24-issue13-decision-log.tsv](artifacts/2026-12-24-issue13-decision-log.tsv)。

## 集中到期争抢样本（非生产性能结论）

2 独立副本 × `concurrency=4`（总槽 8），20 条无 `business_key` 到期任务。所有轮次均满足 `returnedCount <= candidateRequestLimit <= reservedSlots <= min(availableSlotsBeforeReserve, 32)`，执行集合互斥且并集等于 20 条。

| 数据库 | 模式 | 发现来源 | 首轮重叠 | 发现轮次 (A/B) | 监听入口 (A/B) | COMMITTED | EXPLICIT_REFUSAL | 异常/连接/未知 | redisPop (A/B) | dbFallbackScan (A/B) | 到期→领取 ms (min/median/max)* |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| MySQL 5.7.44 | 纯 DB | `db` | 4 / 4 | 2 / 10 | 2 / 18 | 20 | 6 | 0 / 0 / 0 | 0 / 0 | 0 / 0 | 869 / 959 / 1021 |
| MySQL 5.7.44 | Redis 6.2.24 离线 | `db-fallback` | 4 / 4 | 2 / 9 | 3 / 17 | 20 | 6 | 0 / 0 / 0 | 0 / 0 | 2 / 9 | 572 / 644 / 710 |
| PostgreSQL 15.20 | 纯 DB | `db` | 4 / 4 | 10 / 1 | 20 / 0 | 20 | 4 | 0 / 0 / 0 | 0 / 0 | 0 / 0 | 295 / 336 / 367 |
| PostgreSQL 15.20 | Redis 6.2.24 离线 | `db-fallback` | 4 / 4 | 10 / 2 | 18 / 2 | 20 | 6 | 0 / 0 / 0 | 0 / 0 | 10 / 2 | 257 / 293 / 319 |

`*` 延迟严格取 `Duration.between(taskExecuteAt, dbNowAfterLock)`（纯 DB 时钟，含启动双副本上下文开销）；**仅本机容器样本观察，不推为生产性能结论**。

受控主键行锁等待对照（终版复测见 [final-regression](artifacts/2026-12-24-issue13-final-regression/)）：
- MySQL 5.7.44：`information_schema.innodb_lock_waits` + `innodb_trx` 精确阻塞边观测到 `waitingSessionId=47`、`blocking=46,state=statistics`、`INFO` 含 `FROM deferx_task WHERE id = ... FOR UPDATE`，持锁 `81ms`，随后 `outcome=EXPLICIT_REFUSAL`、`detail=status-not-pending`、`durationMs=29`（探针使用 `150ms` 间隔规避 MySQL 5.7 I_S 缓存窗口）。
- PostgreSQL 15.20：`pg_stat_activity` + `pg_blocking_pids` 观测到 `waitingSessionId=101`、`Lock:transactionid`（blocking `100`），持锁 `68ms`，随后 `outcome=EXPLICIT_REFUSAL`、`detail=status-not-pending`、`durationMs=19`。

## 独立评审修复（2 项 P1 + 4 项 P2）与终版复测

首轮独立只读评审（`f8e1f56..0cda35a`）发现 0 P0 / 2 P1 / 4 P2；经用户确认后全部修复并保留历史切片目录不动，终版原始产物归档于 [2026-12-24-issue13-final-regression](artifacts/2026-12-24-issue13-final-regression/)：

- **P1-1**：拆分无超时的 `queryDbNow()`（用户/清理路径）与 `queryWorkerDbNow()`（Worker 专用），单测锁定用户路径不调用 `setQueryTimeout`。
- **P1-2**：`notifyDbCallSafely` 移至 `executeShortTx` 与 `callReadOnlyQuery` 的 `try/catch` 块之外，单测锁定观察者抛异常不反转 `COMMIT_UNKNOWN` 或触发误重试。
- **P2-1**：精细化 `ACQUIRING_CONNECTION`、`IN_TRANSACTION`（延迟取连接）及 `COMMITTING`（保留 `ctx.writeStarted`）分类并补齐 3 个单测。
- **P2-2**：MySQL 5.7 行锁等待探针升级为 `innodb_lock_waits` + `innodb_trx` 精确阻塞边绑定（`blocking=<holderSessionId>`）。
- **P2-3**：`applyMySqlTxTimeouts` 在 `prev > 0` 且 `SET SESSION` 失败时尽力恢复；`parsePgDurationMillis` 支持空格分隔复合时长并补单测。
- **P2-4**：`summarizeError` 附带 `[SQLState=..., errorCode=...]`，切片 1 双库显式断言 `55P03` 与 `1205`；全量回归原始产物完整归档。

## 回归与兼容性核验（终版 `final-regression/`）

- **全量 L1 快测**：`JAVA_HOME=$(/usr/libexec/java_home -v 17.0.15) mvn -B clean test` → `exit=0`、`BUILD SUCCESS`，**93/93 通过**（`deferx-core` 1/1、`deferx-spring-boot-autoconfigure` 88/88（含 `DeferXWorkerUnitTest` 19/19）、`deferx-spring-boot-starter` 4/4），耗时 `22.965s`。
- **字节码主版本**：`DeferXCoreMarker.class` 与 `DeferXAutoConfiguration.class` 均为 `major version: 61`（见 `javap-major-version.txt`）。
- **`#13` 全 8 类双库容器测试**：`exit=0`，**28/28 通过**（0 失败/错误/跳过，耗时 `02:01 min`）。
- **既有容器回归**：W-02（6 类）、W-03（2 类）、C2 `OrdinaryFailureThenSuccess`（2 类）→ `exit=0`，**10/10 通过**（0 失败/错误/跳过，耗时 `02:14 min`）。
- **说明**：历史首轮全量 L1 曾发现 `DeferXWorkerUnitTest.shouldRenewUnblockedTaskWhileSiblingRenewWaitsOnRowLock` 因旧 stub 随机假 `claim_token` 失败，已仅修复 stub 保存真实绑定 `claim_token`（未改生产代码、未放宽断言）。

## 容器镜像与 DDL

- `docker.io/library/mysql:5.7.44@sha256:4bc6bc963e6d8443453676cae56536f4b8156d78bae03c0145cbe47c2aad73bb`（`linux/amd64`，驱动 `mysql-connector-j-8.0.33`，`docs/sql/deferx-mysql.sql`）
- `docker.io/library/postgres:15@sha256:dc4093953f104054d485ef4829eb20b7e72d7aec8851de75408333d4002f9dcd`（`linux/arm64`，驱动 `42.5.4`，`docs/sql/deferx-postgresql.sql`）
- `docker.io/library/redis:6.2@sha256:c1198c5ef10fbd0fefe26662bf27eec3fec17dbae77b025e1a45aeb6b9a4f231`（`redis_version:6.2.24`）

## 明确未验证边界

- `CommitFaultDataSource` 通过显式 `commit()/rollback()` 后抛出 `08006` 模拟确认丢失/连接断开，未模拟底层 TCP RST / 网络丢包及物理连接池驱逐重建。
- ~~`COMPLETE_RETRY_PENDING` 与 `COMPLETE_TERMINAL_FAILED` 的同轮有界重试由 L1 单测覆盖；双库容器重点覆盖 `CLAIM` / `RENEW` / `COMPLETE_SUCCESS`。~~（已于 2026-12-28 补齐双库容器实测，见下文补充记录）
- 切片 3 监听未加 `@Transactional`（由屏障显式借尽 A 池 2 条连接，避免业务表行锁阻塞 B 进入监听）。
- 集中到期争抢仅含 2 副本、20 条任务样本，不含生产规模压测、打散调优或连接池配额公式。
- 未覆盖 `#14`（C3 分阶段运行观测）与 V1 整体验收矩阵。

## 2026-12-28 补充实测：`COMPLETE_RETRY_PENDING` / `COMPLETE_TERMINAL_FAILED` 双库容器提交未知

- **范围与命令**（JDK `17.0.15`，加载权威 `deferx-mysql.sql` / `deferx-postgresql.sql`，零生产代码与 DDL 改动）：
  ```bash
  JAVA_HOME=$(/usr/libexec/java_home -v 17.0.15) mvn test -B -Pcontainer-test \
    -pl deferx-spring-boot-autoconfigure -am \
    -Dsurefire.failIfNoSpecifiedTests=false \
    -Dtest=MySqlIssue13CommitUnknownContainerTest,PostgresIssue13CommitUnknownContainerTest
  ```
- **实测结果**：扩展 `AbstractIssue13CommitUnknownContainerTest` 新增 4 条失败回写分支（`COMPLETE_RETRY_PENDING` 与 `COMPLETE_TERMINAL_FAILED` 的已提交丢确认 / 未提交断连接，并核验 `last_error` 脱敏且监听仅执行 1 次），MySQL `5.7.44` `10/0/0/0`（`24.98s`）、PostgreSQL `15.20` `10/0/0/0`（`18.17s`），合计 `20/0/0/0`（退出码 `0`）。
