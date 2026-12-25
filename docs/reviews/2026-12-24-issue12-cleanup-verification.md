# DeferX V1 · #12 终态分批清理核验记录

2026-12-24 · 对应 GitHub Issue `#12`。本文只记录本机容器实测，不替代规格，不宣称 V1 整体通过，**不替代独立评审**。

## 结论

终态分批清理已在 MySQL 5.7.44 与 PostgreSQL 15.20 实测：独立于 Worker 开关、按终态保留期与 DB 截止时间分批删除、`never` 跳过 FAILED、活跃行保留、批次内部上限 32 / 单轮 256、删除复核状态与 cutoff、`EXPLAIN` 走 `idx_deferx_task_finished`、`finished_at` 随终态提交原子写入。

JDK 17.0.15。命令模板：

```bash
JAVA_HOME=$(/usr/libexec/java_home -v 17.0.15) mvn test -B -Pcontainer-test \
  -pl deferx-spring-boot-autoconfigure -am \
  -Dsurefire.failIfNoSpecifiedTests=false \
  -Dtest=<TestClass>
```

L1：`DeferXWorkerAndRedisConfigTest` 8/8（含非法 `failed-retention` / 零时长启动失败）。

容器 GREEN 原件：[artifacts/2026-12-24-issue12-cleanup-green/](artifacts/2026-12-24-issue12-cleanup-green/)。

| 方言 | suite | EXPLAIN |
| --- | --- | --- |
| MySQL 5.7.44 | 12.479s | 使用 `idx_deferx_task_finished` |
| PostgreSQL 15.20 | 4.867s | `Index Only Scan using idx_deferx_task_finished` |

清理验证用夹具终态行推进，**不依赖 `#9` C2 重试路径**。

## 过程说明（TDD 偏离）

工单要求逐片留 RED 原件。本轮容器用例在生产代码落地后**首跑即绿**（MySQL 4/4、PostgreSQL 夹具修好后 4/4），没有独立的产品行为 RED。PostgreSQL 第一次失败是夹具未满足 `ck_deferx_task_lease`（MySQL 5.7 不强制 CHECK），已改夹具而非生产代码。L1 非法配置曾走过红→绿，未单独归档 RED XML。

## 明确未验证

- `#9` C2 监听失败 / 额度耗尽写入 FAILED 后再清理（本轮用夹具 FAILED 行）
- 清理对领取路径的锁等待 / 连接池影响（不承诺时延）
- 独立评审（历史冻结点见 `#18`）
- V1 整体验收

## #18 独立评审整改复测（2026-12-25）

对应 `#18` 评审发现 `C12-01～C12-07` 的修复与回归锁补齐：

- **生产修复（`DeferXCleanup` / `DeferXAutoConfiguration`）**：
  - `C12-02`：单轮工作量改按实际扫描候选数扣减（并发零行删除绝不突破 `256` 预算或死循环）；`stop()` 增加世代隔离与线程中断，循环每批检查活动世代。
  - `C12-03`：跨启用的终态（`SUCCESS` / `CANCELLED` / `FAILED`）逐批轮转共享预算，防单一终态积压饿死其余终态；单终态异常隔离不阻断其余终态。
  - `C12-04`：`interval` 与有限保留期统一要求 `>= 1ms`（含 `failed-retention` 亚毫秒拒绝）；`awaitInterval` 改用安全毫秒分片等待消除 `toNanos()` 溢出；`cutoff` 向下对齐整毫秒并保护 `1000-01-01` 下界防下溢。
  - `C12-06`：`runLoop` 补齐 `finally` 状态复位，`runOnce` 改用局部列表快照消除并发污染，移除三参构造器未使用的 `DeferXJdbcResources` 参数。
- **双库夹具与回归锁（`CleanupFixtureWriter` / 双库容器 / L1）**：
  - `C12-01`（当前 `main` `markExpiredFailed` SQL 已含 `active_key = NULL`）：补齐带非空 `business_key`/`active_key` 的过期失败双库用例，核验写入 `FAILED` + `finished_at` + 释放 `active_key` + 保留 `business_key` + 同键可重新 `schedule`。
  - `C12-05`：补齐跨终态/活跃行 `deleteFinished` 复核拒绝、有限 `failed-retention` 与三终态差异保留期、真实 `markExpiredRecoveredPending`（`finished_at IS NULL` 且 `active_key IS NOT NULL`）、40 行两批均请求 `LIMIT 32` 不缩水、混合 `40+230` 触发尾批 `LIMIT 24`、混合 `300+64` 防饿死、两个独立 `DeferXCleanup` 实例同步并发 80 行、`interval=100ms` 后台自动定时清理、`worker.enabled=true, cleanup.enabled=false` L1 校验。
  - `C12-07`：统一双库 `CleanupFixtureWriter` 写 `PROCESSING` 行时的 `lease_until` / `execution_deadline`，去除 MySQL 手工 `UPDATE`。
- **原件**：
  - L1 RED：[artifacts/2026-12-25-issue18-cleanup-fix-red/](artifacts/2026-12-25-issue18-cleanup-fix-red/)（exit 1：`DeferXCleanupUnitTest` 8 测 6 fail 1 err、`DeferXWorkerAndRedisConfigTest` 11 测 1 fail）。
  - L1 & 双库 GREEN：[artifacts/2026-12-25-issue18-cleanup-fix-green/](artifacts/2026-12-25-issue18-cleanup-fix-green/)（exit 0：`DeferXCleanupUnitTest` 8/8、`DeferXWorkerAndRedisConfigTest` 11/11、`MySqlIssue12CleanupContainerTest` 6/6、`PostgresIssue12CleanupContainerTest` 6/6）。
- **EXPLAIN 扫描量（300 非过期 + 8 过期行，`ANALYZE` 后）**：
  - MySQL 5.7.44：`type=range`, `key=idx_deferx_task_finished`, `key_len=10`, `rows=8`。
  - PostgreSQL 15.20：`Bitmap Index Scan on idx_deferx_task_finished`, `actual rows=8`, `Execution Time: 0.042 ms`。
