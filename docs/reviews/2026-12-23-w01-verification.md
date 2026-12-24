# DeferX V1 · W-01 核验记录

2026-12-23 · 对应 GitHub Issue `#5`「[V1 04] W-01：到期可执行，满载不预领」。本文只记录本机容器实测、复审修复闭环与实现边界，不替代 Worker 规格，不宣称 V1 整体通过。

## 结论

W-01 主表两案（到期可执行、满载不预领）及复审补强的 **真实 `@Transactional` Spring 代理事务隔离**、**Redis 持续流量下独立 DB 兜底扫描**、**缺 Redis 依赖启动失败**、**Worker/Execution 参数启动校验** 与 **固定执行池有界关停** 已全部通过验证：**56 个 L1 单测**与 **8 个双库容器测试类（共 10 个容器用例）**在 JDK 17.0.15 下全部 GREEN，字节码版本均为 `major version: 61`，`deferx-spring-boot-starter` 无传递引入 `spring-jdbc` / `spring-data-redis` / `kotlin-stdlib`。

R-01～R-04（`#15`）已另文记录，见 [R-01～R-04 核验记录](./2026-12-24-w01-r01-r04-verification.md)。Redis 断连/`SUBSCRIBE`/自动前缀（`#10`）不属于 W-01 原始验收，后续见 [Redis 故障核验](./2026-12-24-redis-failure-verification.md)。W-02（`#6`）见 [W-02 核验记录](./2026-12-24-w02-verification.md)；W-03（`#7`）见 [W-03 核验记录](./2026-12-24-w03-verification.md)。`reschedule`/`cancel`/`find`（`#8`）已另票落地。

## 复审发现与闭环修复摘要

在提交前双轴只读代码评审（Standards + Spec）中发现的问题均已在本票闭环修复并复跑验证：

- **ADR-0009 缺依赖启动失败**：在 `DeferXAutoConfiguration` 补齐 `MissingRedisDependenciesConfiguration`（`deferx.redis.enabled=true` 且缺 `RedisConnectionFactory` 类时立即启动失败）；`DeferXWorker.resolveScanInterval` 仅在 `redisIndex != null` 时默认 `10s`，避免退回纯 DB 却放慢 10 倍。
- **独立 DB 兜底防饿死**：`DeferXWorker.discoverDue` 在 Redis 模式下按 `scanInterval` 维护独立的 `nextDbFallbackNanos` 兜底窗口，即使 Redis 队列持续非空仍执行 DB 补偿扫描（双库 Redis 到期测试已实证漏索引任务被 DB 拾回）。
- **防空转、参数校验与执行池**：`DeferXWorker` 补齐 `concurrency` / `scanInterval` / `shutdownTimeout` / `leaseDuration` / `maxDuration` 启动校验与 `leaseUntil <= executionDeadline` 夹紧；候选非空但零领取时退避等待杜绝 0ms 热空转；将裸 `new Thread` 替换为固定大小 `ThreadPoolExecutor` + 单调时钟 `shutdownTimeout` 有界等待；用 `remaining` + `finally` 兜底归还未交接槽位；无路由事件补充 `log.warn`；`invokeListener` 改返回原始 `boolean`。
- **Redis Lua 与连接复用**：`LuaDeferXRedisIndex.ENQUEUE_LUA` 将 `wakeChannel` 由 `KEYS[2]` 移至 `ARGV[3]` 消除 Cluster/代理 `CROSSSLOT` 隐患，并清理内部开发过程异常文案；`DeferXTaskRepository.listDueTaskIds` 改为单连接内完成 DB 采样与候选查询，补充 `queryDbNow()` 空结果集检查，移除不可达异常捕获。
- **撤回越界范围（Scope Creep）**：撤回原提前实现的 `JdbcDeferXScheduler.find(UUID)` 与 `DeferXTaskRepository.findById`，统一归口工单 `#8`。
- **容器测试补强**：全部 8 个 W-01 容器测试挂载 `@Transactional` 并断言 `AopUtils.isAopProxy(...)`；4 个到期测试在业务事务提交前用独立连接断言 `demo_orders.closed=0` 且 `deferx_task.status=1, attempts=1`，提交后确认 `closed=1` 与 `SUCCESS`；MySQL 纯 DB 到期用例省略 `--deferx.worker.enabled` 实证默认自启；Redis 到期测试先停 Worker 投递确认成员再启动以消除 TOCTOU 竞态；Redis 满载测试补齐 A/B 的 `redisPopCount()` 与弹出后 ZSET 成员消失核验。

## 已验证结果（JDK 17.0.15 实跑）

### L1 单元测试（`mvn clean test -B`，共 56 例全绿）

- `deferx-core`：`DeferXCoreSkeletonTest`（1/1）
- `deferx-spring-boot-autoconfigure`：
  - `DeferXDisabledModeAutoConfigurationTest`（2/2）
  - `DeferXResourceAndListenerBindingTest`（17/17）
  - `DeferXWorkerAndRedisConfigTest`（5/5：缺 Redis 类失败、缺工厂失败、空白前缀失败、非法 Worker/Execution 参数失败、默认自启）
  - `MySqlActiveKeyConflictClassificationTest`（21/21）
  - `DeferXScheduleValidationTest`（3/3）
  - `DeferXWorkerUnitTest`（3/3：全失败不空转、Redis 持续流量下独立 DB 兜底、关停等待在途任务）
- `deferx-spring-boot-starter`：`DeferXDisabledModeStarterTest`（2/2）、`DeferXStarterSkeletonTest`（2/2）

### 双库容器测试（串行执行，共 8 类 / 10 例全绿）

| 路径 | 测试类 | 用例数 | 耗时 | 实测版本证据 |
| --- | --- | --- | --- | --- |
| MySQL 纯 DB 到期（含默认自启 + `@Transactional` 代理） | `MySqlW01DueTaskExecuteContainerTest` | 1/1 | 12.397s | `mysql:5.7.44` (`linux/amd64`)、`mysql-connector-j-8.0.33` |
| MySQL 纯 DB 满载 | `MySqlW01FullLoadNoPreclaimContainerTest` | 1/1 | 13.996s | 同上 |
| MySQL+Redis 到期 + 独立 DB 兜底 | `MySqlW01RedisDueTaskExecuteContainerTest` | 2/2 | 13.352s | MySQL `5.7.44` + Redis `6.2.24` (`linux/arm64`) |
| MySQL+Redis 满载（含 A/B `redisPopCount`） | `MySqlW01RedisFullLoadNoPreclaimContainerTest` | 1/1 | 14.08s | 同上 |
| PG 纯 DB 到期（含 `@Transactional` 代理） | `PostgresW01DueTaskExecuteContainerTest` | 1/1 | 3.978s | `PostgreSQL 15.20` (`linux/arm64`)、PGJDBC `42.5.4` |
| PG 纯 DB 满载 | `PostgresW01FullLoadNoPreclaimContainerTest` | 1/1 | 7.381s | 同上 |
| PG+Redis 到期 + 独立 DB 兜底 | `PostgresW01RedisDueTaskExecuteContainerTest` | 2/2 | 5.456s | PG `15.20` + Redis `6.2.24` (`linux/arm64`) |
| PG+Redis 满载（含 A/B `redisPopCount`） | `PostgresW01RedisFullLoadNoPreclaimContainerTest` | 1/1 | 6.322s | 同上 |

命令模板（JDK 17.0.15）：

```bash
JAVA_HOME=$(/usr/libexec/java_home -v 17.0.15) mvn clean test -B

JAVA_HOME=$(/usr/libexec/java_home -v 17.0.15) mvn test -B -Pcontainer-test \
  -pl deferx-spring-boot-autoconfigure -am \
  -Dsurefire.failIfNoSpecifiedTests=false \
  -Dtest=<TestClass>
```

镜像 digest：

- `docker.io/library/mysql:5.7.44@sha256:4bc6bc963e6d8443453676cae56536f4b8156d78bae03c0145cbe47c2aad73bb`（`linux/amd64`）
- `docker.io/library/postgres:15@sha256:dc4093953f104054d485ef4829eb20b7e72d7aec8851de75408333d4002f9dcd`（`linux/arm64`）
- `docker.io/library/redis:6.2@sha256:c1198c5ef10fbd0fefe26662bf27eec3fec17dbae77b025e1a45aeb6b9a4f231`（`linux/arm64`）

## 实现要点（与规格对齐）

- 发现候选 ≠ 领取：锁主键后再采样 DB 时间裁决；`leaseUntil` 夹紧不超过 `executionDeadline`。
- 监听不在 DeferX 领取/回写事务内；业务 `@Transactional` 代理事务提交与领取短事务隔离；SUCCESS 另开短事务回写。
- 满载 `reserved==0`：不 `listDue`、不 Lua 弹出；`fullLoadSkipCount` 可观测。
- Redis：DB 提交后 after-commit `ZADD`；弹出用 `ZRANGEBYSCORE` + `ZREM`（兼容 5.0 写法）；`ENQUEUE_LUA` 仅将 `queueKey` 放入 `KEYS`；按 `scanInterval` 保留独立 DB 兜底扫描；`spring-data-redis` 保持 Maven optional。

## 明确未验证（归后续工单）

- W-01 补充 R-01～R-04（`#15`）已另文记录，见 [R-01～R-04 核验记录](./2026-12-24-w01-r01-r04-verification.md)
- W-03 关停跨越领取提交（`#7`）已另文记录，见 [W-03 核验记录](./2026-12-24-w03-verification.md)
- `reschedule` / `cancel` / `find`（含 `find(UUID)`）与改期/取消后的 Redis 索引维护（`#8`）已另票落地
- Redis `SUBSCRIBE` / 漏通知 / 断连重连 / 自动前缀解析 / 跨应用隔离（`#10`）已另文记录，见 [Redis 故障核验](./2026-12-24-redis-failure-verification.md)
- 消费端 `DeferXEventCodec.decode` 对 `@DeferXKey` 存在性与 `business_key` 精确复核（C1）
- Redis Cluster / 托管代理拓扑兼容性
