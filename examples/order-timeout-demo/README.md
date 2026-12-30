# DeferX 订单超时关单示范工程

> 本工程**仅作接入示范**，不代表首个真实应用接入，也不构成生产配置、容量规划或告警阈值建议。首个真实应用接入须另按 [docs/reviews/2026-12-23-first-app-checklist.md](../../docs/reviews/2026-12-23-first-app-checklist.md) 逐项核实。

## 定位与边界

- 独立 Maven 工程（不继承 `deferx-parent`，不加入根 `pom.xml` `<modules>`）。
- 本仓源码验证依赖 `io.github.codingox:deferx-spring-boot-starter:0.1.0-SNAPSHOT`（先在仓根 `mvn install`）；已发布消费者可改用 Maven Central 的 `0.2.0`。通过 `@SpringBootApplication` 自动装配接入，不手工 `@Import(DeferXAutoConfiguration.class)`。
- 不引入 Redis 客户端依赖或 Kotlin 运行时依赖，验证纯 DB 模式下默认开箱即用。
- 不复制建表 SQL：容器测试通过 `-Ddeferx.repo.root` 直接加载仓库权威脚本 `docs/sql/deferx-mysql.sql` 与 `docs/sql/deferx-postgresql.sql`。

## 前置步骤

先在仓库根目录用 JDK 17 将 Starter 安装到本地 Maven 仓库：

```bash
JAVA_HOME=$(/usr/libexec/java_home -v 17.0.15) mvn -B clean install
```

## 运行命令

1. Java 17 + Spring Boot 3.0.13（含 MySQL 5.7.44、MySQL 8.0.45、PostgreSQL 15 全量容器场景）：

```bash
JAVA_HOME=$(/usr/libexec/java_home -v 17.0.15) mvn -B -f examples/order-timeout-demo/pom.xml test \
  -Dspring-boot.version=3.0.13 \
  -Ddeferx.repo.root="$(pwd)"
```

2. Java 17 + Spring Boot 3.5.16（排除 `mysql57`，因 Boot 3.5.x 管理 Connector/J 9.x）：

```bash
JAVA_HOME=$(/usr/libexec/java_home -v 17.0.15) mvn -B -f examples/order-timeout-demo/pom.xml test \
  -Dspring-boot.version=3.5.16 \
  -DexcludedGroups=mysql57 \
  -Ddeferx.repo.root="$(pwd)"
```

3. Java 21 + Spring Boot 3.5.16（排除 `mysql57`，复用 JDK 17 编译的 Starter JAR）：

```bash
JAVA_HOME=$(/usr/libexec/java_home -v 21.0.11) mvn -B -f examples/order-timeout-demo/pom.xml test \
  -Dspring-boot.version=3.5.16 \
  -DexcludedGroups=mysql57 \
  -Ddeferx.repo.root="$(pwd)"
```

## 覆盖场景

- `OrderDemoStarterContractTest`（L1，无 Docker）：无 Redis/Kotlin 类路径检查、`deferx.enabled=false` 零探测与 10 个禁用方法异常校验、7 类启动失败配置错误矩阵。
- `MySql57OrderTimeoutDemoContainerTest` / `MySql80OrderTimeoutDemoContainerTest` / `Postgres15OrderTimeoutDemoContainerTest`（L2 容器）：
  1. 空库缺表启动失败且不自动建表；
  2. 随单提交、回滚对照与活跃唯一冲突 `AlreadyExists` 不破坏外层事务；
  3. 延期改期防提前执行；
  4. 支付取消后不触发关单；
  5. 到期复核三分支（未支付关单、已支付跳过、DB 到期时间已后移跳过）；
  6. 监听抛瞬时异常回滚后的幂等重试（跨重试 `context.taskId()` 稳定、`claim_token` 更换）；
  7. 最终失败（`NonRetryableDeferXException` 与重试额度耗尽，脱敏 `last_error`）。

## 建模注意事项（`reschedule` 与载荷不可变性）

- `DeferXScheduler.reschedule(...)` 仅更新调度时间（`scheduled_at` / `execute_at`），**不会改写已持久化的事件载荷 `payload`**。
- 因此，业务监听器在做「到期复核」时，若使用 `reschedule` 延期订单，必须以数据库当前时间核对 `demo_orders.expire_at_ms <= dbNow`（不能仅因 `demo_orders.expire_at_ms > event.expectedExpireAtMs` 就永久跳过关单）。
- 若业务需要基于版本号严格使旧任务失效，应使用 `cancel` + `schedule` 新事件（或独立的业务版本号），而非 `reschedule`。
