# DeferX Kotlin 接入兼容示范

> 独立消费者示范工程，**仅用于接入兼容性验证与示例说明**，不是正式发布的制品，也不代表生产容量/告警配置建议。
> 从本仓源码跑测试时 Starter 版本为 `0.1.0-SNAPSHOT`，需要先在仓库根用 JDK 17 安装到本地 Maven 仓库（见「运行」）。独立消费者可用 Maven Central 已发布的 `0.2.0`（`-Ddeferx.version=0.2.0`）。

## 定位与边界

- 独立 Maven 工程（`io.github.codingox.demo:deferx-kotlin-demo:0.1.0-SNAPSHOT`），**不继承** `deferx-parent`，也**不加入**根 `pom.xml` 的 `<modules>`，与根 reactor 无关地单独构建与测试。
- 业务端只依赖公开坐标 `io.github.codingox:deferx-spring-boot-starter:0.1.0-SNAPSHOT` 与 `spring-boot-starter-jdbc`，通过 `@SpringBootApplication` 自动装配接入，不手工 `@Import` 自动配置类，不注册/替换任何 `ObjectMapper` Bean。
- **Kotlin 依赖属于样例端自己**：`kotlin-maven-plugin`、`kotlin-stdlib`、`kotlin-reflect` 均由样例 POM 显式固定为 `1.9.25`，`jvmTarget=17`；Starter 及其聚合依赖树不包含任何 Kotlin 运行时。
- 不引入 `jackson-module-kotlin`，不引入 Redis 客户端依赖；不修改 Starter 生产代码、公开 API、DDL、ADR 或根 README。
- 不复制建表 SQL：容器测试通过 `-Ddeferx.repo.root` 直接加载仓库权威脚本 `docs/sql/deferx-mysql.sql` 与 `docs/sql/deferx-postgresql.sql`。
- 容器测试仅使用官方开源镜像的精确版本标签 `mysql:8.0.45`、`postgres:15.20`；Testcontainers 固定 `1.21.4`，Ryuk 使用其默认公开镜像 `testcontainers/ryuk:0.12.0`。每个测试类独占一个 Testcontainers 临时容器、随机端口，不连接任何已有数据库；每个用例前显式清理该独占容器的业务表与 `deferx_task`，不会互相污染。

## 测试边界：显式容器数据源与确定性 Worker gate

**显式测试 DataSource，不依赖 Boot 地址绑定**

- 测试上下文在 `refresh` 前通过 `ApplicationContextInitializer` 注册名为 `dataSource` 的显式 `HikariDataSource` Bean；其 JDBC URL、用户名、密码与驱动类直接取自**当次** Testcontainers 实例（MySQL 使用容器匹配的 Connector/J 驱动，PostgreSQL 使用 PG 驱动），`driverClassName` 与 `jdbcUrl` 来自同一个 `container`，不存在混用。
- 该 Bean 由 Spring 管理生命周期（`destroyMethodName=close`），生产者/消费者上下文关闭后连接池即关闭，并有用例断言 `isClosed`。
- 测试**不再传递任何 `--spring.datasource.*` 参数**。每个上下文启动后都核对：注入的应用 `DataSource` 是显式 Hikari 池、配置的 `jdbcUrl`/`driverClassName`/`username` 与当次容器相等、实际连接的 `DatabaseMetaData.url` 等于容器 URL；`JdbcTemplate` 与该池是同一实例；`DataSourceTransactionManager` 绑定的 `dataSource` 也是同一实例。事务写入、真实 Worker 与测试独立连接因此都落在同一个临时容器。
- 回归用例模拟外部环境提供 `SPRING_DATASOURCE_HIKARI_JDBC_URL=jdbc:inert-override:must-never-be-used`（该 URL 为惰性无效协议，修复前红灯因 Boot 将其绑定到 Hikari 后驱动立即拒绝，不发起任何外部网络连接）。断言该属性确实存在于 Spring Environment，但应用池、事务与真实 Worker 均不受影响；修复后该回归在 Boot 3.0.13 / 3.5.16 双库转绿。

**确定性 Worker gate：先完成全部活跃态断言，再启动真实 Worker**

- 有投递的切片 1/3/4：先只启动 `--deferx.worker.enabled=false` 的真实生产者上下文（公开 Starter 配置；此上下文 Worker 不启动、不领取、不恢复）。调度、`scheduler.find`、`AlreadyExists`、原载荷/备注、外层事务审计与数据库行数等全部活跃态断言都在该阶段完成。
- 切片 1 在生产者阶段还等待数据库时间越过原计划时刻并超过多个扫描周期（`expiresAt + 650ms`，扫描间隔 `120ms`），断言任务仍为 `PENDING`、`attempts=0`、生产者监听器零投递；随后关闭生产者上下文。
- 再启动独立的 `--deferx.worker.enabled=true` 消费者上下文，由真实 Starter Worker 从同一 Testcontainers 领取已到期任务，真实 `@DeferXListener` 收到精确重建事件，随后等待公开 `find` 进入终态并确认只投递一次。
- 切片 3 的全部重复提交/审计/原任务载荷快照断言、切片 4 的 UUID 键提取/去重/不同 UUID 键独立创建断言同样都在 Worker 禁用的生产者阶段完成；不存在原先依赖 1.2–1.8s 投递窗口的“活跃断言与 Worker 领取赛跑”。
- 切片 2（回滚）保持单个 Worker 启用的真实上下文：业务异常回滚后等待越过原计划时刻及多个扫描周期，断言业务行、任务行与监听器投递均为 0。
- 全程只使用公开 Starter 配置/公开 API 与标准 Spring JDBC 类型；不引用 Starter 内部类作为样例接缝、不直接修改 `deferx_task` 行来模拟领取，也不使用 `Thread.sleep` 作为同步手段（等待均为公开状态轮询或数据库时间越过计划时刻）。

## 样例端显式依赖与构建版本

| 项 | 默认值 | 覆盖方式 | 说明 |
| :--- | :--- | :--- | :--- |
| Kotlin 编译器 / stdlib / reflect | `1.9.25` | 样例 `pom.xml` 的 `kotlin.version` | 不依赖 Boot BOM 管理的 Kotlin 版本，也不传播至 Starter |
| Kotlin `jvmTarget` | `17` | `kotlin.jvmTarget` | 产物字节码 major version 61 |
| Spring Boot | `3.0.13` | `-Dspring-boot.version=3.5.16` | Jackson、MySQL/PG 驱动版本跟随所选 Boot BOM |
| DeferX Starter | `0.1.0-SNAPSHOT` | `-Ddeferx.version=...` | 仅公开坐标，不引用任何内部 module 源码；独立消费者可用 Maven Central `0.2.0` |
| Testcontainers | `1.21.4` | `testcontainers.version` | BOM 先于 Boot BOM 导入以固定版本 |

## Kotlin 与 Starter 私有 Jackson / 代理的兼容要点

1. **私有 mapper 不是应用 `ObjectMapper`**：`DeferXEventCodec` 使用独立裸 Jackson `ObjectMapper`，只显式注册 `JavaTimeModule`，不按类路径自动发现模块。在 Spring 容器里注册 `KotlinModule` 或自定义 `ObjectMapper` **不会**影响 Starter 的事件编解码。
2. **最小显式注解方案**：data class 主构造器使用 `@JsonCreator`，每个构造参数使用 `@param:JsonProperty("jsonName")`；嵌套 data class（`OrderLine`、`ShippingAddress`）同样处理。这样私有 mapper 通过主构造器重建对象，无需 `jackson-module-kotlin`。
3. **业务标识注解显式放到 backing field**：使用 `@field:DeferXKey`。Starter 的 `DeferXKeyDescriptor.forField` 通过反射读取字段，注解字段名必须与 `@param:JsonProperty` 的 JSON 属性名一致。`javap -v` 已验证 `DeferXKey` 出现在字段的 `RuntimeVisibleAnnotations`、`JsonProperty` 出现在构造器参数的 `RuntimeVisibleParameterAnnotations`。
4. **时间与集合载荷**：`JavaTimeModule` + `WRITE_DATES_AS_TIMESTAMPS` 关闭使 `Instant` 以 ISO-8601 文本往返；样例中纳秒级 `occurredAt` 逐值精确重建。枚举、`List`、嵌套 data class、`null` 字段、中文字符串都由真实监听器收到的对象逐字段断言。
5. **金额使用 Long 最小货币单位**：切片 1 首次绿色尝试中，`BigDecimal("1299.50")` 经私有 mapper 的 JSON 树重建为 `1299.5`（数值相等但标度被规范化），Kotlin data class 的 `equals` 对 `BigDecimal` 标度敏感从而不相等。这不是 Starter 缺陷，但属于接入注意事项：样例改用 `amountInCents: Long` / `unitPriceInCents: Long`，既保持精确的 data class 相等，也避免二进制浮点问题。若业务必须保留 `BigDecimal` 标度，请自行以 `compareTo` 比较金额，或改用字符串/整数最小单位建模。
6. **`@Transactional` 必须可被代理**：Kotlin 类与成员默认 `final`，CGLIB 无法代理 final 方法。样例的 `OrderTimeoutService`、`InventoryReleaseService` 显式声明 `open class` 且 `@Transactional` 公共方法声明 `open fun`（也可改用 `kotlin-spring` / all-open 插件）。测试断言 `AopUtils.isAopProxy(service)` 为真，并通过真实回滚验证事务确实生效。
7. **监听器签名**：`@DeferXListener` 标注的方法为 public、同步、Kotlin 返回 `Unit`（JVM 签名为 `void`），参数使用 `(Event, DeferXContext)`；`context.taskId()` 返回跨重试稳定的任务 ID，`attempt` 从 1 开始，`maxAttempts` 来自监听注解覆盖值。

## 覆盖的可观测行为

| 测试 | 行为（公开入口与测试阶段） | 关键断言 |
| :--- | :--- | :--- |
| 1 `orderCommitDeliversExactKotlinEventPayload` | `OrderTimeoutService.placeOrder`（`@Transactional open fun`）在 Worker 禁用的生产者上下文中写入业务订单并调用真实 `DeferXScheduler.schedule(event, expiresAt, remark)`；关闭生产者后由独立 Worker 启用消费者上下文消费 | 经 AOP 代理；返回 `Created`；同事务订单行与任务行可见；按 `OrderTimeoutEvent + orderNo` 的 `find` 返回同一 taskId、备注且 `status=PENDING, attempts=0`；数据库时间越过原计划时刻 +650ms 后仍 `PENDING/attempts=0` 且生产者监听器零投递；消费者真实 Worker 回调 `OrderTimeoutListener`，完整 data class 载荷相等（Long 分金额、嵌套行、中文标签、枚举、纳秒 Instant、null 备注），`context.taskId()=taskId`、`attempt=1`、`maxAttempts=3`，终态后仅投递一次 |
| 2 `orderRollbackLeavesNoOrderTaskOrDelivery` | `OrderTimeoutService.placeOrderThenFail`：写入订单、调度返回 `Created(taskId)` 后抛业务拒绝异常（Worker 全程启用的真实上下文） | 真实 Spring 事务代理回滚；独立连接查订单行、按业务键与全表任务行均为 0；`scheduler.find(taskId)` 与 `find(OrderTimeoutEvent.class, orderNo)` 均为空；越过原计划时间 +900ms 并跨多个扫描周期后监听器无任何投递，业务行/任务行仍为 0 |
| 3 `duplicateActiveOrderReturnsAlreadyExistsAndKeepsOriginalPayloadAndOuterTransaction` | `OrderTimeoutService.recordReminderAttempt`：Worker 禁用的生产者上下文中同一活跃 `@DeferXKey` 再次提交（载荷/备注不同）；关闭生产者后由独立 Worker 启用消费者上下文消费 | 第一次 `Created`，第二次 `AlreadyExists`；外层事务中重复提交的审计写入与第一次审计都提交（未 poisoned rollback-only）；仅 1 条任务行；`find(eventType, key)` 返回原 taskId/原备注且 `status=PENDING`；生产者监听器零投递；消费者只收到一次且是**原始载荷**（金额/渠道/标签/备注未被竞争提交覆盖）；任务终态后仅 1 次投递 |
| 4 `uuidKeyedInventoryEventIsExtractedDedupedAndDeliveredExactly` | `InventoryReleaseService.requestRelease`：Worker 禁用的生产者上下文中第二个 data class 使用 `UUID` 类型 `@field:DeferXKey` (`reservationId`)；关闭生产者后由独立 Worker 启用消费者上下文消费 | 第一次 `Created`；同 UUID 不同载荷再次提交 `AlreadyExists` 且原载荷保留；`find(InventoryReleaseEvent.class, UUID)` 返回原任务且 `status=PENDING`；数据库 `deferx_task.business_key` 精确等于规范小写 UUID 文本；不同 UUID 业务键在第一个任务仍活跃时**先后独立创建**（不是并发压力断言，不声称同时领取/同时投递）均返回 `Created`；两条事件均由真实 `InventoryReleaseListener` 精确重建并各投递一次，`maxAttempts=2` |
| 5 `externalHikariBindingOverrideIsIgnoredAndTransactionsAndWorkerUseTestContainer` | 回归：生产者/消费者两个上下文均带模拟外部环境 `SPRING_DATASOURCE_HIKARI_JDBC_URL=jdbc:inert-override:must-never-be-used`，仍通过 `OrderTimeoutService.placeOrder` 落库调度并由真实 Worker 投递 | Spring Environment 中确实可见该覆盖属性的宽松解析值；应用 DataSource 仍是测试直接注册的 Hikari 池，配置 URL/驱动/账号与实际连接 `DatabaseMetaData.url` 均等于当次 Testcontainers；`JdbcTemplate`、`DataSourceTransactionManager` 与 Hikari 池同一实例；事务写入的业务行/任务行在容器内独立连接可见；真实 Worker 从同一容器领取并精确投递一次；关闭两个上下文后各自 Hikari 池 `isClosed=true` |

## 验证过程与本次整改（0.1.0-RC1 发布准备）

- 原垂直切片 1–4 均按 TDD 先写行为测试并保留真实红灯（骨架服务 `kotlin.NotImplementedError`，两库各 1 个用例失败、`Tests run: 2` 命中），再最小实现转绿；原始日志与 Surefire 报告保存在工单证据目录。
- 整改 1（数据源绑定回归）：先只新增显式容器 URL 断言并运行于 Boot 3.0.13 与 3.5.16 × MySQL/PostgreSQL，共四个“数据库×Boot”组合真实红灯（`Tests run: 2, Errors: 2`；Boot 将外部覆盖值绑定到 Hikari 后，`Driver org.postgresql.Driver/com.mysql.cj.jdbc.Driver claims to not accept jdbcUrl, jdbc:inert-override:must-never-be-used`，未发起网络连接）。随后改为测试上下文显式注册直连当前容器的 HikariDataSource 并完成业务事务/Worker 校验，同一回归四组合全部转绿，并纳入最终矩阵。
- 整改 2（去除 Worker 竞态）：切片 1/3/4 改为 Worker 禁用生产者上下文 + 独立 Worker 启用消费者上下文，所有活跃态断言在 Worker 不存在时完成；切片 2 保持 Worker 启用并验证越过计划时刻未投递。整改前曾观察到的共享容器残留行导致的绝对计数失败已由 `@BeforeEach` 对独占容器显式清理解决。
- 最终矩阵每格运行 **10 个真实容器测试**（MySQL 5 + PostgreSQL 5），全部通过；所有测试源码改动仅位于 `examples/kotlin-demo/src/test/**`，未修改 POM、生产样例或 Starter。

## 运行

**前置条件**

- 本机需要可用的 Docker 兼容容器引擎（`docker info` 成功），并能使用官方开源镜像 `mysql:8.0.45`、`postgres:15.20` 与 Testcontainers 1.21.4 默认公开 Ryuk 镜像 `testcontainers/ryuk:0.12.0`（本机无缓存时首次可从 Docker Hub / 公共镜像仓库拉取）。不需要也不得连接任何已有数据库；测试只用 Testcontainers 临时随机端口与独占临时容器。
- 不要在无 Docker 的环境运行本样例的容器测试；它们不是 L1 内存测试。
- 先在仓库根用 JDK 17 将当前 Starter 安装到本地 Maven 仓库（版本保持 `0.1.0-SNAPSHOT`）：

```bash
JAVA_HOME=$(/usr/libexec/java_home -v 17.0.15) mvn -B clean install
```

> `$(/usr/libexec/java_home -v ...)` **仅 macOS 可用**。Linux、Windows 或其他环境请直接显式设置 `JAVA_HOME` 为本机 Temurin JDK 17.0.15（或 21.0.11）的安装目录，例如 `JAVA_HOME=/opt/temurin-17.0.15`，不要照搬 `java_home` 命令；以下矩阵命令保留 macOS 写法。
>
> 本机同时做多工单隔离时，可为上述命令及下面的样例命令追加 `-Dmaven.repo.local=<独立本地仓库目录>`，避免与主工作树或其他执行的同版本 SNAPSHOT 制品互相覆盖。
>
> 独立消费者可跳过仓根 `install`，直接 `-Ddeferx.version=0.2.0` 使用 Maven Central 制品。本仓源码矩阵默认仍用本地 `0.1.0-SNAPSHOT`。

1. 默认组合：Temurin Java 17.0.15 + Spring Boot 3.0.13（MySQL 8.0.45 5 个 + PostgreSQL 15.20 5 个，共 10 个真实容器用例）：

```bash
JAVA_HOME=$(/usr/libexec/java_home -v 17.0.15) mvn -B -f examples/kotlin-demo/pom.xml test \
  -Ddeferx.repo.root="$(pwd)"
```

2. 兼容矩阵其余三格（同一份 Kotlin 测试源码，复用 JDK 17 编译的 Starter SNAPSHOT JAR，由样例 BOM 切换 Boot 版本；运行时均使用真实 Temurin）：

```bash
# Temurin Java 17.0.15 + Spring Boot 3.5.16
JAVA_HOME=$(/usr/libexec/java_home -v 17.0.15) mvn -B -f examples/kotlin-demo/pom.xml test \
  -Dspring-boot.version=3.5.16 -Ddeferx.repo.root="$(pwd)"

# Temurin Java 21.0.11 + Spring Boot 3.0.13
JAVA_HOME=$(/usr/libexec/java_home -v 21.0.11) mvn -B -f examples/kotlin-demo/pom.xml test \
  -Dspring-boot.version=3.0.13 -Ddeferx.repo.root="$(pwd)"

# Temurin Java 21.0.11 + Spring Boot 3.5.16
JAVA_HOME=$(/usr/libexec/java_home -v 21.0.11) mvn -B -f examples/kotlin-demo/pom.xml test \
  -Dspring-boot.version=3.5.16 -Ddeferx.repo.root="$(pwd)"
```

只跑单个用例/数据库可加 `-Dtest='MySql80KotlinDemoContainerTest#orderCommitDeliversExactKotlinEventPayload'`、`-Dtest='Postgres15KotlinDemoContainerTest'` 等 Surefire 选择器。

## 实测结果（整改后最终矩阵）

运行时 JDK 由各格 Surefire XML 的 `java.version` 与 `java.home`（Temurin 安装路径）确认真实版本，非默认 JBR；Spring Boot 版本由启动日志横幅确认。

| JDK（`java.version`，真实 Temurin） | Spring Boot（启动日志） | MySQL 8.0.45 | PostgreSQL 15.20 | 用例合计 |
| :--- | :--- | :--- | :--- | :--- |
| Temurin 17.0.15 | 3.0.13 | 5/5 通过 | 5/5 通过 | 10 通过，0 失败/0 错误/0 跳过 |
| Temurin 17.0.15 | 3.5.16 | 5/5 通过 | 5/5 通过 | 10 通过，0 失败/0 错误/0 跳过 |
| Temurin 21.0.11 | 3.0.13 | 5/5 通过 | 5/5 通过 | 10 通过，0 失败/0 错误/0 跳过 |
| Temurin 21.0.11 | 3.5.16 | 5/5 通过 | 5/5 通过 | 10 通过，0 失败/0 错误/0 跳过 |

原始 Maven 日志、Surefire XML、整改回归先红/后绿日志、逐切片历史记录、JDK 版本与字节码/注解核验保存在工单 #29 的本地证据目录（按仓库约定不入仓全量日志）；模块/Starter 依赖树与发布附件检查由根构建负责，不在本样例 POM 中传播任何 Kotlin 依赖。
