# DeferX Kotlin 接入兼容示范

> 独立消费者示范工程，**仅用于接入兼容性验证与示例说明**，不是正式发布的制品，也不代表生产容量/告警配置建议。
> Starter 当前版本仍为 `0.1.0-SNAPSHOT`，需要先在仓库根用 JDK 17 安装到本地 Maven 仓库（见「运行」）。

## 定位与边界

- 独立 Maven 工程（`io.github.codingox.demo:deferx-kotlin-demo:0.1.0-SNAPSHOT`），**不继承** `deferx-parent`，也**不加入**根 `pom.xml` 的 `<modules>`，与根 reactor 无关地单独构建与测试。
- 业务端只依赖公开坐标 `io.github.codingox:deferx-spring-boot-starter:0.1.0-SNAPSHOT` 与 `spring-boot-starter-jdbc`，通过 `@SpringBootApplication` 自动装配接入，不手工 `@Import` 自动配置类，不注册/替换任何 `ObjectMapper` Bean。
- **Kotlin 依赖属于样例端自己**：`kotlin-maven-plugin`、`kotlin-stdlib`、`kotlin-reflect` 均由样例 POM 显式固定为 `1.9.25`，`jvmTarget=17`；Starter 及其聚合依赖树不包含任何 Kotlin 运行时。
- 不引入 `jackson-module-kotlin`，不引入 Redis 客户端依赖；不修改 Starter 生产代码、公开 API、DDL、ADR 或根 README。
- 不复制建表 SQL：容器测试通过 `-Ddeferx.repo.root` 直接加载仓库权威脚本 `docs/sql/deferx-mysql.sql` 与 `docs/sql/deferx-postgresql.sql`。
- 容器测试仅使用官方开源镜像的精确版本标签 `mysql:8.0.45`、`postgres:15.20`；Testcontainers 固定 `1.21.4`，Ryuk 使用其默认公开镜像 `testcontainers/ryuk:0.12.0`。每个测试类独占一个 Testcontainers 临时容器、随机端口，不连接任何已有数据库；每个用例前显式清理该独占容器的业务表与 `deferx_task`，不会互相污染。

## 样例端显式依赖与构建版本

| 项 | 默认值 | 覆盖方式 | 说明 |
| :--- | :--- | :--- | :--- |
| Kotlin 编译器 / stdlib / reflect | `1.9.25` | 样例 `pom.xml` 的 `kotlin.version` | 不依赖 Boot BOM 管理的 Kotlin 版本，也不传播至 Starter |
| Kotlin `jvmTarget` | `17` | `kotlin.jvmTarget` | 产物字节码 major version 61 |
| Spring Boot | `3.0.13` | `-Dspring-boot.version=3.5.16` | Jackson、MySQL/PG 驱动版本跟随所选 Boot BOM |
| DeferX Starter | `0.1.0-SNAPSHOT` | `-Ddeferx.version=...` | 仅公开坐标，不引用任何内部 module 源码 |
| Testcontainers | `1.21.4` | `testcontainers.version` | BOM 先于 Boot BOM 导入以固定版本 |

## Kotlin 与 Starter 私有 Jackson / 代理的兼容要点

1. **私有 mapper 不是应用 `ObjectMapper`**：`DeferXEventCodec` 使用独立裸 Jackson `ObjectMapper`，只显式注册 `JavaTimeModule`，不按类路径自动发现模块。在 Spring 容器里注册 `KotlinModule` 或自定义 `ObjectMapper` **不会**影响 Starter 的事件编解码。
2. **最小显式注解方案**：data class 主构造器使用 `@JsonCreator`，每个构造参数使用 `@param:JsonProperty("jsonName")`；嵌套 data class（`OrderLine`、`ShippingAddress`）同样处理。这样私有 mapper 通过主构造器重建对象，无需 `jackson-module-kotlin`。
3. **业务标识注解显式放到 backing field**：使用 `@field:DeferXKey`。Starter 的 `DeferXKeyDescriptor.forField` 通过反射读取字段，注解字段名必须与 `@param:JsonProperty` 的 JSON 属性名一致。`javap -v` 已验证 `DeferXKey` 出现在字段的 `RuntimeVisibleAnnotations`、`JsonProperty` 出现在构造器参数的 `RuntimeVisibleParameterAnnotations`。
4. **时间与集合载荷**：`JavaTimeModule` + `WRITE_DATES_AS_TIMESTAMPS` 关闭使 `Instant` 以 ISO-8601 文本往返；样例中纳秒级 `occurredAt` 逐值精确重建。枚举、`List`、嵌套 data class、`null` 字段、中文字符串都由真实监听器收到的对象逐字段断言。
5. **金额使用 Long 最小货币单位**：切片 1 首次绿色尝试中，`BigDecimal("1299.50")` 经私有 mapper 的 JSON 树重建为 `1299.5`（数值相等但标度被规范化），Kotlin data class 的 `equals` 对 `BigDecimal` 标度敏感从而不相等。这不是 Starter 缺陷，但属于接入注意事项：样例改用 `amountInCents: Long` / `unitPriceInCents: Long`，既保持精确的 data class 相等，也避免二进制浮点问题。若业务必须保留 `BigDecimal` 标度，请自行以 `compareTo` 比较金额，或改用字符串/整数最小单位建模。
6. **`@Transactional` 必须可被代理**：Kotlin 类与成员默认 `final`，CGLIB 无法代理 final 方法。样例的 `OrderTimeoutService`、`InventoryReleaseService` 显式声明 `open class` 且 `@Transactional` 公共方法声明 `open fun`（也可改用 `kotlin-spring` / all-open 插件）。测试断言 `AopUtils.isAopProxy(service)` 为真，并通过真实回滚验证事务确实生效。
7. **监听器签名**：`@DeferXListener` 标注的方法为 public、同步、Kotlin 返回 `Unit`（JVM 签名为 `void`），参数使用 `(Event, DeferXContext)`；`executionId` 与任务 ID 一致，`attempt` 从 1 开始，`maxAttempts` 来自监听注解覆盖值。

## 覆盖的可观测行为

| 切片 | 行为（公开入口） | 关键断言 |
| :--- | :--- | :--- |
| 1 | `OrderTimeoutService.placeOrder`（`@Transactional open fun`）写入业务订单并调用真实 `DeferXScheduler.schedule(event, expiresAt, remark)` | 经 AOP 代理；返回 `Created`；同事务订单行与任务行可见；按 `OrderTimeoutEvent + orderNo` 可 `find` 到同一 taskId 与备注；真实 Worker 回调 `OrderTimeoutListener`，收到的 data class 与发送的完整载荷相等（Long 分金额、嵌套行、中文标签、枚举、纳秒 Instant、null 备注），`executionId=taskId`、`attempt=1`、`maxAttempts=3` |
| 2 | `OrderTimeoutService.placeOrderThenFail`：写入订单、调度返回 `Created(taskId)` 后抛业务拒绝异常 | 真实 Spring 事务代理回滚；独立连接查订单行、按业务键与全表任务行均为 0；`scheduler.find(taskId)` 与 `find(OrderTimeoutEvent.class, orderNo)` 均为空；越过原计划时间并跨多个扫描周期后监听器无任何投递 |
| 3 | `OrderTimeoutService.recordReminderAttempt`：同一活跃 `@DeferXKey` 再次提交，但载荷/备注不同 | 第一次 `Created`，第二次 `AlreadyExists`；外层事务中重复提交的审计写入与第一次审计都提交（未 poisoned rollback-only）；仅 1 条任务行；`find(eventType, key)` 返回原 taskId 与原备注；监听器只收到一次且是**原始载荷**（金额/渠道/标签/备注未被竞争提交覆盖）；任务终态后仅 1 次投递 |
| 4 | `InventoryReleaseService.requestRelease`：第二个 data class 使用 `UUID` 类型 `@field:DeferXKey` (`reservationId`) | 第一次 `Created`；同 UUID 不同载荷再次提交 `AlreadyExists` 且原载荷保留；`find(InventoryReleaseEvent.class, UUID)` 返回原任务；数据库 `deferx_task.business_key` 精确等于规范小写 UUID 文本；不同 UUID 可并发 `Created`；两条事件均由真实 `InventoryReleaseListener` 精确重建并各投递一次，`maxAttempts=2` |

TDD 过程：每个切片的测试先于实现编写并运行，记录到真实红灯（`kotlin.NotImplementedError`，2 个数据库各 1 个用例失败，Surefire 命中测试数非 0），再以最小实现转绿；各切片绿灯均同时运行 MySQL 8.0.45 与 PostgreSQL 15.20。首轮整套运行曾暴露用例间绝对任务行数断言共享容器残留数据的测试隔离问题，已在 `@BeforeEach` 对独占容器显式清理并复跑通过（未改生产/Starter 代码来迁就测试）。

## 运行

前置：先在仓库根用 JDK 17 将当前 Starter 安装到本地 Maven 仓库（版本保持 `0.1.0-SNAPSHOT`）：

```bash
JAVA_HOME=$(/usr/libexec/java_home -v 17.0.15) mvn -B clean install
```

> 本机同时做多工单隔离时，可为上述命令及下面的样例命令追加 `-Dmaven.repo.local=<独立本地仓库目录>`，避免与主工作树或其他执行的同版本 SNAPSHOT 制品互相覆盖。

1. 默认组合：Java 17.0.15 + Spring Boot 3.0.13（MySQL 8.0.45 与 PostgreSQL 15.20 全量 8 个容器用例）：

```bash
JAVA_HOME=$(/usr/libexec/java_home -v 17.0.15) mvn -B -f examples/kotlin-demo/pom.xml test \
  -Ddeferx.repo.root="$(pwd)"
```

2. 兼容矩阵其余三格（同一份 Kotlin 源码，复用 JDK 17 编译的 Starter JAR，由样例 BOM 切换 Boot 版本）：

```bash
# Java 17.0.15 + Spring Boot 3.5.16
JAVA_HOME=$(/usr/libexec/java_home -v 17.0.15) mvn -B -f examples/kotlin-demo/pom.xml test \
  -Dspring-boot.version=3.5.16 -Ddeferx.repo.root="$(pwd)"

# Java 21.0.11 + Spring Boot 3.0.13
JAVA_HOME=$(/usr/libexec/java_home -v 21.0.11) mvn -B -f examples/kotlin-demo/pom.xml test \
  -Ddeferx.repo.root="$(pwd)"

# Java 21.0.11 + Spring Boot 3.5.16
JAVA_HOME=$(/usr/libexec/java_home -v 21.0.11) mvn -B -f examples/kotlin-demo/pom.xml test \
  -Dspring-boot.version=3.5.16 -Ddeferx.repo.root="$(pwd)"
```

只跑单个切片/数据库可加 `-Dtest='MySql80KotlinDemoContainerTest#orderCommitDeliversExactKotlinEventPayload'` 或 `-Dtest='Postgres15KotlinDemoContainerTest'` 等 Surefire 选择器。

## 实测结果（本次 0.1.0-RC1 发布准备）

| JDK（`java.version`） | Spring Boot（启动日志） | MySQL 8.0.45 | PostgreSQL 15.20 | 用例合计 |
| :--- | :--- | :--- | :--- | :--- |
| Temurin 17.0.15 | 3.0.13 | 4/4 通过 | 4/4 通过 | 8 通过，0 失败/0 错误/0 跳过 |
| Temurin 17.0.15 | 3.5.16 | 4/4 通过 | 4/4 通过 | 8 通过，0 失败/0 错误/0 跳过 |
| Temurin 21.0.11 | 3.0.13 | 4/4 通过 | 4/4 通过 | 8 通过，0 失败/0 错误/0 跳过 |
| Temurin 21.0.11 | 3.5.16 | 4/4 通过 | 4/4 通过 | 8 通过，0 失败/0 错误/0 跳过 |

原始 Maven 日志、Surefire XML、逐切片红/绿记录、JDK 版本与字节码/注解核验保存在工单 #29 的本地证据目录（按仓库约定不入仓全量日志）；模块/Starter 依赖树与发布附件检查由根构建负责，不在本样例 POM 中传播任何 Kotlin 依赖。
