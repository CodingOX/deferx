package io.github.codingox.deferx.demo.kotlin

import com.zaxxer.hikari.HikariConfig
import com.zaxxer.hikari.HikariDataSource
import io.github.codingox.deferx.ActiveTaskStatus
import io.github.codingox.deferx.DeferXScheduler
import io.github.codingox.deferx.ScheduleResult
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.fail
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import org.junit.jupiter.api.Timeout
import org.springframework.aop.support.AopUtils
import org.springframework.beans.factory.support.BeanDefinitionRegistry
import org.springframework.beans.factory.support.RootBeanDefinition
import org.springframework.boot.SpringApplication
import org.springframework.boot.WebApplicationType
import org.springframework.context.ApplicationContextInitializer
import org.springframework.context.ConfigurableApplicationContext
import org.springframework.core.env.SystemEnvironmentPropertySource
import org.springframework.core.io.FileSystemResource
import org.springframework.core.io.support.EncodedResource
import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.jdbc.datasource.DataSourceTransactionManager
import org.springframework.jdbc.datasource.DriverManagerDataSource
import org.springframework.jdbc.datasource.init.ScriptUtils
import org.springframework.transaction.PlatformTransactionManager
import org.testcontainers.containers.JdbcDatabaseContainer
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.nio.file.Path
import java.time.Instant
import java.time.LocalDateTime
import java.time.OffsetDateTime
import java.time.ZoneOffset
import java.time.format.DateTimeFormatter
import java.util.UUID
import java.util.function.BooleanSupplier
import java.util.function.Supplier
import javax.sql.DataSource

/**
 * Kotlin 接入示范的 L2 容器验收基类。
 *
 * <p>经真实 @SpringBootApplication 自动装配、真实 Starter Worker 与真实 MySQL 8.0.45 / PostgreSQL 15.20
 * 观测公开行为；DDL 直接加载仓库 docs/sql 权威脚本，不复制方言副本。所有数据库断言都走与业务事务独立的连接。</p>
 *
 * <p>测试自持边界：</p>
 * <ul>
 *   <li>测试上下文在 refresh 前把当次 Testcontainers 的 URL/账号/驱动直接注入显式 HikariDataSource Bean，
 *       由 Spring 负责关闭；不再通过 Boot 的 {@code spring.datasource.*} 绑定决定应用连向何处，
 *       因此外部 {@code SPRING_DATASOURCE_HIKARI_JDBC_URL} 等覆盖输入无法改写测试地址。</li>
 *   <li>有投递的切片先只启动 {@code deferx.worker.enabled=false} 的生产者上下文完成调度/活跃快照/去重等断言
 *       （Worker 未启动，不存在领取竞态），关闭生产者后再以独立 {@code deferx.worker.enabled=true} 消费者上下文
 *       真实领取并投递；两阶段只使用公开 Starter 配置与公开 API。</li>
 * </ul>
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Timeout(180)
abstract class AbstractKotlinDemoContainerTest {

    protected abstract val container: JdbcDatabaseContainer<*>

    protected abstract val isMySql: Boolean

    protected abstract val label: String

    protected abstract val ddlRelativePath: String

    private fun resolveDdlPath(): Path {
        val configuredRoot = System.getProperty("deferx.repo.root")
        if (!configuredRoot.isNullOrBlank()) {
            val candidate = Path.of(configuredRoot).toAbsolutePath().normalize().resolve(ddlRelativePath)
            if (Files.isRegularFile(candidate)) {
                return candidate
            }
            throw IllegalStateException("未在 deferx.repo.root 下找到权威 DDL: $candidate")
        }
        var current: Path? = Path.of("").toAbsolutePath().normalize()
        while (current != null) {
            val candidate = current.resolve(ddlRelativePath)
            if (Files.isRegularFile(candidate)) {
                return candidate
            }
            current = current.parent
        }
        throw IllegalStateException("未找到权威 DDL: $ddlRelativePath")
    }

    /** 由具体容器子类在容器启动后调用：直接执行权威 DDL，并只创建本示范所需的两张业务小表。 */
    protected fun initializeSchema() {
        val ddl = EncodedResource(FileSystemResource(resolveDdlPath()), StandardCharsets.UTF_8)
        newIsolatedDataSource().connection.use { conn ->
            ScriptUtils.executeSqlScript(conn, ddl)
            conn.createStatement().use { stmt ->
                stmt.execute(
                    """
                    CREATE TABLE demo_kotlin_orders (
                        order_no VARCHAR(64) NOT NULL PRIMARY KEY,
                        amount_in_cents BIGINT NOT NULL,
                        status VARCHAR(32) NOT NULL
                    )
                    """.trimIndent()
                )
                stmt.execute(
                    """
                    CREATE TABLE demo_kotlin_order_audit (
                        order_no VARCHAR(64) NOT NULL,
                        note VARCHAR(255) NOT NULL
                    )
                    """.trimIndent()
                )
            }
        }
    }

    /** 测试断言/DDL 使用的独立直连数据源：只指向当次 Testcontainers 临时随机端口。 */
    protected fun newIsolatedDataSource(): DriverManagerDataSource {
        val ds = DriverManagerDataSource(container.jdbcUrl, container.username, container.password)
        ds.setDriverClassName(container.driverClassName)
        return ds
    }

    /**
     * 直接由当次 Testcontainers 的容器参数构造显式 Hikari 池，不读取任何 Boot 数据源属性或环境变量。
     * 驱动类与 URL 均来自同一个 [container]（MySQL Connector/J 或 PostgreSQL JDBC 由具体子类决定）。
     */
    private fun newContainerBoundPool(role: String): HikariDataSource {
        val normalizedLabel = label.lowercase().replace(Regex("[^a-z0-9]+"), "-").trim('-')
        val config = HikariConfig()
        config.poolName = "deferx-kotlin-demo-$normalizedLabel-$role-${UUID.randomUUID().toString().take(8)}"
        config.jdbcUrl = container.jdbcUrl
        config.driverClassName = container.driverClassName
        config.username = container.username
        config.password = container.password
        config.maximumPoolSize = 4
        config.minimumIdle = 1
        config.connectionTimeout = 10_000
        return HikariDataSource(config)
    }

    /**
     * 启动真实 @SpringBootApplication 上下文。
     *
     * @param workerEnabled 仅通过公开配置 `deferx.worker.enabled` 控制 Worker：false 为只调度不领取的生产者上下文，
     *                      true 为真正启动 Worker 的消费者上下文
     * @param hostileEnvironment 可选的“模拟外部环境”属性源，仅回归用例使用，用来证明 Boot 的松散属性覆盖无效
     */
    protected fun startDemoApp(
        workerEnabled: Boolean,
        hostileEnvironment: Map<String, String> = emptyMap(),
    ): ConfigurableApplicationContext {
        val role = if (workerEnabled) "worker" else "producer"
        val app = SpringApplication(KotlinDemoApplication::class.java)
        app.webApplicationType = WebApplicationType.NONE
        app.addInitializers(ApplicationContextInitializer<ConfigurableApplicationContext> { ctx ->
            // 在容器 refresh 前注册显式测试 Bean：Supplier 返回直连当次容器的 HikariDataSource，
            // Spring 在上下文关闭时调用其 close() 关闭连接池。Boot 的 DataSourceAutoConfiguration 因已存在该 Bean 而退避。
            val dataSourceDefinition = RootBeanDefinition(
                HikariDataSource::class.java,
                Supplier { newContainerBoundPool(role) },
            )
            dataSourceDefinition.destroyMethodName = "close"
            (ctx.beanFactory as BeanDefinitionRegistry)
                .registerBeanDefinition(TEST_DATA_SOURCE_BEAN_NAME, dataSourceDefinition)
            if (hostileEnvironment.isNotEmpty()) {
                // 与主代理 HikariBindingProbe 相同：模拟 OS 环境变量源，Boot 2.x 风格宽松绑定可发现
                // SPRING_DATASOURCE_HIKARI_JDBC_URL；显式测试 DataSource 不应理会该输入。
                ctx.environment.propertySources.addLast(
                    SystemEnvironmentPropertySource("simulatedExternalEnvironment", hostileEnvironment)
                )
            }
        })
        // 不再传任何 --spring.datasource.* Boot 绑定参数，应用地址完全由上面的显式测试 DataSource 决定。
        val ctx = app.run(
            "--deferx.worker.enabled=$workerEnabled",
            "--deferx.worker.concurrency=2",
            "--deferx.worker.scan-interval=120ms",
            "--deferx.worker.recovery-interval=250ms",
            "--deferx.worker.shutdown-timeout=5s",
            "--deferx.execution.lease-duration=10s",
            "--deferx.execution.renew-interval=2s",
            "--deferx.execution.max-duration=30s",
            "--deferx.cleanup.enabled=false",
        )
        try {
            assertContextBoundToTestContainer(ctx)
            return ctx
        } catch (failure: Throwable) {
            ctx.close()
            throw failure
        }
    }

    /** 每个上下文启动后都核对：应用池、JdbcTemplate 与事务管理器绑定到同一当次 Testcontainers 数据源。 */
    protected fun assertContextBoundToTestContainer(ctx: ConfigurableApplicationContext): HikariDataSource {
        val appDataSource = ctx.getBean(DataSource::class.java)
        assertThat(appDataSource)
            .`as`("应用 DataSource 必须是测试直接注册的显式 Hikari 池")
            .isInstanceOf(HikariDataSource::class.java)
        val hikari = appDataSource as HikariDataSource
        assertThat(hikari.isClosed).isFalse()
        assertThat(hikari.jdbcUrl).`as`("应用池配置 JDBC URL 必须等于当次 Testcontainers").isEqualTo(container.jdbcUrl)
        assertThat(hikari.driverClassName).`as`("应用池驱动必须等于容器匹配驱动").isEqualTo(container.driverClassName)
        assertThat(hikari.username).`as`("应用池账号必须等于容器账号").isEqualTo(container.username)
        hikari.connection.use { connection ->
            assertThat(connection.metaData.url)
                .`as`("应用池真实连接的 DatabaseMetaData.url 必须等于当次 Testcontainers")
                .isEqualTo(container.jdbcUrl)
        }
        val jdbcTemplate = ctx.getBean(JdbcTemplate::class.java)
        assertThat(jdbcTemplate.dataSource).`as`("JdbcTemplate 必须使用同一个显式测试池").isSameAs(hikari)
        val txManager = ctx.getBean(PlatformTransactionManager::class.java)
        assertThat(txManager)
            .`as`("本地事务管理器应为绑定显式测试池的 DataSourceTransactionManager")
            .isInstanceOf(DataSourceTransactionManager::class.java)
        assertThat((txManager as DataSourceTransactionManager).dataSource)
            .`as`("事务管理器必须与 Starter/JdbcTemplate 使用同一个显式测试池")
            .isSameAs(hikari)
        return hikari
    }

    /** 每个用例独占一个临时容器；执行前显式清理三张无外键表，保证绝对任务行数断言互不污染。 */
    @BeforeEach
    fun cleanTables() {
        newIsolatedDataSource().connection.use { conn ->
            conn.createStatement().use { stmt ->
                stmt.execute("DELETE FROM demo_kotlin_order_audit")
                stmt.execute("DELETE FROM demo_kotlin_orders")
                stmt.execute("DELETE FROM deferx_task")
            }
        }
    }

    @Test
    @Timeout(90)
    fun orderCommitDeliversExactKotlinEventPayload() {
        val expiresAt = dbNow().plusMillis(300)
        val event = OrderTimeoutEvent(
            orderNo = "KT-ORDER-S1-COMMIT",
            amountInCents = 129950L,
            currency = "CNY",
            channel = OrderChannel.APP,
            occurredAt = Instant.parse("2026-12-26T08:15:30.123456789Z"),
            expiresAt = expiresAt,
            lines = listOf(
                OrderLine("SKU-BOOK-001", 2, 29995L),
                OrderLine("SKU-PEN-007", 1, 69960L),
            ),
            shippingAddress = ShippingAddress("Zhejiang", "Hangzhou", "310000"),
            tags = listOf("vip", "presale", "跨境"),
            customerNote = null,
        )

        // 阶段 A：只启动 Worker 禁用的真实生产者上下文，完成全部调度、活跃快照与事务断言。
        val taskId = startDemoApp(workerEnabled = false).use { producer ->
            val service = producer.getBean(OrderTimeoutService::class.java)
            val listener = producer.getBean(OrderTimeoutListener::class.java)
            val scheduler = producer.getBean(DeferXScheduler::class.java)

            assertThat(AopUtils.isAopProxy(service))
                .`as`("Kotlin open class/open 方法的 @Transactional 公共服务必须经过 Spring AOP 代理")
                .isTrue()

            val result = service.placeOrder(event, "kotlin-order-s1")
            assertThat(result).isInstanceOf(ScheduleResult.Created::class.java)
            val createdTaskId = (result as ScheduleResult.Created).taskId()

            // 业务行与任务行同事务提交，且在调用返回后立即可通过公开调度入口按 @DeferXKey 查到同一任务
            assertThat(countOrders(event.orderNo)).isEqualTo(1)
            assertThat(countTasksByBusinessKey(event.orderNo)).isEqualTo(1)
            val snapshot = scheduler.find(OrderTimeoutEvent::class.java, event.orderNo)
            assertThat(snapshot).isPresent()
            assertThat(snapshot.get().taskId()).isEqualTo(createdTaskId)
            assertThat(snapshot.get().remark()).contains("kotlin-order-s1")
            assertThat(snapshot.get().status()).isEqualTo(ActiveTaskStatus.PENDING)
            assertThat(snapshot.get().attempts()).isZero()

            // 显式 gate 反证：生产者 Worker 被公开配置禁用，即使数据库时间越过原计划时刻并跨多个扫描周期，
            // 任务仍保持 PENDING 且生产者监听器零投递；不存在 1.2~1.8s 抢跑窗口。
            awaitDbNowAfter(expiresAt.plusMillis(650), 10_000, "等待越过原计划时间及多个扫描周期（生产者 Worker 已禁用）")
            val stillPending = scheduler.find(createdTaskId)
            assertThat(stillPending).isPresent()
            assertThat(stillPending.get().status()).isEqualTo(ActiveTaskStatus.PENDING)
            assertThat(stillPending.get().attempts()).isZero()
            assertThat(listener.observedOrderTimeouts()).isEmpty()
            assertThat(countOrders(event.orderNo)).isEqualTo(1)
            assertThat(countTasksByBusinessKey(event.orderNo)).isEqualTo(1)
            createdTaskId
        }

        // 阶段 B：关闭生产者后，以独立 Worker 启用的真实消费者上下文从同一容器领取并投递。
        startDemoApp(workerEnabled = true).use { consumer ->
            val listener = consumer.getBean(OrderTimeoutListener::class.java)
            val scheduler = consumer.getBean(DeferXScheduler::class.java)
            awaitUntil(
                { listener.observedOrderTimeouts().any { it.event.orderNo == event.orderNo } },
                20_000,
                "等待真实 @DeferXListener 收到订单超时事件",
            )
            val observed = listener.observedOrderTimeouts().single { it.event.orderNo == event.orderNo }

            // 完整载荷逐字段精确相等：Long 金额（分）、嵌套行、中文、枚举、纳秒 Instant 与 null 字段都不能失真
            assertThat(observed.event).isEqualTo(event)
            assertThat(observed.event.lines).containsExactlyElementsOf(event.lines)
            assertThat(observed.event.shippingAddress).isEqualTo(event.shippingAddress)
            assertThat(observed.event.occurredAt).isEqualTo(Instant.parse("2026-12-26T08:15:30.123456789Z"))
            assertThat(observed.event.customerNote).isNull()
            assertThat(observed.executionId).isEqualTo(taskId)
            assertThat(observed.attempt).isEqualTo(1)
            assertThat(observed.maxAttempts).isEqualTo(3)
            awaitUntil({ scheduler.find(taskId).isEmpty }, 10_000, "等待任务成功完成进入终态")
            assertThat(listener.observedOrderTimeouts().count { it.event.orderNo == event.orderNo }).isEqualTo(1)
            assertThat(countTasksByBusinessKey(event.orderNo)).isEqualTo(1)

            println("[$label 切片1] 提交路径：Worker禁用生产者完成活跃态断言（越过到期仍PENDING/零投递），Worker启用消费者精确重建完整载荷 通过 taskId=$taskId orderNo=${event.orderNo}")
        }
    }

    @Test
    @Timeout(90)
    fun orderRollbackLeavesNoOrderTaskOrDelivery() {
        // 回滚用例保持真实 Worker 全程启用：任务被回滚不存在，越过原计划时刻后必须零投递。
        startDemoApp(workerEnabled = true).use { ctx ->
            val service = ctx.getBean(OrderTimeoutService::class.java)
            val listener = ctx.getBean(OrderTimeoutListener::class.java)
            val scheduler = ctx.getBean(DeferXScheduler::class.java)
            assertThat(AopUtils.isAopProxy(service)).isTrue()

            val orderNo = "KT-ORDER-S2-ROLLBACK"
            val expiresAt = dbNow().plusMillis(400)
            val event = OrderTimeoutEvent(
                orderNo = orderNo,
                amountInCents = 8800L,
                currency = "CNY",
                channel = OrderChannel.WEB,
                occurredAt = Instant.parse("2026-12-26T09:00:00.987654321Z"),
                expiresAt = expiresAt,
                lines = listOf(OrderLine("SKU-ROLLBACK-001", 3, 2900L)),
                shippingAddress = ShippingAddress("Shanghai", "Shanghai", "200000"),
                tags = listOf("rollback-case"),
                customerNote = "回滚后不应有任何投递",
            )

            // 真实事务代理：业务行已写入、调度已返回 Created(taskId)，随后业务异常触发整体回滚
            var rejected: OrderPlacementRejectedException? = null
            try {
                service.placeOrderThenFail(event, "kotlin-order-s2", "simulated-business-rejection")
            } catch (ex: OrderPlacementRejectedException) {
                rejected = ex
            }
            assertThat(rejected).`as`("应观察到业务拒绝异常").isNotNull()
            val creation = rejected!!.scheduledResult
            assertThat(creation).isInstanceOf(ScheduleResult.Created::class.java)
            val rolledBackTaskId = (creation as ScheduleResult.Created).taskId()
            assertThat(rejected.message).contains("simulated-business-rejection")

            // 与业务事务独立的连接验证：订单行、任务行、按 taskId 与按业务键查询均不存在
            assertThat(countOrders(orderNo)).isZero()
            assertThat(countTasksByBusinessKey(orderNo)).isZero()
            assertThat(countTasks()).isZero()
            assertThat(scheduler.find(rolledBackTaskId)).isEmpty
            assertThat(scheduler.find(OrderTimeoutEvent::class.java, orderNo)).isEmpty

            // 越过原计划时间并跨过多个扫描周期：已回滚任务绝不能触发监听器
            awaitDbNowAfter(expiresAt.plusMillis(900), 20_000, "等待越过已回滚任务的计划时间及多个扫描周期")
            assertThat(listener.observedOrderTimeouts().filter { it.event.orderNo == orderNo }).isEmpty()
            assertThat(countOrders(orderNo)).isZero()
            assertThat(countTasks()).isZero()

            println("[$label 切片2] 回滚路径：Created taskId=$rolledBackTaskId 随后整体回滚，越过原计划时刻后业务行/任务行/投递均为 0 通过")
        }
    }

    @Test
    @Timeout(90)
    fun duplicateActiveOrderReturnsAlreadyExistsAndKeepsOriginalPayloadAndOuterTransaction() {
        val orderNo = "KT-ORDER-S3-DUPLICATE"
        val expiresAt = dbNow().plusMillis(300)
        val originalEvent = OrderTimeoutEvent(
            orderNo = orderNo,
            amountInCents = 129950L,
            currency = "CNY",
            channel = OrderChannel.APP,
            occurredAt = Instant.parse("2026-12-26T10:10:10.111222333Z"),
            expiresAt = expiresAt,
            lines = listOf(
                OrderLine("SKU-ORIGINAL-001", 2, 29995L),
                OrderLine("SKU-ORIGINAL-002", 1, 69960L),
            ),
            shippingAddress = ShippingAddress("Jiangsu", "Nanjing", "210000"),
            tags = listOf("original", "vip"),
            customerNote = "original-payload-must-win",
        )
        val competingEvent = originalEvent.copy(
            amountInCents = 9900L,
            channel = OrderChannel.CALL_CENTER,
            tags = listOf("competing"),
            customerNote = "must-not-overwrite",
        )

        // 阶段 A：Worker 禁用的生产者上下文内完成全部活跃去重、原载荷快照与外层事务审计断言。
        val originalTaskId = startDemoApp(workerEnabled = false).use { producer ->
            val service = producer.getBean(OrderTimeoutService::class.java)
            val listener = producer.getBean(OrderTimeoutListener::class.java)
            val scheduler = producer.getBean(DeferXScheduler::class.java)
            assertThat(AopUtils.isAopProxy(service)).isTrue()

            val first = service.recordReminderAttempt(originalEvent, "kotlin-order-s3-original", "first-request")
            assertThat(first).isInstanceOf(ScheduleResult.Created::class.java)
            val createdTaskId = (first as ScheduleResult.Created).taskId()

            // 相同 @DeferXKey 的第二次提交使用不同载荷/备注：必须返回 AlreadyExists，且外层事务继续写入审计并提交
            val second = service.recordReminderAttempt(competingEvent, "kotlin-order-s3-duplicate", "duplicate-observed")
            assertThat(second).isInstanceOf(ScheduleResult.AlreadyExists::class.java)
            assertThat(auditNotes(orderNo)).containsExactlyInAnyOrder("first-request", "duplicate-observed")
            assertThat(countTasksByBusinessKey(orderNo)).isEqualTo(1)

            // @field:DeferXKey 被 Starter 正确提取：按 data class 类型+业务键查到原任务且备注仍为第一次的
            val snapshot = scheduler.find(OrderTimeoutEvent::class.java, orderNo)
            assertThat(snapshot).isPresent()
            assertThat(snapshot.get().taskId()).isEqualTo(createdTaskId)
            assertThat(snapshot.get().status()).isEqualTo(ActiveTaskStatus.PENDING)
            assertThat(snapshot.get().remark()).contains("kotlin-order-s3-original")
            assertThat(listener.observedOrderTimeouts()).isEmpty()
            createdTaskId
        }

        // 阶段 B：独立 Worker 启用消费者上下文从同一容器领取并投递原始任务。
        startDemoApp(workerEnabled = true).use { consumer ->
            val listener = consumer.getBean(OrderTimeoutListener::class.java)
            val scheduler = consumer.getBean(DeferXScheduler::class.java)

            awaitUntil(
                { listener.observedOrderTimeouts().any { it.event.orderNo == orderNo } },
                20_000,
                "等待原始订单超时任务被真实监听器消费",
            )
            val observed = listener.observedOrderTimeouts().single { it.event.orderNo == orderNo }
            assertThat(observed.event).isEqualTo(originalEvent)
            assertThat(observed.event).isNotEqualTo(competingEvent)
            assertThat(observed.event.amountInCents).isEqualTo(129950L)
            assertThat(observed.event.customerNote).isEqualTo("original-payload-must-win")
            assertThat(observed.executionId).isEqualTo(originalTaskId)

            awaitUntil({ scheduler.find(originalTaskId).isEmpty }, 10_000, "等待原始任务完成进入终态")
            assertThat(listener.observedOrderTimeouts().count { it.event.orderNo == orderNo }).isEqualTo(1)
            assertThat(countTasksByBusinessKey(orderNo)).isEqualTo(1)
            assertThat(countTasks()).isEqualTo(1)

            println("[$label 切片3] Worker禁用生产者完成活跃去重/键提取/原载荷快照/外层审计提交，Worker启用消费者仅投递一次原载荷 通过 originalTaskId=$originalTaskId")
        }
    }

    @Test
    @Timeout(90)
    fun uuidKeyedInventoryEventIsExtractedDedupedAndDeliveredExactly() {
        val reservationId = UUID.fromString("0f8fad5b-d9cb-469f-a165-70867728950e")
        val otherId = UUID.fromString("9a7b6c5d-4e3f-4a2b-8c1d-0e9f8a7b6c5d")
        val releaseAt = dbNow().plusMillis(300)
        val event = InventoryReleaseEvent(
            reservationId = reservationId,
            sku = "SKU-UUID-900",
            quantity = 7,
            releaseAt = releaseAt,
            warehouseCodes = listOf("WH-HZ-01", "WH-SH-02"),
            reason = null,
        )
        val competing = event.copy(quantity = 99, warehouseCodes = listOf("WH-BAD"), reason = "must-not-win")
        val otherEvent = event.copy(
            reservationId = otherId,
            sku = "SKU-UUID-901",
            quantity = 1,
            reason = "second-reservation",
        )

        // 阶段 A：Worker 禁用的生产者上下文内完成 UUID 键提取、活跃去重与不同 UUID 键独立创建的全部断言。
        val (taskId, otherTaskId) = startDemoApp(workerEnabled = false).use { producer ->
            val service = producer.getBean(InventoryReleaseService::class.java)
            val listener = producer.getBean(InventoryReleaseListener::class.java)
            val scheduler = producer.getBean(DeferXScheduler::class.java)
            assertThat(AopUtils.isAopProxy(service)).isTrue()

            val first = service.requestRelease(event, "kotlin-inventory-s4")
            assertThat(first).isInstanceOf(ScheduleResult.Created::class.java)
            val createdTaskId = (first as ScheduleResult.Created).taskId()

            // 同一 UUID 键、不同载荷/备注的后继提交 → AlreadyExists，原任务与载荷不得被覆盖
            val duplicate = service.requestRelease(competing, "kotlin-inventory-s4-duplicate")
            assertThat(duplicate).isInstanceOf(ScheduleResult.AlreadyExists::class.java)

            // 键提取：按事件类 + UUID 可查到原任务；持久化 business_key 为规范小写 UUID 文本
            val snapshot = scheduler.find(InventoryReleaseEvent::class.java, reservationId)
            assertThat(snapshot).isPresent()
            assertThat(snapshot.get().taskId()).isEqualTo(createdTaskId)
            assertThat(snapshot.get().status()).isEqualTo(ActiveTaskStatus.PENDING)
            assertThat(snapshot.get().remark()).contains("kotlin-inventory-s4")
            assertThat(persistedBusinessKey(createdTaskId)).isEqualTo("0f8fad5b-d9cb-469f-a165-70867728950e")
            assertThat(countTasksByBusinessKey(reservationId.toString())).isEqualTo(1)

            // 不同 UUID 业务键在第一个任务仍活跃时先后独立创建（不是并发压力测试，也不依赖两者同时被 Worker 领取）
            val other = service.requestRelease(otherEvent, "kotlin-inventory-s4-other")
            assertThat(other).isInstanceOf(ScheduleResult.Created::class.java)
            val createdOtherTaskId = (other as ScheduleResult.Created).taskId()
            assertThat(createdOtherTaskId).isNotEqualTo(createdTaskId)
            assertThat(persistedBusinessKey(createdOtherTaskId)).isEqualTo("9a7b6c5d-4e3f-4a2b-8c1d-0e9f8a7b6c5d")
            assertThat(scheduler.find(createdOtherTaskId)).isPresent()
            assertThat(scheduler.find(createdTaskId)).isPresent()
            assertThat(countTasks()).isEqualTo(2)
            assertThat(listener.observedInventoryReleases()).isEmpty()
            Pair(createdTaskId, createdOtherTaskId)
        }

        // 阶段 B：独立 Worker 启用消费者上下文真实领取并投递两条不同 UUID 键的库存释放事件。
        startDemoApp(workerEnabled = true).use { consumer ->
            val listener = consumer.getBean(InventoryReleaseListener::class.java)
            val scheduler = consumer.getBean(DeferXScheduler::class.java)

            awaitUntil(
                {
                    val ids = listener.observedInventoryReleases().map { it.event.reservationId }
                    ids.containsAll(listOf(reservationId, otherId))
                },
                20_000,
                "等待两条 UUID 键库存释放事件均被真实监听器收到",
            )
            val observedFirst = listener.observedInventoryReleases().single { it.event.reservationId == reservationId }
            val observedOther = listener.observedInventoryReleases().single { it.event.reservationId == otherId }
            assertThat(observedFirst.event).isEqualTo(event)
            assertThat(observedFirst.event).isNotEqualTo(competing)
            assertThat(observedFirst.event.quantity).isEqualTo(7)
            assertThat(observedFirst.executionId).isEqualTo(taskId)
            assertThat(observedFirst.attempt).isEqualTo(1)
            assertThat(observedFirst.maxAttempts).isEqualTo(2)
            assertThat(observedOther.event).isEqualTo(otherEvent)
            assertThat(observedOther.event.reason).isEqualTo("second-reservation")
            assertThat(observedOther.executionId).isEqualTo(otherTaskId)

            awaitUntil(
                { scheduler.find(taskId).isEmpty && scheduler.find(otherTaskId).isEmpty },
                10_000,
                "等待两条库存释放任务成功完成进入终态",
            )
            assertThat(listener.observedInventoryReleases().count { it.event.reservationId == reservationId }).isEqualTo(1)
            assertThat(listener.observedInventoryReleases().count { it.event.reservationId == otherId }).isEqualTo(1)
            assertThat(countTasks()).isEqualTo(2)

            println("[$label 切片4] Worker禁用生产者完成 UUID 键提取/去重/不同 UUID 键独立创建，Worker启用消费者各精确投递一次 通过 taskId=$taskId otherTaskId=$otherTaskId")
        }
    }

    /**
     * 回归：模拟外部环境提供可被 Boot 宽松绑定的 Hikari 覆盖输入，但应用池必须仍直连当次 Testcontainers；
     * 并且业务事务写入与真实 Worker 投递都在同一容器内可见，证明错误输入被忽略且两阶段使用同一测试库。
     */
    @Test
    @Timeout(90)
    fun externalHikariBindingOverrideIsIgnoredAndTransactionsAndWorkerUseTestContainer() {
        val hostileJdbcUrl = "jdbc:inert-override:must-never-be-used"
        val hostileEnvironment = mapOf("SPRING_DATASOURCE_HIKARI_JDBC_URL" to hostileJdbcUrl)
        val orderNo = "KT-ORDER-S5-HOSTILE-OVERRIDE"
        val expiresAt = dbNow().plusMillis(300)
        val event = OrderTimeoutEvent(
            orderNo = orderNo,
            amountInCents = 259900L,
            currency = "CNY",
            channel = OrderChannel.WEB,
            occurredAt = Instant.parse("2026-12-26T12:34:56.123456789Z"),
            expiresAt = expiresAt,
            lines = listOf(OrderLine("SKU-ENV-001", 1, 259900L)),
            shippingAddress = ShippingAddress("Guangdong", "Shenzhen", "518000"),
            tags = listOf("external-override-ignored"),
            customerNote = "transaction-and-worker-stay-on-testcontainer",
        )

        var producerPool: HikariDataSource? = null
        val taskId = startDemoApp(workerEnabled = false, hostileEnvironment = hostileEnvironment).use { producer ->
            assertThat(producer.environment.getProperty("spring.datasource.hikari.jdbc-url"))
                .`as`("模拟外部环境确实提供了可被 Boot 宽松绑定的 Hikari 覆盖输入")
                .isEqualTo(hostileJdbcUrl)
            producerPool = producer.getBean(DataSource::class.java) as HikariDataSource
            val service = producer.getBean(OrderTimeoutService::class.java)
            assertThat(AopUtils.isAopProxy(service)).isTrue()
            val result = service.placeOrder(event, "kotlin-order-s5-hostile-override")
            assertThat(result).isInstanceOf(ScheduleResult.Created::class.java)
            val createdTaskId = (result as ScheduleResult.Created).taskId()

            // 独立直连容器的测试连接可见同事务写入的业务行与任务行，且公开 find 返回活跃任务
            assertThat(countOrders(orderNo)).isEqualTo(1)
            assertThat(countTasksByBusinessKey(orderNo)).isEqualTo(1)
            val scheduler = producer.getBean(DeferXScheduler::class.java)
            val active = scheduler.find(OrderTimeoutEvent::class.java, orderNo)
            assertThat(active).isPresent()
            assertThat(active.get().taskId()).isEqualTo(createdTaskId)
            assertThat(active.get().status()).isEqualTo(ActiveTaskStatus.PENDING)
            assertThat(producerPool!!.isClosed).isFalse()
            createdTaskId
        }
        assertThat(producerPool!!.isClosed).`as`("生产者上下文关闭后显式 Hikari 池应由 Spring destroyMethod 关闭").isTrue()

        var consumerPool: HikariDataSource? = null
        startDemoApp(workerEnabled = true, hostileEnvironment = hostileEnvironment).use { consumer ->
            assertThat(consumer.environment.getProperty("spring.datasource.hikari.jdbc-url"))
                .`as`("消费者上下文同样处于外部覆盖输入之下")
                .isEqualTo(hostileJdbcUrl)
            consumerPool = consumer.getBean(DataSource::class.java) as HikariDataSource
            val listener = consumer.getBean(OrderTimeoutListener::class.java)
            awaitUntil(
                { listener.observedOrderTimeouts().any { it.event.orderNo == orderNo } },
                20_000,
                "等待真实 Worker 从当次 Testcontainers 领取外部覆盖环境下的任务",
            )
            val observed = listener.observedOrderTimeouts().single { it.event.orderNo == orderNo }
            assertThat(observed.event).isEqualTo(event)
            assertThat(observed.executionId).isEqualTo(taskId)
            val scheduler = consumer.getBean(DeferXScheduler::class.java)
            awaitUntil({ scheduler.find(taskId).isEmpty }, 10_000, "等待任务成功完成进入终态")
            assertThat(listener.observedOrderTimeouts().count { it.event.orderNo == orderNo }).isEqualTo(1)
            assertThat(consumerPool!!.isClosed).isFalse()
            println("[$label 回归] 外部 SPRING_DATASOURCE_HIKARI_JDBC_URL=$hostileJdbcUrl 被忽略；事务写入与真实 Worker 均绑定当次容器 通过 taskId=$taskId")
        }
        assertThat(consumerPool!!.isClosed).`as`("消费者上下文关闭后显式 Hikari 池应由 Spring destroyMethod 关闭").isTrue()
    }

    protected fun persistedBusinessKey(taskId: UUID): String? {
        newIsolatedDataSource().connection.use { conn ->
            conn.prepareStatement("SELECT business_key FROM deferx_task WHERE id = ?").use { ps ->
                if (isMySql) {
                    val buffer = java.nio.ByteBuffer.allocate(16)
                    buffer.putLong(taskId.mostSignificantBits)
                    buffer.putLong(taskId.leastSignificantBits)
                    ps.setBytes(1, buffer.array())
                } else {
                    ps.setObject(1, taskId)
                }
                ps.executeQuery().use { rs ->
                    return if (rs.next()) rs.getString(1) else null
                }
            }
        }
    }

    protected fun dbNow(): Instant {
        newIsolatedDataSource().connection.use { conn ->
            conn.createStatement().use { stmt ->
                if (isMySql) {
                    stmt.executeQuery("SELECT DATE_FORMAT(UTC_TIMESTAMP(3), '%Y-%m-%dT%H:%i:%s.%f')").use { rs ->
                        rs.next()
                        return LocalDateTime.parse(rs.getString(1), MYSQL_READ_UTC)
                            .toInstant(ZoneOffset.UTC)
                    }
                }
                stmt.executeQuery("SELECT CURRENT_TIMESTAMP(3)").use { rs ->
                    rs.next()
                    return rs.getObject(1, OffsetDateTime::class.java).toInstant()
                }
            }
        }
    }

    protected fun countOrders(orderNo: String): Int =
        queryInt("SELECT COUNT(*) FROM demo_kotlin_orders WHERE order_no = ?", orderNo)

    protected fun countTasksByBusinessKey(businessKey: String): Int =
        queryInt("SELECT COUNT(*) FROM deferx_task WHERE business_key = ?", businessKey)

    protected fun countTasks(): Int {
        newIsolatedDataSource().connection.use { conn ->
            conn.createStatement().use { stmt ->
                stmt.executeQuery("SELECT COUNT(*) FROM deferx_task").use { rs ->
                    rs.next()
                    return rs.getInt(1)
                }
            }
        }
    }

    protected fun queryInt(sql: String, vararg params: String): Int {
        newIsolatedDataSource().connection.use { conn ->
            conn.prepareStatement(sql).use { ps ->
                params.forEachIndexed { index, value -> ps.setString(index + 1, value) }
                ps.executeQuery().use { rs ->
                    rs.next()
                    return rs.getInt(1)
                }
            }
        }
    }

    protected fun auditNotes(orderNo: String): List<String> {
        newIsolatedDataSource().connection.use { conn ->
            conn.prepareStatement("SELECT note FROM demo_kotlin_order_audit WHERE order_no = ?").use { ps ->
                ps.setString(1, orderNo)
                ps.executeQuery().use { rs ->
                    val notes = mutableListOf<String>()
                    while (rs.next()) {
                        notes.add(rs.getString(1))
                    }
                    return notes
                }
            }
        }
    }

    protected fun awaitUntil(condition: BooleanSupplier, timeoutMs: Long, description: String) {
        val deadline = System.nanoTime() + timeoutMs * 1_000_000L
        while (System.nanoTime() < deadline) {
            if (condition.asBoolean) {
                return
            }
            Thread.sleep(50L)
        }
        fail<Nothing>("等待超时 (${timeoutMs}ms): $description")
    }

    protected fun awaitDbNowAfter(instant: Instant, timeoutMs: Long, description: String) {
        awaitUntil({ dbNow().isAfter(instant) }, timeoutMs, description)
    }

    companion object {
        private const val TEST_DATA_SOURCE_BEAN_NAME = "dataSource"
        private val MYSQL_READ_UTC: DateTimeFormatter =
            DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSSSSS")
    }
}
