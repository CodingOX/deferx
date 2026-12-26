package io.github.codingox.deferx.demo.kotlin

import io.github.codingox.deferx.DeferXScheduler
import io.github.codingox.deferx.ScheduleResult
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.fail
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import org.junit.jupiter.api.Timeout
import org.springframework.aop.support.AopUtils
import org.springframework.boot.SpringApplication
import org.springframework.boot.WebApplicationType
import org.springframework.context.ConfigurableApplicationContext
import org.springframework.core.io.FileSystemResource
import org.springframework.core.io.support.EncodedResource
import org.springframework.jdbc.datasource.DriverManagerDataSource
import org.springframework.jdbc.datasource.init.ScriptUtils
import org.testcontainers.containers.JdbcDatabaseContainer
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.nio.file.Path
import java.sql.Connection
import java.sql.PreparedStatement
import java.sql.ResultSet
import java.sql.Statement
import java.time.Instant
import java.time.LocalDateTime
import java.time.OffsetDateTime
import java.time.ZoneOffset
import java.time.format.DateTimeFormatter
import java.util.UUID
import java.util.function.BooleanSupplier

/**
 * Kotlin 接入示范的 L2 容器验收基类。
 *
 * <p>经真实 @SpringBootApplication 自动装配、真实 Starter Worker 与真实 MySQL 8.0.45 / PostgreSQL 15.20
 * 观测公开行为；DDL 直接加载仓库 docs/sql 权威脚本，不复制方言副本。所有数据库断言都走与业务事务独立的连接。</p>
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

    protected fun newIsolatedDataSource(): DriverManagerDataSource {
        val ds = DriverManagerDataSource(container.jdbcUrl, container.username, container.password)
        ds.setDriverClassName(container.driverClassName)
        return ds
    }

    protected fun startDemoApp(): ConfigurableApplicationContext {
        val app = SpringApplication(KotlinDemoApplication::class.java)
        app.webApplicationType = WebApplicationType.NONE
        return app.run(
            "--spring.datasource.url=${container.jdbcUrl}",
            "--spring.datasource.username=${container.username}",
            "--spring.datasource.password=${container.password}",
            "--spring.datasource.driver-class-name=${container.driverClassName}",
            "--deferx.worker.enabled=true",
            "--deferx.worker.concurrency=2",
            "--deferx.worker.scan-interval=120ms",
            "--deferx.worker.recovery-interval=250ms",
            "--deferx.worker.shutdown-timeout=5s",
            "--deferx.execution.lease-duration=10s",
            "--deferx.execution.renew-interval=2s",
            "--deferx.execution.max-duration=30s",
            "--deferx.cleanup.enabled=false",
        )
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
        startDemoApp().use { ctx ->
            val service = ctx.getBean(OrderTimeoutService::class.java)
            val listener = ctx.getBean(OrderTimeoutListener::class.java)
            val scheduler = ctx.getBean(DeferXScheduler::class.java)

            assertThat(AopUtils.isAopProxy(service))
                .`as`("Kotlin open class/open 方法的 @Transactional 公共服务必须经过 Spring AOP 代理")
                .isTrue()

            val expiresAt = dbNow().plusMillis(1200)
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

            val result = service.placeOrder(event, "kotlin-order-s1")
            assertThat(result).isInstanceOf(ScheduleResult.Created::class.java)
            val taskId = (result as ScheduleResult.Created).taskId()

            // 业务行与任务行同事务提交，且在调用返回后立即可通过公开调度入口按 @DeferXKey 查到同一任务
            assertThat(countOrders(event.orderNo)).isEqualTo(1)
            assertThat(countTasksByBusinessKey(event.orderNo)).isEqualTo(1)
            val snapshot = scheduler.find(OrderTimeoutEvent::class.java, event.orderNo)
            assertThat(snapshot).isPresent()
            assertThat(snapshot.get().taskId()).isEqualTo(taskId)
            assertThat(snapshot.get().remark()).contains("kotlin-order-s1")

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

            println("[$label 切片1] 提交路径：Kotlin @Transactional 公共服务调度，监听器精确重建完整载荷 通过 taskId=$taskId orderNo=${event.orderNo}")
        }
    }

    @Test
    @Timeout(90)
    fun orderRollbackLeavesNoOrderTaskOrDelivery() {
        startDemoApp().use { ctx ->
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

            println("[$label 切片2] 回滚路径：Created taskId=$rolledBackTaskId 随后整体回滚，业务行/任务行/投递均为 0 通过")
        }
    }

    @Test
    @Timeout(90)
    fun duplicateActiveOrderReturnsAlreadyExistsAndKeepsOriginalPayloadAndOuterTransaction() {
        startDemoApp().use { ctx ->
            val service = ctx.getBean(OrderTimeoutService::class.java)
            val listener = ctx.getBean(OrderTimeoutListener::class.java)
            val scheduler = ctx.getBean(DeferXScheduler::class.java)
            assertThat(AopUtils.isAopProxy(service)).isTrue()

            val orderNo = "KT-ORDER-S3-DUPLICATE"
            val expiresAt = dbNow().plusMillis(1800)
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
            val first = service.recordReminderAttempt(originalEvent, "kotlin-order-s3-original", "first-request")
            assertThat(first).isInstanceOf(ScheduleResult.Created::class.java)
            val originalTaskId = (first as ScheduleResult.Created).taskId()

            // 相同 @DeferXKey 的第二次提交使用不同载荷/备注：必须返回 AlreadyExists，且外层事务继续写入审计并提交
            val competingEvent = originalEvent.copy(
                amountInCents = 9900L,
                channel = OrderChannel.CALL_CENTER,
                tags = listOf("competing"),
                customerNote = "must-not-overwrite",
            )
            val second = service.recordReminderAttempt(competingEvent, "kotlin-order-s3-duplicate", "duplicate-observed")
            assertThat(second).isInstanceOf(ScheduleResult.AlreadyExists::class.java)
            assertThat(auditNotes(orderNo)).containsExactlyInAnyOrder("first-request", "duplicate-observed")
            assertThat(countTasksByBusinessKey(orderNo)).isEqualTo(1)

            // @field:DeferXKey 被 Starter 正确提取：按 data class 类型+业务键查到原任务且备注仍为第一次的
            val snapshot = scheduler.find(OrderTimeoutEvent::class.java, orderNo)
            assertThat(snapshot).isPresent()
            assertThat(snapshot.get().taskId()).isEqualTo(originalTaskId)
            assertThat(snapshot.get().remark()).contains("kotlin-order-s3-original")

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

            println("[$label 切片3] 活跃去重/键提取：原 taskId=$originalTaskId 保留原载荷且仅投递一次，重复提交写入审计但外层事务仍提交 通过")
        }
    }

    @Test
    @Timeout(90)
    fun uuidKeyedInventoryEventIsExtractedDedupedAndDeliveredExactly() {
        startDemoApp().use { ctx ->
            val service = ctx.getBean(InventoryReleaseService::class.java)
            val listener = ctx.getBean(InventoryReleaseListener::class.java)
            val scheduler = ctx.getBean(DeferXScheduler::class.java)
            assertThat(AopUtils.isAopProxy(service)).isTrue()

            val reservationId = UUID.fromString("0f8fad5b-d9cb-469f-a165-70867728950e")
            val releaseAt = dbNow().plusMillis(1800)
            val event = InventoryReleaseEvent(
                reservationId = reservationId,
                sku = "SKU-UUID-900",
                quantity = 7,
                releaseAt = releaseAt,
                warehouseCodes = listOf("WH-HZ-01", "WH-SH-02"),
                reason = null,
            )
            val first = service.requestRelease(event, "kotlin-inventory-s4")
            assertThat(first).isInstanceOf(ScheduleResult.Created::class.java)
            val taskId = (first as ScheduleResult.Created).taskId()

            // 同一 UUID 键、不同载荷/备注的并发提交 → AlreadyExists，原任务与载荷不得被覆盖
            val competing = event.copy(quantity = 99, warehouseCodes = listOf("WH-BAD"), reason = "must-not-win")
            val duplicate = service.requestRelease(competing, "kotlin-inventory-s4-duplicate")
            assertThat(duplicate).isInstanceOf(ScheduleResult.AlreadyExists::class.java)

            // 键提取：按事件类 + UUID 可查到原任务；持久化 business_key 为规范小写 UUID 文本
            val snapshot = scheduler.find(InventoryReleaseEvent::class.java, reservationId)
            assertThat(snapshot).isPresent()
            assertThat(snapshot.get().taskId()).isEqualTo(taskId)
            assertThat(snapshot.get().remark()).contains("kotlin-inventory-s4")
            assertThat(persistedBusinessKey(taskId)).isEqualTo("0f8fad5b-d9cb-469f-a165-70867728950e")
            assertThat(countTasksByBusinessKey(reservationId.toString())).isEqualTo(1)

            // 不同 UUID 业务键可并发存在并各自投递
            val otherId = UUID.fromString("9a7b6c5d-4e3f-4a2b-8c1d-0e9f8a7b6c5d")
            val otherEvent = event.copy(
                reservationId = otherId,
                sku = "SKU-UUID-901",
                quantity = 1,
                reason = "second-reservation",
            )
            val other = service.requestRelease(otherEvent, "kotlin-inventory-s4-other")
            assertThat(other).isInstanceOf(ScheduleResult.Created::class.java)
            val otherTaskId = (other as ScheduleResult.Created).taskId()
            assertThat(otherTaskId).isNotEqualTo(taskId)
            assertThat(persistedBusinessKey(otherTaskId)).isEqualTo("9a7b6c5d-4e3f-4a2b-8c1d-0e9f8a7b6c5d")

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

            println("[$label 切片4] UUID 键 data class：taskId=$taskId 键提取/去重/原载荷精确投递，另一 UUID 键 taskId=$otherTaskId 独立投递 通过")
        }
    }

    protected fun persistedBusinessKey(taskId: java.util.UUID): String? {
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
        private val MYSQL_READ_UTC: DateTimeFormatter =
            DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSSSSS")
    }
}
