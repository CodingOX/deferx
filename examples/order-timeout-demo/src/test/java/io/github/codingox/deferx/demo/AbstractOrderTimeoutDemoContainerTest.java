package io.github.codingox.deferx.demo;

import com.github.dockerjava.api.command.InspectImageResponse;
import io.github.codingox.deferx.CancelResult;
import io.github.codingox.deferx.DeferXScheduler;
import io.github.codingox.deferx.NonRetryableDeferXException;
import io.github.codingox.deferx.RescheduleResult;
import io.github.codingox.deferx.ScheduleResult;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.TestMethodOrder;
import org.junit.jupiter.api.Timeout;
import org.springframework.aop.support.AopUtils;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.SpringBootVersion;
import org.springframework.boot.WebApplicationType;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.core.io.FileSystemResource;
import org.springframework.core.io.support.EncodedResource;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.jdbc.datasource.init.ScriptUtils;
import org.testcontainers.containers.JdbcDatabaseContainer;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.Locale;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.fail;

/**
 * 订单超时关单示范工程 L2 容器验收基类。
 *
 * <p>直接通过 {@code -Ddeferx.repo.root} 加载仓库权威 DDL，不复制方言副本；
 * 通过真实 {@code @SpringBootApplication} 自动装配验证 7 个端到端场景。</p>
 *
 * @author CodingOX
 * @since 2026-12-25
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
@Timeout(180)
abstract class AbstractOrderTimeoutDemoContainerTest {

    private static final String REPO_ROOT_PROPERTY = "deferx.repo.root";
    private static final DateTimeFormatter MYSQL_READ_UTC =
            DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSSSSS");

    private static final String CREATE_DEMO_ORDERS_SQL = """
            CREATE TABLE demo_orders (
                order_no VARCHAR(64) NOT NULL PRIMARY KEY,
                status VARCHAR(16) NOT NULL,
                expire_at_ms BIGINT NOT NULL,
                close_count INT NOT NULL DEFAULT 0,
                audit_note VARCHAR(128) NULL
            )
            """;

    private static final String CREATE_DEMO_LEDGER_SQL = """
            CREATE TABLE demo_order_close_ledger (
                execution_id VARCHAR(36) NOT NULL PRIMARY KEY,
                order_no VARCHAR(64) NOT NULL,
                attempt INT NOT NULL
            )
            """;

    protected abstract JdbcDatabaseContainer<?> container();

    protected abstract boolean isMySql();

    protected abstract String label();

    protected abstract String ddlRelativePath();

    protected abstract String serverVersionSql();

    private DriverManagerDataSource newIsolatedDataSource() {
        JdbcDatabaseContainer<?> c = container();
        DriverManagerDataSource ds = new DriverManagerDataSource(c.getJdbcUrl(), c.getUsername(), c.getPassword());
        ds.setDriverClassName(c.getDriverClassName());
        return ds;
    }

    private void printMetadata() throws SQLException {
        JdbcDatabaseContainer<?> c = container();
        InspectImageResponse imageInfo = c.getDockerClient().inspectImageCmd(c.getDockerImageName()).exec();
        List<String> repoDigests = imageInfo.getRepoDigests() != null ? imageInfo.getRepoDigests() : List.of();
        String platform = (imageInfo.getOs() != null ? imageInfo.getOs() : "unknown")
                + "/" + (imageInfo.getArch() != null ? imageInfo.getArch() : "unknown");
        try (Connection conn = newIsolatedDataSource().getConnection();
             Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery(serverVersionSql())) {
            rs.next();
            String serverVersion = rs.getString(1);
            DatabaseMetaData meta = conn.getMetaData();
            System.out.printf(
                    "[%s 元信息] java=%s | springBoot=%s | serverVersion=%s | driver=%s %s | image=%s | repoDigests=%s | platform=%s | ddl=%s%n",
                    label(),
                    System.getProperty("java.version"),
                    SpringBootVersion.getVersion(),
                    serverVersion,
                    meta.getDriverName(),
                    meta.getDriverVersion(),
                    c.getDockerImageName(),
                    repoDigests,
                    platform,
                    resolveDdlPath()
            );
        }
    }

    private Path resolveDdlPath() {
        String configuredRoot = System.getProperty(REPO_ROOT_PROPERTY);
        if (configuredRoot != null && !configuredRoot.isBlank()) {
            Path candidate = Path.of(configuredRoot).toAbsolutePath().normalize().resolve(ddlRelativePath());
            if (Files.isRegularFile(candidate)) {
                return candidate;
            }
            throw new IllegalStateException("未在 " + REPO_ROOT_PROPERTY + " 下找到权威 DDL: " + candidate);
        }
        Path current = Path.of("").toAbsolutePath().normalize();
        while (current != null) {
            Path candidate = current.resolve(ddlRelativePath());
            if (Files.isRegularFile(candidate)) {
                return candidate;
            }
            current = current.getParent();
        }
        throw new IllegalStateException("未找到权威 DDL: " + ddlRelativePath());
    }

    private void initSchemaIfAbsent() throws SQLException {
        DriverManagerDataSource ds = newIsolatedDataSource();
        try (Connection conn = ds.getConnection()) {
            if (!tableExists(conn, "deferx_task")) {
                EncodedResource ddl = new EncodedResource(new FileSystemResource(resolveDdlPath()), StandardCharsets.UTF_8);
                ScriptUtils.executeSqlScript(conn, ddl);
            }
            if (!tableExists(conn, "demo_orders")) {
                try (Statement stmt = conn.createStatement()) {
                    stmt.execute(CREATE_DEMO_ORDERS_SQL);
                }
            }
            if (!tableExists(conn, "demo_order_close_ledger")) {
                try (Statement stmt = conn.createStatement()) {
                    stmt.execute(CREATE_DEMO_LEDGER_SQL);
                }
            }
        }
    }

    private ConfigurableApplicationContext startDemoApp() {
        JdbcDatabaseContainer<?> c = container();
        SpringApplication app = new SpringApplication(OrderTimeoutDemoApplication.class);
        app.setWebApplicationType(WebApplicationType.NONE);
        return app.run(
                "--spring.datasource.url=" + c.getJdbcUrl(),
                "--spring.datasource.username=" + c.getUsername(),
                "--spring.datasource.password=" + c.getPassword(),
                "--spring.datasource.driver-class-name=" + c.getDriverClassName(),
                "--deferx.worker.enabled=true",
                "--deferx.worker.concurrency=2",
                "--deferx.worker.scan-interval=150ms",
                "--deferx.worker.recovery-interval=250ms",
                "--deferx.worker.shutdown-timeout=5s",
                "--deferx.execution.lease-duration=10s",
                "--deferx.execution.renew-interval=2s",
                "--deferx.execution.max-duration=30s",
                "--deferx.cleanup.enabled=false"
        );
    }

    @Test
    @Order(1)
    void scenario1ShouldFailOnMissingTableWithoutAutoCreating() throws SQLException {
        printMetadata();
        DriverManagerDataSource ds = newIsolatedDataSource();
        try (Connection conn = ds.getConnection()) {
            assertThat(tableExists(conn, "deferx_task")).isFalse();
        }

        Throwable error = null;
        try (ConfigurableApplicationContext ignored = startDemoApp()) {
            fail("空库缺少 deferx_task 时必须启动失败");
        } catch (Throwable ex) {
            error = ex;
        }
        assertThat(flattenMessages(error).toLowerCase(Locale.ROOT)).contains("deferx_task");

        try (Connection conn = ds.getConnection()) {
            assertThat(tableExists(conn, "deferx_task"))
                    .as("Starter 严禁自动建表 deferx_task")
                    .isFalse();
        }
        System.out.printf("[%s 场景1] 缺表启动失败且未自动建表 通过%n", label());

        // 为后续场景准备权威 DDL 与业务表
        initSchemaIfAbsent();
    }

    @Test
    @Order(2)
    void scenario2CommitRollbackAndDuplicateConflict() throws SQLException {
        try (ConfigurableApplicationContext ctx = startDemoApp()) {
            OrderService orderService = ctx.getBean(OrderService.class);
            OrderTimeoutListener listener = ctx.getBean(OrderTimeoutListener.class);
            listener.resetHooksAndRecords();

            assertThat(AopUtils.isAopProxy(orderService))
                    .as("OrderService 必须经过 Spring AOP 代理以生效 @Transactional")
                    .isTrue();
            assertThat(AopUtils.isAopProxy(listener))
                    .as("OrderTimeoutListener 必须经过 Spring AOP 代理以生效 @Transactional")
                    .isTrue();

            DriverManagerDataSource ds = newIsolatedDataSource();
            Instant future = dbNow(ds).plusSeconds(60);

            // 提交态：订单与任务同见
            String commitOrder = "ORD-S2-COMMIT";
            ScheduleResult created = orderService.createOrder(commitOrder, future);
            assertThat(created).isInstanceOf(ScheduleResult.Created.class);
            UUID taskId = ((ScheduleResult.Created) created).taskId();
            assertThat(countOrders(ds, commitOrder)).isEqualTo(1);
            assertThat(countTasks(ds, commitOrder)).isEqualTo(1);

            // 回滚态：订单与任务均为 0
            String rollbackOrder = "ORD-S2-ROLLBACK";
            assertThatThrownBy(() -> orderService.createOrderAndRollback(rollbackOrder, future))
                    .isInstanceOf(IllegalStateException.class);
            assertThat(countOrders(ds, rollbackOrder)).isZero();
            assertThat(countTasks(ds, rollbackOrder)).isZero();

            // 同键冲突：返回 AlreadyExists 且不破坏外层事务后续写入
            ScheduleResult dup = orderService.scheduleDuplicateAndWriteAudit(commitOrder, future.plusSeconds(30));
            assertThat(dup).isInstanceOf(ScheduleResult.AlreadyExists.class);
            assertThat(countTasks(ds, commitOrder)).isEqualTo(1);
            assertThat(readOrder(ds, commitOrder).auditNote()).isEqualTo("dup-AlreadyExists");

            System.out.printf("[%s 场景2] 事务提交/回滚/同键冲突 通过 taskId=%s audit=%s%n",
                    label(), taskId, readOrder(ds, commitOrder).auditNote());
        }
    }

    @Test
    @Order(3)
    void scenario3ExtendShouldPreventEarlyExecution() throws Exception {
        try (ConfigurableApplicationContext ctx = startDemoApp()) {
            OrderService orderService = ctx.getBean(OrderService.class);
            OrderTimeoutListener listener = ctx.getBean(OrderTimeoutListener.class);
            listener.resetHooksAndRecords();

            DriverManagerDataSource ds = newIsolatedDataSource();
            String orderNo = "ORD-S3-EXTEND";
            Instant baseNow = dbNow(ds);
            Instant originalExpire = baseNow.plusMillis(1200);
            Instant newExpire = baseNow.plusMillis(6000);

            ScheduleResult created = orderService.createOrder(orderNo, originalExpire);
            UUID taskId = ((ScheduleResult.Created) created).taskId();
            RescheduleResult rescheduled = orderService.extendOrder(orderNo, newExpire);
            assertThat(rescheduled).isEqualTo(RescheduleResult.RESCHEDULED);

            // 等待 DB 真实时间越过原到期时间，且留出余量确保仍早于新到期时间
            awaitUntil(() -> uncheckedDbNow(ds).isAfter(originalExpire.plusMillis(500)), 10_000, "等待越过原到期时间");
            assertThat(uncheckedDbNow(ds))
                    .as("观测点应仍早于新到期时间，避免容器调度抖动导致误判")
                    .isBefore(newExpire.minusMillis(300));

            TaskRow midRow = readTaskById(ds, taskId);
            assertThat(midRow.status()).isEqualTo((short) 0);
            assertThat(midRow.attempts()).isZero();
            assertThat(readOrder(ds, orderNo).status()).isEqualTo("UNPAID");
            assertThat(listener.invocationsFor(orderNo)).isEmpty();

            // 越过新到期时间后应正常执行关单
            awaitUntil(() -> readTaskByIdUnchecked(ds, taskId).status() == 2, 20_000, "等待改期任务成功执行");
            Instant finishedDbNow = dbNow(ds);
            assertThat(finishedDbNow).isAfterOrEqualTo(newExpire.minusMillis(50));

            TaskRow doneRow = readTaskById(ds, taskId);
            OrderRow doneOrder = readOrder(ds, orderNo);
            assertThat(doneRow.finishedAt()).isNotNull();
            assertThat(doneRow.activeKey()).isNull();
            assertThat(doneOrder.status()).isEqualTo("CLOSED");
            assertThat(doneOrder.closeCount()).isEqualTo(1);

            System.out.printf("[%s 场景3] 延期防提前执行 通过 taskId=%s orig=%s new=%s observedDone=%s%n",
                    label(), taskId, originalExpire, newExpire, finishedDbNow);
        }
    }

    @Test
    @Order(4)
    void scenario4PayCancelShouldSuppressListener() throws Exception {
        try (ConfigurableApplicationContext ctx = startDemoApp()) {
            OrderService orderService = ctx.getBean(OrderService.class);
            OrderTimeoutListener listener = ctx.getBean(OrderTimeoutListener.class);
            listener.resetHooksAndRecords();

            DriverManagerDataSource ds = newIsolatedDataSource();
            String orderNo = "ORD-S4-CANCEL";
            Instant expireAt = dbNow(ds).plusMillis(900);

            ScheduleResult created = orderService.createOrder(orderNo, expireAt);
            UUID taskId = ((ScheduleResult.Created) created).taskId();
            CancelResult cancelled = orderService.payOrder(orderNo);
            assertThat(cancelled).isEqualTo(CancelResult.CANCELLED);

            TaskRow cancelledRow = readTaskById(ds, taskId);
            assertThat(cancelledRow.status()).isEqualTo((short) 3);
            assertThat(cancelledRow.finishedAt()).isNotNull();
            assertThat(cancelledRow.activeKey()).isNull();

            // 等待越过原到期时间并跨过多个扫描周期（scan-interval=150ms）
            awaitUntil(() -> uncheckedDbNow(ds).isAfter(expireAt.plusMillis(900)), 10_000, "等待越过已取消任务原到期时间");
            assertThat(listener.invocationsFor(orderNo)).isEmpty();
            assertThat(readOrder(ds, orderNo).status()).isEqualTo("PAID");

            System.out.printf("[%s 场景4] 支付取消不触发关单 通过 taskId=%s status=%d%n",
                    label(), taskId, cancelledRow.status());
        }
    }

    @Test
    @Order(5)
    void scenario5DueRecheckThreeBranches() throws Exception {
        try (ConfigurableApplicationContext ctx = startDemoApp()) {
            DeferXScheduler scheduler = ctx.getBean(DeferXScheduler.class);
            OrderTimeoutListener listener = ctx.getBean(OrderTimeoutListener.class);
            listener.resetHooksAndRecords();

            DriverManagerDataSource ds = newIsolatedDataSource();
            Instant now = dbNow(ds);

            // (a) 未支付到期正常关闭
            String unpaidOrder = "ORD-S5-UNPAID";
            insertOrder(ds, unpaidOrder, "UNPAID", now.minusMillis(200).toEpochMilli());
            UUID unpaidTask = ((ScheduleResult.Created) scheduler.schedule(
                    new OrderTimeoutEvent(unpaidOrder, now.minusMillis(200).toEpochMilli()),
                    now.minusMillis(200),
                    "s5-unpaid"
            )).taskId();

            // (b) 业务库已 PAID 但任务未取消 → 监听复核跳过关单
            String paidOrder = "ORD-S5-PAID";
            insertOrder(ds, paidOrder, "PAID", now.minusMillis(200).toEpochMilli());
            UUID paidTask = ((ScheduleResult.Created) scheduler.schedule(
                    new OrderTimeoutEvent(paidOrder, now.minusMillis(200).toEpochMilli()),
                    now.minusMillis(200),
                    "s5-paid"
            )).taskId();

            // (c) 业务库 expire_at_ms 已后移于事件 expectedExpireAtMs → 监听复核跳过关单
            String extendedOrder = "ORD-S5-EXTENDED";
            long staleExpectedMs = now.minusMillis(200).toEpochMilli();
            insertOrder(ds, extendedOrder, "UNPAID", now.plusSeconds(120).toEpochMilli());
            UUID extendedTask = ((ScheduleResult.Created) scheduler.schedule(
                    new OrderTimeoutEvent(extendedOrder, staleExpectedMs),
                    now.minusMillis(200),
                    "s5-extended"
            )).taskId();

            awaitUntil(() -> readTaskByIdUnchecked(ds, unpaidTask).status() == 2
                    && readTaskByIdUnchecked(ds, paidTask).status() == 2
                    && readTaskByIdUnchecked(ds, extendedTask).status() == 2,
                    20_000, "等待到期复核三分支均完成");

            assertThat(readOrder(ds, unpaidOrder)).extracting(OrderRow::status, OrderRow::closeCount)
                    .containsExactly("CLOSED", 1);
            assertThat(readOrder(ds, paidOrder)).extracting(OrderRow::status, OrderRow::closeCount)
                    .containsExactly("PAID", 0);
            assertThat(readOrder(ds, extendedOrder)).extracting(OrderRow::status, OrderRow::closeCount)
                    .containsExactly("UNPAID", 0);

            assertThat(listener.invocationsFor(unpaidOrder)).extracting(OrderTimeoutListener.InvocationRecord::outcome)
                    .containsExactly("CLOSED");
            assertThat(listener.invocationsFor(paidOrder)).extracting(OrderTimeoutListener.InvocationRecord::outcome)
                    .containsExactly("SKIPPED_STATUS_PAID");
            assertThat(listener.invocationsFor(extendedOrder)).extracting(OrderTimeoutListener.InvocationRecord::outcome)
                    .containsExactly("SKIPPED_EXTENDED");

            System.out.printf("[%s 场景5] 到期复核三分支 通过 (unpaid=CLOSED, paid=SKIPPED, extended=SKIPPED)%n", label());
        }
    }

    @Test
    @Order(6)
    void scenario6IdempotentRetryKeepsExecutionIdAndRotatesClaimToken() throws Exception {
        try (ConfigurableApplicationContext ctx = startDemoApp()) {
            DeferXScheduler scheduler = ctx.getBean(DeferXScheduler.class);
            OrderTimeoutListener listener = ctx.getBean(OrderTimeoutListener.class);
            listener.resetHooksAndRecords();

            DriverManagerDataSource ds = newIsolatedDataSource();
            String orderNo = "ORD-S6-RETRY";
            Instant due = dbNow(ds).minusMillis(200);
            insertOrder(ds, orderNo, "UNPAID", due.toEpochMilli());

            AtomicReference<UUID> firstExecId = new AtomicReference<>();
            AtomicReference<UUID> secondExecId = new AtomicReference<>();
            AtomicReference<UUID> firstClaimToken = new AtomicReference<>();
            AtomicReference<UUID> secondClaimToken = new AtomicReference<>();
            AtomicInteger firstObservedStatus = new AtomicInteger(-1);
            AtomicInteger firstObservedAttempts = new AtomicInteger(-1);
            AtomicInteger secondObservedAttempts = new AtomicInteger(-1);
            AtomicReference<UUID> taskIdRef = new AtomicReference<>();

            listener.setTimeoutEnterHook(hook -> {
                if (!orderNo.equals(hook.orderNo())) {
                    return;
                }
                TaskRow row = readTaskByIdUnchecked(ds, taskIdRef.get());
                if (hook.attempt() == 1) {
                    firstExecId.set(hook.executionId());
                    firstClaimToken.set(row.claimToken());
                    firstObservedStatus.set(row.status());
                    firstObservedAttempts.set(row.attempts());
                } else if (hook.attempt() == 2) {
                    secondExecId.set(hook.executionId());
                    secondClaimToken.set(row.claimToken());
                    secondObservedAttempts.set(row.attempts());
                }
            });
            listener.setTimeoutAfterWriteHook(hook -> {
                if (orderNo.equals(hook.orderNo()) && hook.attempt() == 1) {
                    // 业务表与幂等台账已写入但未提交，抛出瞬时异常验证同事务回滚 + 重试
                    throw new IllegalStateException("模拟第1次关单瞬时故障触发回滚重试");
                }
            });

            UUID taskId = ((ScheduleResult.Created) scheduler.schedule(
                    new OrderTimeoutEvent(orderNo, due.toEpochMilli()),
                    due,
                    "s6-retry"
            )).taskId();
            taskIdRef.set(taskId);

            awaitUntil(() -> readTaskByIdUnchecked(ds, taskId).status() == 2, 20_000, "等待重试后成功");

            assertThat(firstObservedStatus.get()).isEqualTo(1);
            assertThat(firstObservedAttempts.get()).isEqualTo(1);
            assertThat(secondObservedAttempts.get()).isEqualTo(2);
            assertThat(firstExecId.get()).isEqualTo(taskId);
            assertThat(secondExecId.get()).isEqualTo(firstExecId.get());
            assertThat(firstClaimToken.get()).isNotNull();
            assertThat(secondClaimToken.get()).isNotNull().isNotEqualTo(firstClaimToken.get());

            TaskRow finalRow = readTaskById(ds, taskId);
            OrderRow finalOrder = readOrder(ds, orderNo);
            assertThat(finalRow.finishedAt()).isNotNull();
            assertThat(finalRow.activeKey()).isNull();
            assertThat(finalOrder.status()).isEqualTo("CLOSED");
            assertThat(finalOrder.closeCount()).isEqualTo(1);
            assertThat(countLedger(ds, taskId.toString())).isEqualTo(1);

            System.out.printf("[%s 场景6] 幂等重试 通过 execId=%s claim1=%s claim2=%s closeCount=%d%n",
                    label(), taskId, firstClaimToken.get(), secondClaimToken.get(), finalOrder.closeCount());
        }
    }

    @Test
    @Order(7)
    void scenario7FinalFailureNonRetryableAndExhausted() throws Exception {
        try (ConfigurableApplicationContext ctx = startDemoApp()) {
            DeferXScheduler scheduler = ctx.getBean(DeferXScheduler.class);
            OrderTimeoutListener listener = ctx.getBean(OrderTimeoutListener.class);
            listener.resetHooksAndRecords();

            DriverManagerDataSource ds = newIsolatedDataSource();
            Instant due = dbNow(ds).minusMillis(200);

            // (a) NonRetryableDeferXException → 第 1 次即进入 FAILED 且脱敏
            String nonRetryOrder = "ORD-S7-NONRETRY";
            insertOrder(ds, nonRetryOrder, "UNPAID", due.toEpochMilli());
            listener.setTimeoutEnterHook(hook -> {
                if (nonRetryOrder.equals(hook.orderNo())) {
                    throw new NonRetryableDeferXException("secret-nonretry-999");
                }
            });
            UUID nonRetryTask = ((ScheduleResult.Created) scheduler.schedule(
                    new OrderTimeoutEvent(nonRetryOrder, due.toEpochMilli()),
                    due,
                    "s7-nonretry"
            )).taskId();

            // (b) 重试额度耗尽（maxAttempts=2）→ 2 次失败后进入 FAILED 且脱敏
            String exhaustOrder = "ORD-S7-EXHAUST";
            insertOrder(ds, exhaustOrder, "UNPAID", due.toEpochMilli());
            AtomicInteger exhaustCalls = new AtomicInteger();
            listener.setExhaustHook(hook -> {
                if (exhaustOrder.equals(hook.orderNo())) {
                    exhaustCalls.incrementAndGet();
                    throw new IllegalStateException("secret-exhaust-888");
                }
            });
            UUID exhaustTask = ((ScheduleResult.Created) scheduler.schedule(
                    new OrderExhaustRetryEvent(exhaustOrder),
                    due,
                    "s7-exhaust"
            )).taskId();

            awaitUntil(() -> readTaskByIdUnchecked(ds, nonRetryTask).status() == 4
                    && readTaskByIdUnchecked(ds, exhaustTask).status() == 4,
                    20_000, "等待两条最终失败任务落终态");

            TaskRow nonRetryRow = readTaskById(ds, nonRetryTask);
            assertThat(nonRetryRow.attempts()).isEqualTo(1);
            assertThat(nonRetryRow.finishedAt()).isNotNull();
            assertThat(nonRetryRow.activeKey()).isNull();
            assertThat(nonRetryRow.lastError()).isNotNull().doesNotContain("secret-nonretry-999");
            assertThat(readOrder(ds, nonRetryOrder).status()).isEqualTo("UNPAID");

            TaskRow exhaustRow = readTaskById(ds, exhaustTask);
            assertThat(exhaustCalls.get()).isEqualTo(2);
            assertThat(exhaustRow.attempts()).isEqualTo(2);
            assertThat(exhaustRow.finishedAt()).isNotNull();
            assertThat(exhaustRow.activeKey()).isNull();
            assertThat(exhaustRow.lastError()).isNotNull().doesNotContain("secret-exhaust-888");
            assertThat(readOrder(ds, exhaustOrder).status()).isEqualTo("UNPAID");

            System.out.printf("[%s 场景7] 最终失败 通过 nonRetryErr=[%s] exhaustErr=[%s]%n",
                    label(), nonRetryRow.lastError(), exhaustRow.lastError());
        }
    }

    private Instant dbNow(DriverManagerDataSource ds) throws SQLException {
        try (Connection conn = ds.getConnection();
             Statement stmt = conn.createStatement()) {
            if (isMySql()) {
                try (ResultSet rs = stmt.executeQuery("SELECT DATE_FORMAT(UTC_TIMESTAMP(3), '%Y-%m-%dT%H:%i:%s.%f')")) {
                    rs.next();
                    return LocalDateTime.parse(rs.getString(1), MYSQL_READ_UTC).toInstant(ZoneOffset.UTC);
                }
            }
            try (ResultSet rs = stmt.executeQuery("SELECT CURRENT_TIMESTAMP(3)")) {
                rs.next();
                return rs.getObject(1, OffsetDateTime.class).toInstant();
            }
        }
    }

    private Instant uncheckedDbNow(DriverManagerDataSource ds) {
        try {
            return dbNow(ds);
        } catch (SQLException ex) {
            throw new RuntimeException(ex);
        }
    }

    private boolean tableExists(Connection conn, String tableName) throws SQLException {
        DatabaseMetaData meta = conn.getMetaData();
        String schema = isMySql() ? conn.getCatalog() : "public";
        try (ResultSet rs = meta.getTables(conn.getCatalog(), isMySql() ? null : schema, tableName, new String[]{"TABLE"})) {
            return rs.next();
        }
    }

    private void insertOrder(DriverManagerDataSource ds, String orderNo, String status, long expireAtMs) throws SQLException {
        try (Connection conn = ds.getConnection();
             PreparedStatement ps = conn.prepareStatement(
                     "INSERT INTO demo_orders (order_no, status, expire_at_ms, close_count, audit_note) VALUES (?, ?, ?, 0, NULL)")) {
            ps.setString(1, orderNo);
            ps.setString(2, status);
            ps.setLong(3, expireAtMs);
            ps.executeUpdate();
        }
    }

    private int countOrders(DriverManagerDataSource ds, String orderNo) throws SQLException {
        return countBySingleParam(ds, "SELECT COUNT(*) FROM demo_orders WHERE order_no = ?", orderNo);
    }

    private int countTasks(DriverManagerDataSource ds, String businessKey) throws SQLException {
        return countBySingleParam(ds, "SELECT COUNT(*) FROM deferx_task WHERE business_key = ?", businessKey);
    }

    private int countLedger(DriverManagerDataSource ds, String executionId) throws SQLException {
        return countBySingleParam(ds, "SELECT COUNT(*) FROM demo_order_close_ledger WHERE execution_id = ?", executionId);
    }

    private int countBySingleParam(DriverManagerDataSource ds, String sql, String param) throws SQLException {
        try (Connection conn = ds.getConnection();
             PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, param);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getInt(1);
            }
        }
    }

    private OrderRow readOrder(DriverManagerDataSource ds, String orderNo) throws SQLException {
        try (Connection conn = ds.getConnection();
             PreparedStatement ps = conn.prepareStatement(
                     "SELECT status, expire_at_ms, close_count, audit_note FROM demo_orders WHERE order_no = ?")) {
            ps.setString(1, orderNo);
            try (ResultSet rs = ps.executeQuery()) {
                assertThat(rs.next()).as("订单应存在: %s", orderNo).isTrue();
                return new OrderRow(
                        rs.getString("status"),
                        rs.getLong("expire_at_ms"),
                        rs.getInt("close_count"),
                        rs.getString("audit_note")
                );
            }
        }
    }

    private TaskRow readTaskByIdUnchecked(DriverManagerDataSource ds, UUID taskId) {
        try {
            return readTaskById(ds, taskId);
        } catch (SQLException ex) {
            throw new RuntimeException(ex);
        }
    }

    private TaskRow readTaskById(DriverManagerDataSource ds, UUID taskId) throws SQLException {
        try (Connection conn = ds.getConnection();
             PreparedStatement ps = conn.prepareStatement(
                     "SELECT status, attempts, claim_token, active_key, last_error, finished_at FROM deferx_task WHERE id = ?")) {
            if (isMySql()) {
                ps.setBytes(1, uuidToBytes(taskId));
            } else {
                ps.setObject(1, taskId);
            }
            try (ResultSet rs = ps.executeQuery()) {
                assertThat(rs.next()).as("任务应存在: %s", taskId).isTrue();
                UUID claimToken = readUuid(rs, "claim_token");
                byte[] activeKey = rs.getBytes("active_key");
                Instant finishedAt = readInstant(rs, "finished_at");
                return new TaskRow(
                        rs.getShort("status"),
                        rs.getInt("attempts"),
                        claimToken,
                        activeKey,
                        rs.getString("last_error"),
                        finishedAt
                );
            }
        }
    }

    private UUID readUuid(ResultSet rs, String col) throws SQLException {
        if (isMySql()) {
            byte[] bytes = rs.getBytes(col);
            if (bytes == null) {
                return null;
            }
            ByteBuffer bb = ByteBuffer.wrap(bytes);
            return new UUID(bb.getLong(), bb.getLong());
        }
        return rs.getObject(col, UUID.class);
    }

    private Instant readInstant(ResultSet rs, String col) throws SQLException {
        if (isMySql()) {
            String raw = rs.getString(col);
            if (raw == null) {
                return null;
            }
            // Connector/J 返回 MySQL DATETIME(3) 字符串形如 "2026-12-25 03:30:00.123"
            String normalized = raw.replace(' ', 'T');
            return LocalDateTime.parse(normalized).toInstant(ZoneOffset.UTC);
        }
        OffsetDateTime odt = rs.getObject(col, OffsetDateTime.class);
        return odt == null ? null : odt.toInstant();
    }

    private static byte[] uuidToBytes(UUID uuid) {
        ByteBuffer bb = ByteBuffer.allocate(16);
        bb.putLong(uuid.getMostSignificantBits());
        bb.putLong(uuid.getLeastSignificantBits());
        return bb.array();
    }

    private static void awaitUntil(BooleanSupplier condition, long timeoutMs, String desc) throws InterruptedException {
        long deadline = System.nanoTime() + timeoutMs * 1_000_000L;
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(50L);
        }
        fail("等待超时 (" + timeoutMs + "ms): " + desc);
    }

    private static String flattenMessages(Throwable ex) {
        StringBuilder sb = new StringBuilder();
        Throwable cur = ex;
        while (cur != null) {
            if (cur.getMessage() != null) {
                sb.append(cur.getMessage()).append(" | ");
            }
            cur = cur.getCause();
        }
        return sb.toString();
    }

    private record OrderRow(String status, long expireAtMs, int closeCount, String auditNote) {
    }

    private record TaskRow(
            short status,
            int attempts,
            UUID claimToken,
            byte[] activeKey,
            String lastError,
            Instant finishedAt
    ) {
    }
}
