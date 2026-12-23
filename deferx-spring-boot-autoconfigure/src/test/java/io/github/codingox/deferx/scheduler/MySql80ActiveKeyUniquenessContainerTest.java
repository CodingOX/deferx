package io.github.codingox.deferx.scheduler;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.github.codingox.deferx.DeferXKey;
import io.github.codingox.deferx.DeferXListener;
import io.github.codingox.deferx.DeferXScheduler;
import io.github.codingox.deferx.DeferXType;
import io.github.codingox.deferx.ScheduleResult;
import io.github.codingox.deferx.internal.jdbc.DeferXJdbcResources;
import io.github.codingox.deferx.internal.jdbc.DeferXTaskRepository;
import io.github.codingox.deferx.probe.AuthoritativeDdlLoader;
import io.github.codingox.deferx.probe.BaselineDatabaseContainers;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.autoconfigure.data.redis.RedisAutoConfiguration;
import org.springframework.boot.autoconfigure.data.redis.RedisRepositoriesAutoConfiguration;
import org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration;
import org.springframework.boot.autoconfigure.jdbc.DataSourceTransactionManagerAutoConfiguration;
import org.springframework.boot.autoconfigure.jdbc.JdbcTemplateAutoConfiguration;
import org.springframework.boot.autoconfigure.sql.init.SqlInitializationAutoConfiguration;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DataSourceUtils;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.annotation.EnableTransactionManagement;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.containers.MySQLContainer;

import javax.sql.DataSource;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * MySQL 8.0.45 带表名前缀活跃唯一键冲突补测（工单 #4 Slice 2）。
 *
 * <p>补测 MySQL 8.0.19+ 默认报告 {@code deferx_task.uk_deferx_task_active} 的行为，不扩大首批 Worker 基线矩阵。</p>
 *
 * @author CodingOX
 * @since 2026-12-23
 */
@Tag("container")
@Timeout(120)
class MySql80ActiveKeyUniquenessContainerTest {

    private static final DateTimeFormatter MYSQL_WRITE_UTC =
            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS").withZone(ZoneOffset.UTC);

    private static final String INSERT_RAW_TASK_SQL = """
            INSERT INTO deferx_task (
                id, event_type, business_key, active_key, payload, remark,
                `status`, scheduled_at, execute_at, attempts, max_attempts,
                claim_token, claimed_at, lease_until, execution_deadline,
                last_error, created_at, updated_at, finished_at
            ) VALUES (?, ?, ?, ?, ?, ?, 0, ?, ?, 0, 5, NULL, NULL, NULL, NULL, NULL, ?, ?, NULL)
            """;

    private static MySQLContainer<?> container;
    private static HikariDataSource dataSource;
    private static ConfigurableApplicationContext context;
    private static OrderTimeoutService orderService;
    private static DeferXScheduler deferX;
    private static DeferXTaskRepository taskRepository;
    private static TransactionTemplate transactionTemplate;
    private static DataSource transactionDataSource;

    @BeforeAll
    @Timeout(240)
    static void startUp() throws SQLException {
        container = BaselineDatabaseContainers.newMySql80Container();
        container.start();

        HikariConfig hikari = new HikariConfig();
        hikari.setJdbcUrl(container.getJdbcUrl());
        hikari.setUsername(container.getUsername());
        hikari.setPassword(container.getPassword());
        hikari.setDriverClassName(container.getDriverClassName());
        hikari.setMaximumPoolSize(16);
        hikari.setPoolName("deferx-ticket4-mysql80");
        dataSource = new HikariDataSource(hikari);

        try (Connection conn = dataSource.getConnection()) {
            BaselineDatabaseContainers.DatabaseMetadataSnapshot snap =
                    BaselineDatabaseContainers.inspect(container, conn, "SELECT VERSION()");
            System.out.println(snap.formatForLog(
                    "MySQL-8.0-Ticket4", AuthoritativeDdlLoader.MYSQL_DDL_RELATIVE_PATH));
            AuthoritativeDdlLoader.execute(conn, AuthoritativeDdlLoader.resolveMySqlDdlPath());
            try (Statement stmt = conn.createStatement()) {
                stmt.execute("""
                        CREATE TABLE demo_orders (
                            id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
                            order_id BIGINT NOT NULL,
                            step VARCHAR(64) NOT NULL,
                            deadline DATETIME(3) NOT NULL
                        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4
                        """);
            }
        }

        DbHolder.dataSource = dataSource;
        SpringApplication app = new SpringApplication(MySql80App.class);
        app.setWebApplicationType(WebApplicationType.NONE);
        context = app.run("--deferx.redis.enabled=false", "--deferx.worker.enabled=false");
        orderService = context.getBean(OrderTimeoutService.class);
        deferX = context.getBean(DeferXScheduler.class);
        DeferXJdbcResources resources = context.getBean(DeferXJdbcResources.class);
        taskRepository = new DeferXTaskRepository(resources);
        transactionTemplate = new TransactionTemplate(resources.transactionManager());
        transactionDataSource = resources.transactionDataSource();
    }

    @AfterAll
    static void tearDown() {
        if (context != null) {
            context.close();
        }
        if (dataSource != null) {
            dataSource.close();
        }
        if (container != null) {
            container.stop();
        }
    }

    @BeforeEach
    void cleanTables() throws SQLException {
        try (Connection conn = openIndependentConnection(); Statement stmt = conn.createStatement()) {
            stmt.execute("TRUNCATE TABLE deferx_task");
            stmt.execute("TRUNCATE TABLE demo_orders");
        }
    }

    @Test
    void shouldReportTablePrefixedActiveKeyNameInRealMySql80DuplicateError() throws SQLException {
        Instant deadline = Instant.parse("2026-12-23T14:00:00.000Z");
        createdId(deferX.schedule(new OrderTimeoutEvent(90080L), deadline, "首条"));

        SQLException duplicate = null;
        try (Connection conn = openIndependentConnection()) {
            insertRawPendingTask(conn, UUID.randomUUID(), "ORDER_TIMEOUT", "90080", "90080", deadline);
        } catch (SQLException ex) {
            duplicate = ex;
        }

        assertThat((Throwable) duplicate).as("独立 JDBC 插入同活跃键必须触发真实 MySQL 8.0 1062").isNotNull();
        System.out.printf("[MySQL 8.0.45 实测 1062] errorCode=%d | sqlState=%s | message=%s%n",
                duplicate.getErrorCode(), duplicate.getSQLState(), duplicate.getMessage());
        assertThat(duplicate.getErrorCode()).isEqualTo(1062);
        assertThat(duplicate.getSQLState()).isEqualTo("23000");
        assertThat(duplicate.getMessage()).contains("for key 'deferx_task.uk_deferx_task_active'");
    }

    @Test
    void shouldAllowExactlyOneCreatedAndSevenAlreadyExistsUnderConcurrentInstantAndDuration() throws Exception {
        assertConcurrentRace(8, 82001L, true);
        assertConcurrentRace(8, 82002L, false);
    }

    @Test
    void shouldHandle512ByteMultiByteUtf8ActiveKeyDuplicateAndReject513Bytes() {
        Instant deadline = Instant.parse("2026-12-23T16:00:00.000Z");
        String key512A = "中".repeat(170) + "ab"; // 512 字节
        String key512B = "中".repeat(170) + "ac"; // 512 字节，尾字节不同
        String key513 = "中".repeat(170) + "abc"; // 513 字节

        assertThat(key512A.getBytes(StandardCharsets.UTF_8)).hasSize(512);
        assertThat(key512B.getBytes(StandardCharsets.UTF_8)).hasSize(512);
        assertThat(key513.getBytes(StandardCharsets.UTF_8)).hasSize(513);

        createdId(deferX.schedule(new StringKeyEvent(key512A), deadline));
        assertThat(deferX.schedule(new StringKeyEvent(key512A), deadline))
                .as("MySQL 8.0 512 字节重复应返回 AlreadyExists")
                .isInstanceOf(ScheduleResult.AlreadyExists.class);
        createdId(deferX.schedule(new StringKeyEvent(key512B), deadline));
        assertThatThrownBy(() -> deferX.schedule(new StringKeyEvent(key513), deadline))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void shouldKeepOuterTransactionHealthyOnExpectedDuplicateAndRollbackTogether() throws SQLException {
        Instant deadline = Instant.parse("2026-12-23T19:00:00.000Z");

        UUID existingId = createdId(deferX.schedule(new OrderTimeoutEvent(72001L), deadline, "原任务"));
        TaskRow originalSnapshot;
        try (Connection observer = openIndependentConnection()) {
            originalSnapshot = readTaskById(observer, existingId);
        }

        List<ScheduleResult> dupResults = orderService.writeOrderWithExpectedDuplicates(72001L, deadline);
        assertThat(dupResults).hasSize(2);
        assertThat(dupResults.get(0)).isInstanceOf(ScheduleResult.AlreadyExists.class);
        assertThat(dupResults.get(1)).isInstanceOf(ScheduleResult.AlreadyExists.class);

        try (Connection observer = openIndependentConnection()) {
            assertThat(listOrderSteps(observer, 72001L)).containsExactly("A", "B");
            assertThat(countActiveTasks(observer, "ORDER_TIMEOUT", "72001")).isEqualTo(1);
            assertThat(readTaskById(observer, existingId)).isEqualTo(originalSnapshot);
        }

        // 场景 B：同一 @Transactional 内写 A -> 首次 Created -> 同键 AlreadyExists -> 写 B -> 提交
        UUID createdInTx = orderService.writeOrderCreateThenDuplicateAndCommit(72003L, deadline);
        try (Connection observer = openIndependentConnection()) {
            assertThat(listOrderSteps(observer, 72003L)).containsExactly("A", "B");
            assertThat(countActiveTasks(observer, "ORDER_TIMEOUT", "72003")).isEqualTo(1);
            assertThat(readTaskById(observer, createdInTx).businessKey()).isEqualTo("72003");
        }

        // 场景 C：同流程末尾抛异常回滚，业务表与任务表全无残留
        assertThatThrownBy(() -> orderService.writeOrderCreateThenDuplicateAndRollback(72002L, deadline))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("模拟业务回滚");
        try (Connection observer = openIndependentConnection()) {
            assertThat(listOrderSteps(observer, 72002L)).isEmpty();
            assertThat(countActiveTasks(observer, "ORDER_TIMEOUT", "72002")).isZero();
        }
    }

    @Test
    void shouldNotConvertPrimaryKeyConflictOrLockWaitTimeoutToAlreadyExists() throws Exception {
        Instant deadline = Instant.parse("2026-12-23T20:00:00.000Z");

        // 1. 主键冲突（block lambda 兼容）
        UUID existingId = createdId(deferX.schedule(new OrderTimeoutEvent(93001L), deadline, "主键占用"));
        assertThatThrownBy(() -> transactionTemplate.executeWithoutResult(status -> {
            taskRepository.insertPendingTask(
                    existingId,
                    "ORDER_TIMEOUT",
                    "93002",
                    "93002".getBytes(StandardCharsets.UTF_8),
                    "{\"orderId\":93002}",
                    "不同业务键但同主键",
                    deadline,
                    5,
                    deadline
            );
        })).satisfies(thrown -> {
            SQLException pkEx = findSqlException(thrown, 1062);
            assertThat((Throwable) pkEx)
                    .as("MySQL 8.0 主键冲突应保留 1062 原始异常")
                    .isNotNull();
            assertThat(pkEx.getSQLState()).isEqualTo("23000");
            assertThat(pkEx.getMessage()).contains("deferx_task.PRIMARY");
        });

        // 2. 真实锁等待超时（1205）
        CountDownLatch lockAcquired = new CountDownLatch(1);
        CountDownLatch releaseLock = new CountDownLatch(1);
        AtomicReference<Throwable> holderError = new AtomicReference<>();

        Thread lockHolder = new Thread(() -> {
            try (Connection holderConn = openIndependentConnection()) {
                holderConn.setAutoCommit(false);
                insertRawPendingTask(holderConn, UUID.randomUUID(), "ORDER_TIMEOUT", "94001", "94001", deadline);
                lockAcquired.countDown();
                releaseLock.await(15, TimeUnit.SECONDS);
                holderConn.rollback();
            } catch (Throwable ex) {
                holderError.set(ex);
                lockAcquired.countDown();
            }
        }, "ticket4-mysql80-lock-holder");
        lockHolder.start();

        try {
            assertThat(lockAcquired.await(10, TimeUnit.SECONDS)).isTrue();
            assertThat(holderError.get()).isNull();

            assertThatThrownBy(() -> transactionTemplate.executeWithoutResult(status -> {
                Connection txConn = DataSourceUtils.getConnection(transactionDataSource);
                try {
                    try (Statement stmt = txConn.createStatement()) {
                        stmt.execute("SET SESSION innodb_lock_wait_timeout = 1");
                    }
                    ScheduleResult result = deferX.schedule(new OrderTimeoutEvent(94001L), deadline, "等待锁超时");
                    throw new AssertionError("锁等待超时不得返回业务结果: " + result);
                } catch (SQLException ex) {
                    throw new IllegalStateException("设置锁等待超时失败", ex);
                } finally {
                    try (Statement stmt = txConn.createStatement()) {
                        stmt.execute("SET SESSION innodb_lock_wait_timeout = 50");
                    } catch (SQLException ignored) {
                        // 忽略恢复失败，避免掩盖真实测试异常
                    }
                    DataSourceUtils.releaseConnection(txConn, transactionDataSource);
                }
            })).satisfies(thrown -> {
                SQLException timeoutEx = findSqlException(thrown, 1205);
                assertThat((Throwable) timeoutEx)
                        .as("MySQL 8.0 锁等待超时应保留 errorCode=1205 原始异常")
                        .isNotNull();
            });
        } finally {
            releaseLock.countDown();
            lockHolder.join(10_000);
        }
    }

    private static void assertConcurrentRace(int threads, long orderId, boolean useInstant) throws Exception {
        Instant deadline = Instant.parse("2026-12-23T14:30:00.000Z");
        CyclicBarrier barrier = new CyclicBarrier(threads);
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        List<ScheduleResult> results = new CopyOnWriteArrayList<>();
        List<Throwable> errors = new CopyOnWriteArrayList<>();

        try {
            List<Future<?>> futures = new ArrayList<>();
            for (int i = 0; i < threads; i++) {
                final int idx = i;
                futures.add(pool.submit(() -> {
                    try {
                        barrier.await(10, TimeUnit.SECONDS);
                        ScheduleResult r = useInstant
                                ? deferX.schedule(new OrderTimeoutEvent(orderId), deadline, "并发-" + idx)
                                : deferX.schedule(new OrderTimeoutEvent(orderId), Duration.ofMinutes(10), "并发-" + idx);
                        results.add(r);
                    } catch (Throwable ex) {
                        errors.add(ex);
                    }
                }));
            }
            for (Future<?> f : futures) {
                f.get(30, TimeUnit.SECONDS);
            }
        } finally {
            pool.shutdownNow();
            pool.awaitTermination(5, TimeUnit.SECONDS);
        }

        if (!errors.isEmpty()) {
            StringBuilder detail = new StringBuilder();
            for (Throwable err : errors) {
                detail.append(err.getClass().getName()).append(": ").append(err.getMessage());
                SQLException sqlEx = findAnySqlException(err);
                if (sqlEx != null) {
                    detail.append(" [errorCode=").append(sqlEx.getErrorCode())
                            .append(", sqlState=").append(sqlEx.getSQLState())
                            .append(", sqlMessage=").append(sqlEx.getMessage()).append(']');
                }
                detail.append('\n');
            }
            assertThat(errors)
                    .as("MySQL 8.0 并发 %s 同键创建出现意外异常:\n%s", useInstant ? "Instant" : "Duration", detail)
                    .isEmpty();
        }

        List<ScheduleResult.Created> created = results.stream()
                .filter(ScheduleResult.Created.class::isInstance)
                .map(ScheduleResult.Created.class::cast)
                .toList();
        long alreadyExists = results.stream()
                .filter(ScheduleResult.AlreadyExists.class::isInstance)
                .count();

        assertThat(created).hasSize(1);
        assertThat(alreadyExists).isEqualTo(threads - 1);

        UUID winnerId = created.get(0).taskId();
        try (Connection observer = openIndependentConnection()) {
            assertThat(countActiveTasks(observer, "ORDER_TIMEOUT", Long.toString(orderId))).isEqualTo(1);
            TaskRow winner = readTaskById(observer, winnerId);
            assertThat(winner.businessKey()).isEqualTo(Long.toString(orderId));
            assertThat(winner.status()).isZero();
        }
    }

    private static UUID createdId(ScheduleResult result) {
        assertThat(result).isInstanceOf(ScheduleResult.Created.class);
        return ((ScheduleResult.Created) result).taskId();
    }

    private static Connection openIndependentConnection() throws SQLException {
        return DriverManager.getConnection(container.getJdbcUrl(), container.getUsername(), container.getPassword());
    }

    private static void insertRawPendingTask(
            Connection conn,
            UUID taskId,
            String eventType,
            String businessKey,
            String activeKey,
            Instant deadline) throws SQLException {
        String literal = MYSQL_WRITE_UTC.format(deadline);
        try (PreparedStatement ps = conn.prepareStatement(INSERT_RAW_TASK_SQL)) {
            ps.setBytes(1, uuidToBytes(taskId));
            ps.setBytes(2, eventType.getBytes(StandardCharsets.UTF_8));
            ps.setString(3, businessKey);
            ps.setBytes(4, activeKey.getBytes(StandardCharsets.UTF_8));
            ps.setString(5, "{\"orderId\":" + businessKey + "}");
            ps.setString(6, "raw-jdbc");
            ps.setString(7, literal);
            ps.setString(8, literal);
            ps.setString(9, literal);
            ps.setString(10, literal);
            ps.executeUpdate();
        }
    }

    private static int countActiveTasks(Connection conn, String eventType, String activeKey) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(
                "SELECT COUNT(*) FROM deferx_task WHERE event_type = ? AND active_key = ?")) {
            ps.setBytes(1, eventType.getBytes(StandardCharsets.UTF_8));
            ps.setBytes(2, activeKey.getBytes(StandardCharsets.UTF_8));
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getInt(1);
            }
        }
    }

    private static List<String> listOrderSteps(Connection conn, long orderId) throws SQLException {
        List<String> steps = new ArrayList<>();
        try (PreparedStatement ps = conn.prepareStatement(
                "SELECT step FROM demo_orders WHERE order_id = ? ORDER BY id")) {
            ps.setLong(1, orderId);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    steps.add(rs.getString(1));
                }
            }
        }
        return steps;
    }

    private static TaskRow readTaskById(Connection conn, UUID taskId) throws SQLException {
        String sql = """
                SELECT id, event_type, business_key, active_key, payload, remark,
                       `status`,
                       DATE_FORMAT(scheduled_at, '%Y-%m-%dT%H:%i:%s.%f') AS scheduled_at_raw,
                       DATE_FORMAT(execute_at, '%Y-%m-%dT%H:%i:%s.%f') AS execute_at_raw,
                       attempts, max_attempts,
                       claim_token,
                       DATE_FORMAT(claimed_at, '%Y-%m-%dT%H:%i:%s.%f') AS claimed_at_raw,
                       DATE_FORMAT(lease_until, '%Y-%m-%dT%H:%i:%s.%f') AS lease_until_raw,
                       DATE_FORMAT(execution_deadline, '%Y-%m-%dT%H:%i:%s.%f') AS execution_deadline_raw,
                       last_error,
                       DATE_FORMAT(created_at, '%Y-%m-%dT%H:%i:%s.%f') AS created_at_raw,
                       DATE_FORMAT(updated_at, '%Y-%m-%dT%H:%i:%s.%f') AS updated_at_raw,
                       DATE_FORMAT(finished_at, '%Y-%m-%dT%H:%i:%s.%f') AS finished_at_raw
                FROM deferx_task WHERE id = ?
                """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setBytes(1, uuidToBytes(taskId));
            try (ResultSet rs = ps.executeQuery()) {
                assertThat(rs.next()).isTrue();
                return new TaskRow(
                        bytesToUuid(rs.getBytes("id")),
                        new String(rs.getBytes("event_type"), StandardCharsets.UTF_8),
                        rs.getString("business_key"),
                        rs.getBytes("active_key"),
                        rs.getString("payload"),
                        rs.getString("remark"),
                        rs.getShort("status"),
                        rs.getString("scheduled_at_raw"),
                        rs.getString("execute_at_raw"),
                        rs.getInt("attempts"),
                        rs.getInt("max_attempts"),
                        rs.getBytes("claim_token"),
                        rs.getString("claimed_at_raw"),
                        rs.getString("lease_until_raw"),
                        rs.getString("execution_deadline_raw"),
                        rs.getString("last_error"),
                        rs.getString("created_at_raw"),
                        rs.getString("updated_at_raw"),
                        rs.getString("finished_at_raw")
                );
            }
        }
    }

    private static SQLException findSqlException(Throwable root, int errorCode) {
        Set<Throwable> visited = Collections.newSetFromMap(new IdentityHashMap<>());
        return findSqlException0(root, errorCode, visited);
    }

    private static SQLException findSqlException0(Throwable current, int errorCode, Set<Throwable> visited) {
        if (current == null || !visited.add(current)) {
            return null;
        }
        if (current instanceof SQLException sqlEx) {
            if (sqlEx.getErrorCode() == errorCode) {
                return sqlEx;
            }
            SQLException next = findSqlException0(sqlEx.getNextException(), errorCode, visited);
            if (next != null) {
                return next;
            }
        }
        return findSqlException0(current.getCause(), errorCode, visited);
    }

    private static SQLException findAnySqlException(Throwable root) {
        Set<Throwable> visited = Collections.newSetFromMap(new IdentityHashMap<>());
        Throwable current = root;
        while (current != null && visited.add(current)) {
            if (current instanceof SQLException sqlEx) {
                return sqlEx;
            }
            current = current.getCause();
        }
        return null;
    }

    private static byte[] uuidToBytes(UUID uuid) {
        ByteBuffer buf = ByteBuffer.allocate(16);
        buf.putLong(uuid.getMostSignificantBits());
        buf.putLong(uuid.getLeastSignificantBits());
        return buf.array();
    }

    private static UUID bytesToUuid(byte[] bytes) {
        ByteBuffer buf = ByteBuffer.wrap(bytes);
        return new UUID(buf.getLong(), buf.getLong());
    }

    record TaskRow(
            UUID id,
            String eventType,
            String businessKey,
            byte[] activeKey,
            String payload,
            String remark,
            short status,
            String scheduledAtRaw,
            String executeAtRaw,
            int attempts,
            int maxAttempts,
            byte[] claimToken,
            String claimedAtRaw,
            String leaseUntilRaw,
            String executionDeadlineRaw,
            String lastError,
            String createdAtRaw,
            String updatedAtRaw,
            String finishedAtRaw
    ) {
        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof TaskRow that)) {
                return false;
            }
            return status == that.status
                    && attempts == that.attempts
                    && maxAttempts == that.maxAttempts
                    && java.util.Objects.equals(id, that.id)
                    && java.util.Objects.equals(eventType, that.eventType)
                    && java.util.Objects.equals(businessKey, that.businessKey)
                    && Arrays.equals(activeKey, that.activeKey)
                    && java.util.Objects.equals(payload, that.payload)
                    && java.util.Objects.equals(remark, that.remark)
                    && java.util.Objects.equals(scheduledAtRaw, that.scheduledAtRaw)
                    && java.util.Objects.equals(executeAtRaw, that.executeAtRaw)
                    && Arrays.equals(claimToken, that.claimToken)
                    && java.util.Objects.equals(claimedAtRaw, that.claimedAtRaw)
                    && java.util.Objects.equals(leaseUntilRaw, that.leaseUntilRaw)
                    && java.util.Objects.equals(executionDeadlineRaw, that.executionDeadlineRaw)
                    && java.util.Objects.equals(lastError, that.lastError)
                    && java.util.Objects.equals(createdAtRaw, that.createdAtRaw)
                    && java.util.Objects.equals(updatedAtRaw, that.updatedAtRaw)
                    && java.util.Objects.equals(finishedAtRaw, that.finishedAtRaw);
        }

        @Override
        public int hashCode() {
            int result = java.util.Objects.hash(
                    id, eventType, businessKey, payload, remark, status,
                    scheduledAtRaw, executeAtRaw, attempts, maxAttempts,
                    claimedAtRaw, leaseUntilRaw, executionDeadlineRaw,
                    lastError, createdAtRaw, updatedAtRaw, finishedAtRaw
            );
            result = 31 * result + Arrays.hashCode(activeKey);
            result = 31 * result + Arrays.hashCode(claimToken);
            return result;
        }
    }

    static final class DbHolder {
        static DataSource dataSource;
    }

    @DeferXType("ORDER_TIMEOUT")
    record OrderTimeoutEvent(@DeferXKey long orderId) {
    }

    @DeferXType("STRING_KEY")
    record StringKeyEvent(@DeferXKey String key) {
    }

    public static class OrderTimeoutService {
        private final JdbcTemplate jdbcTemplate;
        private final DeferXScheduler deferX;

        public OrderTimeoutService(DataSource dataSource, DeferXScheduler deferX) {
            this.jdbcTemplate = new JdbcTemplate(dataSource);
            this.deferX = deferX;
        }

        @Transactional
        public List<ScheduleResult> writeOrderWithExpectedDuplicates(long orderId, Instant deadline) {
            insertOrderStep(orderId, "A", deadline);
            ScheduleResult dupInstant = deferX.schedule(new OrderTimeoutEvent(orderId), deadline, "重复-Instant");
            ScheduleResult dupDuration = deferX.schedule(new OrderTimeoutEvent(orderId), Duration.ofMinutes(5), "重复-Duration");
            insertOrderStep(orderId, "B", deadline);
            return List.of(dupInstant, dupDuration);
        }

        @Transactional
        public UUID writeOrderCreateThenDuplicateAndCommit(long orderId, Instant deadline) {
            insertOrderStep(orderId, "A", deadline);
            ScheduleResult first = deferX.schedule(new OrderTimeoutEvent(orderId), deadline, "首建");
            if (!(first instanceof ScheduleResult.Created created)) {
                throw new IllegalStateException("预期首次创建返回 Created，实际: " + first);
            }
            ScheduleResult dup = deferX.schedule(new OrderTimeoutEvent(orderId), deadline, "事务内重复");
            if (!(dup instanceof ScheduleResult.AlreadyExists)) {
                throw new IllegalStateException("预期同事务重复返回 AlreadyExists，实际: " + dup);
            }
            insertOrderStep(orderId, "B", deadline);
            return created.taskId();
        }

        @Transactional
        public void writeOrderCreateThenDuplicateAndRollback(long orderId, Instant deadline) {
            writeOrderCreateThenDuplicateAndCommit(orderId, deadline);
            throw new IllegalStateException("模拟业务回滚");
        }

        private void insertOrderStep(long orderId, String step, Instant deadline) {
            jdbcTemplate.update(
                    "INSERT INTO demo_orders (order_id, step, deadline) VALUES (?, ?, ?)",
                    orderId,
                    step,
                    MYSQL_WRITE_UTC.format(deadline)
            );
        }

        @DeferXListener
        public void onTimeout(OrderTimeoutEvent event) {
        }

        @DeferXListener
        public void onStringKey(StringKeyEvent event) {
        }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableTransactionManagement
    @EnableAutoConfiguration(exclude = {
            DataSourceAutoConfiguration.class, DataSourceTransactionManagerAutoConfiguration.class,
            JdbcTemplateAutoConfiguration.class, RedisAutoConfiguration.class,
            RedisRepositoriesAutoConfiguration.class, SqlInitializationAutoConfiguration.class
    })
    static class MySql80App {
        @Bean
        DataSource dataSource() {
            return DbHolder.dataSource;
        }

        @Bean
        PlatformTransactionManager transactionManager(DataSource ds) {
            return new DataSourceTransactionManager(ds);
        }

        @Bean
        OrderTimeoutService orderTimeoutService(DataSource ds, DeferXScheduler deferX) {
            return new OrderTimeoutService(ds, deferX);
        }
    }
}
