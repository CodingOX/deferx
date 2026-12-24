package io.github.codingox.deferx.scheduler.support;

import io.github.codingox.deferx.DeferXContext;
import io.github.codingox.deferx.DeferXKey;
import io.github.codingox.deferx.DeferXListener;
import io.github.codingox.deferx.DeferXScheduler;
import io.github.codingox.deferx.DeferXType;
import io.github.codingox.deferx.NonRetryableDeferXException;
import io.github.codingox.deferx.ScheduleResult;
import io.github.codingox.deferx.probe.AuthoritativeDdlLoader;
import io.github.codingox.deferx.probe.BaselineDatabaseContainers;
import io.github.codingox.deferx.probe.DualReplicaTestHarness;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.autoconfigure.data.redis.RedisAutoConfiguration;
import org.springframework.boot.autoconfigure.data.redis.RedisRepositoriesAutoConfiguration;
import org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration;
import org.springframework.boot.autoconfigure.jdbc.DataSourceTransactionManagerAutoConfiguration;
import org.springframework.boot.autoconfigure.jdbc.JdbcTemplateAutoConfiguration;
import org.springframework.boot.autoconfigure.sql.init.SqlInitializationAutoConfiguration;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.support.DefaultTransactionStatus;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.annotation.EnableTransactionManagement;
import org.springframework.transaction.annotation.Transactional;
import org.testcontainers.containers.JdbcDatabaseContainer;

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
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #9 C2 双库容器夹具：权威 DDL、Worker 开启、可观测失败监听。
 *
 * <p>全局 {@code deferx.retry.initial-backoff=10s}，监听注解 overlay 为 20s，
 * 用以把「当前监听退避」与「全局默认」区分开。</p>
 *
 * @author CodingOX
 * @since 2026-12-24
 */
public final class C2RetryContainerHarness implements AutoCloseable {

    public enum Dialect {
        MYSQL,
        POSTGRES
    }

    /** 监听注解 overlay：必须明显长于全局 10s、短于 60s 上限。 */
    public static final Duration LISTENER_INITIAL_BACKOFF = Duration.ofSeconds(20);
    public static final Duration GLOBAL_INITIAL_BACKOFF = Duration.ofSeconds(10);
    public static final String RAW_FAILURE_MESSAGE = "transient-close-failed";
    public static final int LISTENER_MAX_ATTEMPTS = 5;
    public static final String UNROUTED_EVENT_TYPE = "C2_UNKNOWN_ROUTE";
    public static final String ORDER_EVENT_TYPE = "C2_ORDER_TIMEOUT";
    public static final String RETRY_SUCCESS_EVENT_TYPE = "C2_RETRY_SUCCESS";
    public static final String CORRUPT_PAYLOAD = "<<<not-json>>>";

    private static final DateTimeFormatter MYSQL_READ_UTC =
            DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSSSSS");
    private static final short STATUS_PENDING = 0;
    private static final short STATUS_SUCCESS = 2;
    private static final short STATUS_FAILED = 4;

    // 与夹具原有的串行上下文边界一致，事务管理器和数据源由同一轮装配，不在副本间共享观察结果。
    private static DataSourceTransactionManager beanManager;

    private final Dialect dialect;
    private final JdbcDatabaseContainer<?> container;
    private final ConfigurableApplicationContext context;
    private final DeferXScheduler scheduler;

    private C2RetryContainerHarness(
            Dialect dialect,
            JdbcDatabaseContainer<?> container,
            ConfigurableApplicationContext context,
            DeferXScheduler scheduler) {
        this.dialect = dialect;
        this.container = container;
        this.context = context;
        this.scheduler = scheduler;
    }

    public static C2RetryContainerHarness start(JdbcDatabaseContainer<?> container, Dialect dialect)
            throws SQLException {
        return openReplica(container, dialect, loadDdl(container, dialect), false, 5, GLOBAL_INITIAL_BACKOFF);
    }

    /** 创建端只建表一次且禁用 Worker；切换上下文后沿用同一个容器，绝不重建任务表。 */
    public static C2RetryContainerHarness startCreator(JdbcDatabaseContainer<?> container, Dialect dialect)
            throws SQLException {
        return openReplica(container, dialect, loadDdl(container, dialect), true, 5, Duration.ofSeconds(60));
    }

    /** 恢复创建配置但不重建表、不启动消费；即使退避已到期，也能观察原行而不触发新领取。 */
    public static C2RetryContainerHarness reopenCreator(JdbcDatabaseContainer<?> container, Dialect dialect) {
        return openReplica(container, dialect, new DriverManagerDataSource(
                container.getJdbcUrl(), container.getUsername(), container.getPassword()), true, 5, Duration.ofSeconds(60));
    }

    public static C2RetryContainerHarness startDecisionReplica(
            JdbcDatabaseContainer<?> container, Dialect dialect, int currentMax) {
        return startDecisionReplica(container, dialect, currentMax, GLOBAL_INITIAL_BACKOFF);
    }

    /** 只替换裁决端的全局初始退避，保持任务行、监听覆盖与扫描周期不变。 */
    public static C2RetryContainerHarness startDecisionReplica(
            JdbcDatabaseContainer<?> container, Dialect dialect, int currentMax, Duration initialBackoff) {
        return openReplica(container, dialect, new DriverManagerDataSource(
                container.getJdbcUrl(), container.getUsername(), container.getPassword()), false, currentMax, initialBackoff);
    }

    private static C2RetryContainerHarness openReplica(
            JdbcDatabaseContainer<?> container, Dialect dialect, DataSource dataSource, boolean creator, int currentMax,
            Duration initialBackoff) {
        return openReplica(container, dialect, new DataSourceTransactionManager(dataSource), creator,
                currentMax, initialBackoff);
    }

    /** 在真实 JDBC 提交之后、Worker 拿到领取结果之前，从第二条连接读取目标任务。 */
    public static C2RetryContainerHarness startClaimObserver(
            JdbcDatabaseContainer<?> container, Dialect dialect, UUID id) {
        var ds = new DriverManagerDataSource(container.getJdbcUrl(), container.getUsername(), container.getPassword());
        return openReplica(container, dialect, new ClaimObserver(ds, dialect, id), false, 1, GLOBAL_INITIAL_BACKOFF);
    }

    private static C2RetryContainerHarness openReplica(
            JdbcDatabaseContainer<?> container, Dialect dialect, DataSourceTransactionManager manager,
            boolean creator, int currentMax, Duration initialBackoff) {
        beanManager = manager;
        SpringApplication app = new SpringApplication(C2RetryApp.class);
        app.setWebApplicationType(WebApplicationType.NONE);
        ConfigurableApplicationContext context = app.run(
                "--deferx.redis.enabled=false",
                "--deferx.worker.concurrency=1",
                "--deferx.worker.scan-interval=200ms",
                "--deferx.worker.recovery-interval=10s",
                "--deferx.worker.shutdown-timeout=3s",
                "--deferx.execution.lease-duration=30s",
                "--deferx.worker.enabled=" + !creator,
                "--c2.creator=" + creator,
                "--deferx.retry.max-attempts=" + currentMax,
                "--deferx.retry.initial-backoff=" + initialBackoff,
                "--deferx.retry.max-backoff=60s"
        );
        return new C2RetryContainerHarness(
                dialect, container, context, context.getBean(DeferXScheduler.class));
    }

    private static DriverManagerDataSource loadDdl(JdbcDatabaseContainer<?> container, Dialect dialect)
            throws SQLException {
        DriverManagerDataSource dataSource = new DriverManagerDataSource(
                container.getJdbcUrl(), container.getUsername(), container.getPassword());
        dataSource.setDriverClassName(container.getDriverClassName());
        try (Connection conn = dataSource.getConnection()) {
            String versionSql = dialect == Dialect.MYSQL ? "SELECT VERSION()" : "SELECT version()";
            String label = dialect == Dialect.MYSQL ? "MySQL-C2Retry" : "Postgres-C2Retry";
            String ddlRelative = dialect == Dialect.MYSQL
                    ? AuthoritativeDdlLoader.MYSQL_DDL_RELATIVE_PATH
                    : AuthoritativeDdlLoader.POSTGRES_DDL_RELATIVE_PATH;
            BaselineDatabaseContainers.DatabaseMetadataSnapshot snap =
                    BaselineDatabaseContainers.inspect(container, conn, versionSql);
            System.out.println(snap.formatForLog(label, ddlRelative));
            AuthoritativeDdlLoader.execute(
                    conn,
                    dialect == Dialect.MYSQL
                            ? AuthoritativeDdlLoader.resolveMySqlDdlPath()
                            : AuthoritativeDdlLoader.resolvePostgresDdlPath()
            );
        }
        return dataSource;
    }

    public Dialect dialect() {
        return dialect;
    }

    public ConfigurableApplicationContext context() {
        return context;
    }

    public DeferXScheduler scheduler() {
        return scheduler;
    }

    public C2FailingListener listener() {
        return context.getBean(C2FailingListener.class);
    }

    public C2Cap1FailingListener cap1Listener() {
        return context.getBean(C2Cap1FailingListener.class);
    }

    public C2NonRetryableListener nonRetryableListener() {
        return context.getBean(C2NonRetryableListener.class);
    }

    public C2FailThenSucceedListener retrySuccessListener() {
        return context.getBean(C2FailThenSucceedListener.class);
    }

    public void truncateTasks() throws SQLException {
        try (Connection conn = openIndependentConnection(); Statement stmt = conn.createStatement()) {
            stmt.execute("TRUNCATE TABLE deferx_task");
        }
        ListenerGate.reset();
        RetrySuccessGate.reset();
    }

    public Connection openIndependentConnection() throws SQLException {
        return DriverManager.getConnection(
                container.getJdbcUrl(), container.getUsername(), container.getPassword());
    }

    public UUID scheduleDueOrder(long orderId) {
        ScheduleResult result = scheduler.schedule(
                new OrderTimeoutEvent(orderId), Instant.parse("2020-01-01T00:00:00Z"), "C2 普通失败");
        assertThat(result).isInstanceOf(ScheduleResult.Created.class);
        return ((ScheduleResult.Created) result).taskId();
    }

    public UUID scheduleDueCap1Order(long orderId) {
        ScheduleResult result = scheduler.schedule(
                new Cap1TimeoutEvent(orderId), Instant.parse("2020-01-01T00:00:00Z"), "C2 创建上限 1");
        assertThat(result).isInstanceOf(ScheduleResult.Created.class);
        return ((ScheduleResult.Created) result).taskId();
    }

    public UUID scheduleDueNonRetryableOrder(long orderId) {
        ScheduleResult result = scheduler.schedule(
                new NonRetryableTimeoutEvent(orderId), Instant.parse("2020-01-01T00:00:00Z"), "C2 不可重试");
        assertThat(result).isInstanceOf(ScheduleResult.Created.class);
        return ((ScheduleResult.Created) result).taskId();
    }

    public UUID scheduleDueRetrySuccessOrder(long orderId) {
        ScheduleResult result = scheduler.schedule(
                new RetrySuccessEvent(orderId), Instant.parse("2020-01-01T00:00:00Z"), "C2 失败后重试成功");
        assertThat(result).isInstanceOf(ScheduleResult.Created.class);
        return ((ScheduleResult.Created) result).taskId();
    }

    /**
     * 无路由坏数据：独立连接插入未知 event_type 的到期 PENDING，公开 API 无法创建未注册类型。
     */
    public UUID insertUnroutedDueTask(long orderId) throws SQLException {
        return insertDuePending(
                UNROUTED_EVENT_TYPE.getBytes(StandardCharsets.UTF_8),
                Long.toString(orderId),
                "{\"orderId\":" + orderId + "}");
    }

    /**
     * 无路由过期领取：独立连接插入已过期 PROCESSING，绕过领取回写，只走恢复路径。
     */
    public UUID insertExpiredUnroutedProcessing(long orderId) throws SQLException {
        return insertExpiredProcessing(UNROUTED_EVENT_TYPE, orderId);
    }

    /**
     * 有路由过期领取：独立连接插入已过期 PROCESSING，绕过领取回写，只走恢复路径。
     */
    public UUID insertExpiredRoutedProcessing(long orderId) throws SQLException {
        return insertExpiredProcessing(ORDER_EVENT_TYPE, orderId, 5);
    }

    /**
     * 创建上限 1 的有路由过期领取：当前监听配置仍为 5，恢复须 FAILED 而不是追加额度。
     */
    public UUID insertExpiredRoutedCap1Processing(long orderId) throws SQLException {
        return insertExpiredProcessing(ORDER_EVENT_TYPE, orderId, 1);
    }

    private UUID insertExpiredProcessing(String eventTypeName, long orderId) throws SQLException {
        return insertExpiredProcessing(eventTypeName, orderId, 5);
    }

    private UUID insertExpiredProcessing(String eventTypeName, long orderId, int maxAttempts) throws SQLException {
        UUID taskId = UUID.randomUUID();
        UUID claimToken = UUID.randomUUID();
        String bizKey = Long.toString(orderId);
        byte[] eventType = eventTypeName.getBytes(StandardCharsets.UTF_8);
        byte[] activeKey = bizKey.getBytes(StandardCharsets.UTF_8);
        String payload = "{\"orderId\":" + orderId + "}";
        try (Connection conn = openIndependentConnection()) {
            if (dialect == Dialect.MYSQL) {
                try (PreparedStatement ps = conn.prepareStatement("""
                        INSERT INTO deferx_task (
                            id, event_type, business_key, active_key, payload, remark,
                            `status`, scheduled_at, execute_at, attempts, max_attempts,
                            claim_token, claimed_at, lease_until, execution_deadline,
                            last_error, created_at, updated_at, finished_at
                        ) VALUES (?, ?, ?, ?, ?, NULL, 1,
                                  '2020-01-01 00:00:00.000', '2020-01-01 00:00:00.000',
                                  1, ?, ?,
                                  '2020-01-01 00:00:00.000', '2020-01-01 00:00:01.000',
                                  '2020-01-01 00:00:02.000', NULL,
                                  '2020-01-01 00:00:00.000', '2020-01-01 00:00:00.000', NULL)
                        """)) {
                    ps.setBytes(1, uuidToBytes(taskId));
                    ps.setBytes(2, eventType);
                    ps.setString(3, bizKey);
                    ps.setBytes(4, activeKey);
                    ps.setString(5, payload);
                    ps.setInt(6, maxAttempts);
                    ps.setBytes(7, uuidToBytes(claimToken));
                    ps.executeUpdate();
                }
            } else {
                try (PreparedStatement ps = conn.prepareStatement("""
                        INSERT INTO deferx_task (
                            id, event_type, business_key, active_key, payload, remark,
                            status, scheduled_at, execute_at, attempts, max_attempts,
                            claim_token, claimed_at, lease_until, execution_deadline,
                            last_error, created_at, updated_at, finished_at
                        ) VALUES (?, ?, ?, ?, ?, NULL, 1,
                                  TIMESTAMPTZ '2020-01-01 00:00:00+00',
                                  TIMESTAMPTZ '2020-01-01 00:00:00+00',
                                  1, ?, ?,
                                  TIMESTAMPTZ '2020-01-01 00:00:00+00',
                                  TIMESTAMPTZ '2020-01-01 00:00:01+00',
                                  TIMESTAMPTZ '2020-01-01 00:00:02+00', NULL,
                                  TIMESTAMPTZ '2020-01-01 00:00:00+00',
                                  TIMESTAMPTZ '2020-01-01 00:00:00+00', NULL)
                        """)) {
                    ps.setObject(1, taskId);
                    ps.setBytes(2, eventType);
                    ps.setString(3, bizKey);
                    ps.setBytes(4, activeKey);
                    ps.setString(5, payload);
                    ps.setInt(6, maxAttempts);
                    ps.setObject(7, claimToken);
                    ps.executeUpdate();
                }
            }
        }
        return taskId;
    }

    private UUID insertDuePending(byte[] eventType, String bizKey, String payload) throws SQLException {
        UUID taskId = UUID.randomUUID();
        byte[] activeKey = bizKey.getBytes(StandardCharsets.UTF_8);
        try (Connection conn = openIndependentConnection()) {
            if (dialect == Dialect.MYSQL) {
                try (PreparedStatement ps = conn.prepareStatement("""
                        INSERT INTO deferx_task (
                            id, event_type, business_key, active_key, payload, remark,
                            `status`, scheduled_at, execute_at, attempts, max_attempts,
                            claim_token, claimed_at, lease_until, execution_deadline,
                            last_error, created_at, updated_at, finished_at
                        ) VALUES (?, ?, ?, ?, ?, NULL, 0,
                                  '2020-01-01 00:00:00.000', '2020-01-01 00:00:00.000',
                                  0, 5, NULL, NULL, NULL, NULL, NULL,
                                  '2020-01-01 00:00:00.000', '2020-01-01 00:00:00.000', NULL)
                        """)) {
                    ps.setBytes(1, uuidToBytes(taskId));
                    ps.setBytes(2, eventType);
                    ps.setString(3, bizKey);
                    ps.setBytes(4, activeKey);
                    ps.setString(5, payload);
                    ps.executeUpdate();
                }
            } else {
                try (PreparedStatement ps = conn.prepareStatement("""
                        INSERT INTO deferx_task (
                            id, event_type, business_key, active_key, payload, remark,
                            status, scheduled_at, execute_at, attempts, max_attempts,
                            claim_token, claimed_at, lease_until, execution_deadline,
                            last_error, created_at, updated_at, finished_at
                        ) VALUES (?, ?, ?, ?, ?, NULL, 0,
                                  TIMESTAMPTZ '2020-01-01 00:00:00+00',
                                  TIMESTAMPTZ '2020-01-01 00:00:00+00',
                                  0, 5, NULL, NULL, NULL, NULL, NULL,
                                  TIMESTAMPTZ '2020-01-01 00:00:00+00',
                                  TIMESTAMPTZ '2020-01-01 00:00:00+00', NULL)
                        """)) {
                    ps.setObject(1, taskId);
                    ps.setBytes(2, eventType);
                    ps.setString(3, bizKey);
                    ps.setBytes(4, activeKey);
                    ps.setString(5, payload);
                    ps.executeUpdate();
                }
            }
        }
        return taskId;
    }

    /**
     * 有路由坏数据：event_type 已注册，payload 无法解码。公开 schedule 路径写不出非法 JSON。
     */
    public UUID insertCorruptPayloadDueTask(long orderId) throws SQLException {
        return insertDuePending(
                ORDER_EVENT_TYPE.getBytes(StandardCharsets.UTF_8),
                Long.toString(orderId),
                CORRUPT_PAYLOAD);
    }

    /** 在已由 schedule 创建的唯一任务上模拟首次领取后宕机，不改事件、载荷或创建额度。 */
    public void expireFirstClaim(UUID taskId) throws SQLException {
        try (Connection conn = openIndependentConnection();
             PreparedStatement ps = conn.prepareStatement("""
                     UPDATE deferx_task SET status = 1, attempts = 1, claim_token = ?,
                            claimed_at = '2020-01-01 00:00:00', lease_until = '2020-01-01 00:00:01',
                            execution_deadline = '2020-01-01 00:00:02'
                     WHERE id = ? AND status = 0 AND attempts = 0
                     """)) {
            UUID token = UUID.randomUUID();
            if (dialect == Dialect.MYSQL) {
                ps.setBytes(1, uuidToBytes(token));
                ps.setBytes(2, uuidToBytes(taskId));
            } else {
                ps.setObject(1, token);
                ps.setObject(2, taskId);
            }
            assertThat(ps.executeUpdate()).isOne();
        }
    }

    public RawTask readTask(Connection conn, UUID taskId) throws SQLException {
        return readTask(conn, taskId, dialect);
    }

    private static RawTask readTask(Connection conn, UUID taskId, Dialect dialect) throws SQLException {
        if (dialect == Dialect.MYSQL) {
            String sql = """
                    SELECT `status`, attempts, max_attempts, claim_token, last_error, active_key,
                           DATE_FORMAT(updated_at, '%Y-%m-%dT%H:%i:%s.%f') AS updated_at,
                           DATE_FORMAT(execute_at, '%Y-%m-%dT%H:%i:%s.%f') AS execute_at,
                           DATE_FORMAT(claimed_at, '%Y-%m-%dT%H:%i:%s.%f') AS claimed_at,
                           DATE_FORMAT(lease_until, '%Y-%m-%dT%H:%i:%s.%f') AS lease_until,
                           DATE_FORMAT(execution_deadline, '%Y-%m-%dT%H:%i:%s.%f') AS execution_deadline,
                           DATE_FORMAT(finished_at, '%Y-%m-%dT%H:%i:%s.%f') AS finished_at
                    FROM deferx_task WHERE id = ?
                    """;
            try (PreparedStatement ps = conn.prepareStatement(sql)) {
                ps.setBytes(1, uuidToBytes(taskId));
                try (ResultSet rs = ps.executeQuery()) {
                    assertThat(rs.next()).as("独立连接应查到任务 %s", taskId).isTrue();
                    byte[] tokenBytes = rs.getBytes("claim_token");
                    byte[] activeKey = rs.getBytes("active_key");
                    return new RawTask(
                            rs.getShort("status"),
                            rs.getInt("attempts"),
                            rs.getInt("max_attempts"),
                            tokenBytes == null ? null : bytesToUuid(tokenBytes),
                            parseMysqlUtcNullable(rs.getString("updated_at")),
                            parseMysqlUtcNullable(rs.getString("execute_at")),
                            parseMysqlUtcNullable(rs.getString("claimed_at")),
                            parseMysqlUtcNullable(rs.getString("lease_until")),
                            parseMysqlUtcNullable(rs.getString("execution_deadline")),
                            parseMysqlUtcNullable(rs.getString("finished_at")),
                            rs.getString("last_error"),
                            activeKey != null && activeKey.length > 0
                    );
                }
            }
        }
        String sql = """
                SELECT status, attempts, max_attempts, claim_token, last_error, active_key,
                       updated_at, execute_at, claimed_at, lease_until, execution_deadline, finished_at
                FROM deferx_task WHERE id = ?
                """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setObject(1, taskId);
            try (ResultSet rs = ps.executeQuery()) {
                assertThat(rs.next()).as("独立连接应查到任务 %s", taskId).isTrue();
                Object activeKey = rs.getObject("active_key");
                return new RawTask(
                        rs.getShort("status"),
                        rs.getInt("attempts"),
                        rs.getInt("max_attempts"),
                        rs.getObject("claim_token", UUID.class),
                        toInstant(rs.getObject("updated_at", OffsetDateTime.class)),
                        toInstant(rs.getObject("execute_at", OffsetDateTime.class)),
                        toInstant(rs.getObject("claimed_at", OffsetDateTime.class)),
                        toInstant(rs.getObject("lease_until", OffsetDateTime.class)),
                        toInstant(rs.getObject("execution_deadline", OffsetDateTime.class)),
                        toInstant(rs.getObject("finished_at", OffsetDateTime.class)),
                        rs.getString("last_error"),
                        activeKey != null
                );
            }
        }
    }

    /**
     * 由独立事务锁住已领取行，再允许监听失败。只在已观察到 Worker 的锁定 SQL 正在执行后
     * 才取时间下界；若错误地先采时后等锁，updated_at 会早于下界。失败时关闭连接回滚放锁。
     */
    public Instant holdClaimUntilFailureWrite(UUID taskId) throws SQLException {
        try (Connection blocker = openIndependentConnection()) {
            blocker.setAutoCommit(false);
            try (PreparedStatement lock = blocker.prepareStatement("SELECT id FROM deferx_task WHERE id = ? FOR UPDATE")) {
                if (dialect == Dialect.MYSQL) {
                    lock.setBytes(1, uuidToBytes(taskId));
                } else {
                    lock.setObject(1, taskId);
                }
                try (ResultSet row = lock.executeQuery()) {
                    assertThat(row.next()).isTrue();
                }
            }
            ListenerGate.release.countDown();
            // 容器只有一条任务，观察查询和持锁查询均不含 Worker 投影。PG 要匹配持锁连接，
            // 不能使用第三条观察连接自身的 PID。
            int blockerPid = 0;
            if (dialect != Dialect.MYSQL) {
                try (Statement stmt = blocker.createStatement(); ResultSet pid = stmt.executeQuery("SELECT pg_backend_pid()")) {
                    assertThat(pid.next()).isTrue();
                    blockerPid = pid.getInt(1);
                }
            }
            String sql = dialect == Dialect.MYSQL
                    ? "SELECT COUNT(*) FROM information_schema.processlist WHERE id <> CONNECTION_ID() "
                            + "AND info LIKE '%execution_deadline%deferx_task%FOR UPDATE%'"
                    : "SELECT COUNT(*) FROM pg_stat_activity WHERE " + blockerPid + " = ANY(pg_blocking_pids(pid)) "
                            + "AND query ILIKE '%execution_deadline%deferx_task%FOR UPDATE%'";
            long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
            try (Connection observer = openIndependentConnection(); Statement probe = observer.createStatement()) {
                do {
                    try (ResultSet rs = probe.executeQuery(sql)) {
                        if (rs.next() && rs.getInt(1) > 0) {
                            // 跨过毫秒刻度，避免取锁前后的 DB 时钟恰好相同。
                            tick(Duration.ofMillis(30));
                            Instant lowerBound = readDbNow(observer);
                            blocker.commit();
                            return lowerBound;
                        }
                    }
                    tick(Duration.ofMillis(20));
                } while (System.nanoTime() < deadline);
                throw new AssertionError("未观察到失败回写的 FOR UPDATE，不能证明锁后取时");
            }
        }
    }

    public Instant readDbNow(Connection conn) throws SQLException {
        if (dialect == Dialect.MYSQL) {
            try (Statement stmt = conn.createStatement();
                 ResultSet rs = stmt.executeQuery(
                         "SELECT DATE_FORMAT(UTC_TIMESTAMP(3), '%Y-%m-%dT%H:%i:%s.%f')")) {
                assertThat(rs.next()).isTrue();
                return parseMysqlUtc(rs.getString(1));
            }
        }
        try (Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT date_trunc('milliseconds', clock_timestamp())")) {
            assertThat(rs.next()).isTrue();
            return rs.getObject(1, OffsetDateTime.class).toInstant();
        }
    }

    /**
     * 监听返回后轮询到 PENDING，且必须发生在原租约到期之前，排除 W-02 过期恢复假绿。
     */
    /**
     * 无路由领取不进监听，PROCESSING 窗口极短。轮询到 PENDING 且 last_error 已写入即视为回写完成。
     */
    public ObservedPending awaitPendingWithLastError(UUID taskId, Duration timeout) throws SQLException {
        long deadline = System.nanoTime() + timeout.toNanos();
        RawTask last = null;
        Instant lastNow = null;
        while (System.nanoTime() < deadline) {
            try (Connection observer = openIndependentConnection()) {
                last = readTask(observer, taskId);
                lastNow = readDbNow(observer);
            }
            if (last.status() == STATUS_PENDING
                    && last.attempts() >= 1
                    && last.lastError() != null
                    && !last.lastError().isBlank()) {
                return new ObservedPending(last, lastNow);
            }
            tick(Duration.ofMillis(20));
        }
        throw new AssertionError("等待无路由 PENDING 回写超时。last=" + last + " dbNow=" + lastNow);
    }

    /**
     * 过期恢复路径：轮询到 PENDING 且租约已清空。不把 last_error 当成等待条件，以便缺失摘要能走到断言而不是超时。
     */
    public ObservedPending awaitRecoveredPending(UUID taskId, Duration timeout) throws SQLException {
        long deadline = System.nanoTime() + timeout.toNanos();
        RawTask last = null;
        Instant lastNow = null;
        while (System.nanoTime() < deadline) {
            try (Connection observer = openIndependentConnection()) {
                last = readTask(observer, taskId);
                lastNow = readDbNow(observer);
            }
            if (last.status() == STATUS_PENDING
                    && last.attempts() >= 1
                    && last.claimToken() == null
                    && last.leaseUntil() == null) {
                return new ObservedPending(last, lastNow);
            }
            tick(Duration.ofMillis(50));
        }
        throw new AssertionError("等待过期恢复 PENDING 超时。last=" + last + " dbNow=" + lastNow);
    }

    /**
     * 过期恢复耗尽路径：轮询到 FAILED 且租约已清空。不把 last_error 当成等待条件，以便缺失摘要能走到断言。
     */
    public ObservedFailed awaitRecoveredFailed(UUID taskId, Duration timeout) throws SQLException {
        long deadline = System.nanoTime() + timeout.toNanos();
        RawTask last = null;
        Instant lastNow = null;
        while (System.nanoTime() < deadline) {
            try (Connection observer = openIndependentConnection()) {
                last = readTask(observer, taskId);
                lastNow = readDbNow(observer);
            }
            if (last.status() == STATUS_FAILED
                    && last.attempts() >= 1
                    && last.claimToken() == null
                    && last.leaseUntil() == null) {
                return new ObservedFailed(last, lastNow);
            }
            tick(Duration.ofMillis(50));
        }
        throw new AssertionError("等待过期恢复 FAILED 超时。last=" + last + " dbNow=" + lastNow);
    }

    public ObservedPending awaitPendingBeforeLeaseExpiry(
            UUID taskId, Instant originalLeaseUntil, Duration timeout) throws SQLException {
        long deadline = System.nanoTime() + timeout.toNanos();
        RawTask last = null;
        Instant lastNow = null;
        while (System.nanoTime() < deadline) {
            try (Connection observer = openIndependentConnection()) {
                last = readTask(observer, taskId);
                lastNow = readDbNow(observer);
            }
            if (last.status() == STATUS_PENDING) {
                assertThat(lastNow)
                        .as("C2 失败回写必须发生在原租约到期前，否则可能是过期恢复而非失败重试。dbNow=%s leaseUntil=%s",
                                lastNow, originalLeaseUntil)
                        .isBefore(originalLeaseUntil);
                return new ObservedPending(last, lastNow);
            }
            tick(Duration.ofMillis(50));
        }
        throw new AssertionError("等待 PENDING 超时。last=" + last + " dbNow=" + lastNow
                + " originalLeaseUntil=" + originalLeaseUntil);
    }

    /**
     * 监听返回后轮询到 FAILED，且必须发生在原租约到期之前，排除 W-02 过期恢复耗尽假绿。
     */
    public RawTask awaitProcessing(UUID taskId, Duration timeout) throws SQLException {
        long deadline = System.nanoTime() + timeout.toNanos();
        RawTask last = null;
        while (System.nanoTime() < deadline) {
            try (Connection observer = openIndependentConnection()) {
                last = readTask(observer, taskId);
            }
            if (last.status() == 1 && last.attempts() == 1 && last.leaseUntil() != null) {
                return last;
            }
            tick(Duration.ofMillis(50));
        }
        throw new AssertionError("等待 PROCESSING 超时。last=" + last);
    }

    public ObservedFailed awaitFailedBeforeLeaseExpiry(
            UUID taskId, Instant originalLeaseUntil, Duration timeout) throws SQLException {
        long deadline = System.nanoTime() + timeout.toNanos();
        RawTask last = null;
        Instant lastNow = null;
        while (System.nanoTime() < deadline) {
            try (Connection observer = openIndependentConnection()) {
                last = readTask(observer, taskId);
                lastNow = readDbNow(observer);
            }
            if (last.status() == STATUS_FAILED) {
                assertThat(lastNow)
                        .as("C2 最终失败必须发生在原租约到期前，否则可能是过期恢复耗尽。dbNow=%s leaseUntil=%s",
                                lastNow, originalLeaseUntil)
                        .isBefore(originalLeaseUntil);
                return new ObservedFailed(last, lastNow);
            }
            tick(Duration.ofMillis(50));
        }
        throw new AssertionError("等待 FAILED 超时。last=" + last + " dbNow=" + lastNow
                + " originalLeaseUntil=" + originalLeaseUntil);
    }

    /**
     * 第二次领取成功后轮询到 SUCCESS，且租约已清空、终态时间已写入。
     */
    public ObservedSucceeded awaitSucceeded(UUID taskId, Duration timeout) throws SQLException {
        long deadline = System.nanoTime() + timeout.toNanos();
        RawTask last = null;
        Instant lastNow = null;
        while (System.nanoTime() < deadline) {
            try (Connection observer = openIndependentConnection()) {
                last = readTask(observer, taskId);
                lastNow = readDbNow(observer);
            }
            if (last.status() == STATUS_SUCCESS
                    && last.claimToken() == null
                    && last.finishedAt() != null) {
                return new ObservedSucceeded(last, lastNow);
            }
            tick(Duration.ofMillis(50));
        }
        throw new AssertionError("等待 SUCCESS 超时。last=" + last + " dbNow=" + lastNow);
    }

    public static void tick(Duration wait) {
        CountDownLatch latch = new CountDownLatch(1);
        try {
            if (!latch.await(wait.toMillis(), java.util.concurrent.TimeUnit.MILLISECONDS)) {
                return;
            }
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new AssertionError("轮询等待被中断", ex);
        }
    }

    private static Instant parseMysqlUtc(String raw) {
        return LocalDateTime.parse(raw, MYSQL_READ_UTC).toInstant(ZoneOffset.UTC);
    }

    private static Instant parseMysqlUtcNullable(String raw) {
        return raw == null ? null : parseMysqlUtc(raw);
    }

    private static Instant toInstant(OffsetDateTime value) {
        return value == null ? null : value.toInstant();
    }

    private static byte[] uuidToBytes(UUID uuid) {
        ByteBuffer buffer = ByteBuffer.allocate(16);
        buffer.putLong(uuid.getMostSignificantBits());
        buffer.putLong(uuid.getLeastSignificantBits());
        return buffer.array();
    }

    private static UUID bytesToUuid(byte[] bytes) {
        ByteBuffer buffer = ByteBuffer.wrap(bytes);
        return new UUID(buffer.getLong(), buffer.getLong());
    }

    @Override
    public void close() {
        // 用例在入场超时或第一轮轮询失败时也必须唤醒旧监听，不能让它等到下轮 reset。
        ListenerGate.release.countDown();
        RetrySuccessGate.firstRelease.countDown();
        RetrySuccessGate.secondRelease.countDown();
        if (context != null) {
            context.close();
        }
        beanManager = null;
    }

    /**
     * 失败回写可能快于观察端轮询。只给首次无路由领取启用探针，保持原有事务和 SQL；
     * 先真实提交，再用独立连接读取可见状态。没有拿到 PROCESSING 证据时绝不以终态代替。
     */
    private static final class ClaimObserver extends DataSourceTransactionManager {
        private final Dialect dialect;
        private final UUID id;
        private volatile RawTask observed;

        private ClaimObserver(DataSource ds, Dialect dialect, UUID id) {
            super(ds);
            this.dialect = dialect;
            this.id = id;
        }

        @Override
        protected void doCommit(DefaultTransactionStatus status) {
            super.doCommit(status);
            if (observed != null) {
                return;
            }
            try (Connection conn = obtainDataSource().getConnection()) {
                RawTask row = readTask(conn, id, dialect);
                if (row.status() == 1) {
                    observed = row;
                }
            } catch (SQLException e) {
                throw new AssertionError("无法独立观察首次领取提交", e);
            }
        }
    }

    public RawTask observedClaim() {
        return context.getBean(ClaimObserver.class).observed;
    }

    public record RawTask(
            short status,
            int attempts,
            int maxAttempts,
            UUID claimToken,
            Instant updatedAt,
            Instant executeAt,
            Instant claimedAt,
            Instant leaseUntil,
            Instant executionDeadline,
            Instant finishedAt,
            String lastError,
            boolean activeKeyPresent
    ) {
    }

    public record ObservedPending(RawTask row, Instant observedAt) {
    }

    public record ObservedFailed(RawTask row, Instant observedAt) {
    }

    public record ObservedSucceeded(RawTask row, Instant observedAt) {
    }

    /**
     * 默认不阻塞跨副本用例；需要观察 PROCESSING 的测试在创建任务前单独布防。
     * 监听不能在观察连接读取 token 前退出。超时不算一次正常返回，观察侧仍须等退出信号。
     */
    private static void awaitObservation(CountDownLatch entered, CountDownLatch release, CountDownLatch leaving) {
        entered.countDown();
        DualReplicaTestHarness.awaitLatch(release, Duration.ofSeconds(10), "独立连接完成领取观察");
        leaving.countDown();
    }

    public static final class ListenerGate {
        public static volatile CountDownLatch release = new CountDownLatch(0);
        public static volatile CountDownLatch entered = new CountDownLatch(1);
        public static volatile CountDownLatch returned = new CountDownLatch(1);
        public static final AtomicInteger invocations = new AtomicInteger();
        public static final AtomicReference<UUID> executionId = new AtomicReference<>();
        public static final AtomicInteger attempt = new AtomicInteger();
        public static final AtomicInteger maxAttempts = new AtomicInteger();

        private ListenerGate() {
        }

        public static void reset() {
            release = new CountDownLatch(0);
            entered = new CountDownLatch(1);
            returned = new CountDownLatch(1);
            invocations.set(0);
            executionId.set(null);
            attempt.set(0);
            maxAttempts.set(0);
        }
    }

    @DeferXType("C2_ORDER_TIMEOUT")
    public record OrderTimeoutEvent(@DeferXKey long orderId) {
    }

    @DeferXType("C2_CAP1_TIMEOUT")
    public record Cap1TimeoutEvent(@DeferXKey long orderId) {
    }

    @DeferXType("C2_NON_RETRYABLE")
    public record NonRetryableTimeoutEvent(@DeferXKey long orderId) {
    }

    @DeferXType(RETRY_SUCCESS_EVENT_TYPE)
    public record RetrySuccessEvent(@DeferXKey long orderId) {
    }

    /**
     * 切片 9：首次普通失败后按监听退避等待，第二次领取成功。
     */
    public static final class RetrySuccessGate {
        public static volatile CountDownLatch firstRelease = new CountDownLatch(0);
        public static volatile CountDownLatch secondRelease = new CountDownLatch(0);
        public static volatile CountDownLatch firstEntered = new CountDownLatch(1);
        public static volatile CountDownLatch firstReturned = new CountDownLatch(1);
        public static volatile CountDownLatch secondEntered = new CountDownLatch(1);
        public static volatile CountDownLatch secondReturned = new CountDownLatch(1);
        public static final AtomicInteger invocations = new AtomicInteger();
        public static final CopyOnWriteArrayList<UUID> executionIds = new CopyOnWriteArrayList<>();
        public static final CopyOnWriteArrayList<Integer> attempts = new CopyOnWriteArrayList<>();
        public static final CopyOnWriteArrayList<Integer> maxAttempts = new CopyOnWriteArrayList<>();

        private RetrySuccessGate() {
        }

        public static void reset() {
            firstRelease = new CountDownLatch(0);
            secondRelease = new CountDownLatch(0);
            firstEntered = new CountDownLatch(1);
            firstReturned = new CountDownLatch(1);
            secondEntered = new CountDownLatch(1);
            secondReturned = new CountDownLatch(1);
            invocations.set(0);
            executionIds.clear();
            attempts.clear();
            maxAttempts.clear();
        }
    }

    /**
     * 切片 1：普通 {@link RuntimeException} 失败。后续切片可改闸门行为。
     */
    public static class C2FailingListener {

        @Transactional
        @DeferXListener(maxAttempts = LISTENER_MAX_ATTEMPTS, initialBackoff = "20s", maxBackoff = "60s")
        public void onTimeout(OrderTimeoutEvent event, DeferXContext context) {
            ListenerGate.invocations.incrementAndGet();
            ListenerGate.executionId.set(context.executionId());
            ListenerGate.attempt.set(context.attempt());
            ListenerGate.maxAttempts.set(context.maxAttempts());
            awaitObservation(ListenerGate.entered, ListenerGate.release, ListenerGate.returned);
            throw new RuntimeException(RAW_FAILURE_MESSAGE);
        }
    }

    /**
     * 切片 2：创建时冻结 maxAttempts=1，当前全局配置仍为 5，首次普通失败应 FAILED。
     */
    public static class C2Cap1FailingListener {

        @Transactional
        @DeferXListener(maxAttempts = 1, initialBackoff = "20s", maxBackoff = "60s")
        public void onTimeout(Cap1TimeoutEvent event, DeferXContext context) {
            ListenerGate.invocations.incrementAndGet();
            ListenerGate.executionId.set(context.executionId());
            ListenerGate.attempt.set(context.attempt());
            ListenerGate.maxAttempts.set(context.maxAttempts());
            awaitObservation(ListenerGate.entered, ListenerGate.release, ListenerGate.returned);
            throw new RuntimeException(RAW_FAILURE_MESSAGE);
        }
    }

    /**
     * 切片 3：显式不可重试异常在仍有额度时也应直接 FAILED。
     */
    public static class C2NonRetryableListener {

        @Transactional
        @DeferXListener(maxAttempts = LISTENER_MAX_ATTEMPTS, initialBackoff = "20s", maxBackoff = "60s")
        public void onTimeout(NonRetryableTimeoutEvent event, DeferXContext context) {
            ListenerGate.invocations.incrementAndGet();
            ListenerGate.executionId.set(context.executionId());
            ListenerGate.attempt.set(context.attempt());
            ListenerGate.maxAttempts.set(context.maxAttempts());
            awaitObservation(ListenerGate.entered, ListenerGate.release, ListenerGate.returned);
            throw new NonRetryableDeferXException(RAW_FAILURE_MESSAGE);
        }
    }

    /**
     * 切片 9：第一次抛普通异常，第二次正常返回。
     */
    public static class C2FailThenSucceedListener {

        @Transactional
        @DeferXListener(maxAttempts = LISTENER_MAX_ATTEMPTS, initialBackoff = "20s", maxBackoff = "60s")
        public void onTimeout(RetrySuccessEvent event, DeferXContext context) {
            int n = RetrySuccessGate.invocations.incrementAndGet();
            RetrySuccessGate.executionIds.add(context.executionId());
            RetrySuccessGate.attempts.add(context.attempt());
            RetrySuccessGate.maxAttempts.add(context.maxAttempts());
            if (n == 1) {
                awaitObservation(RetrySuccessGate.firstEntered, RetrySuccessGate.firstRelease, RetrySuccessGate.firstReturned);
                throw new RuntimeException(RAW_FAILURE_MESSAGE);
            }
            awaitObservation(RetrySuccessGate.secondEntered, RetrySuccessGate.secondRelease, RetrySuccessGate.secondReturned);
        }
    }

    /** 仅在创建端注册；裁决端不再认识该类型，保留真实 schedule 产生的额度、键和载荷。 */
    @DeferXType(UNROUTED_EVENT_TYPE)
    public record RemovedRouteEvent(@DeferXKey long orderId) {
    }

    /** 创建端停用消费，裁决端的监听配置和可用路由均可不同。 */
    public static class CreationListeners {
        @DeferXListener(maxAttempts = 5, initialBackoff = "60s", maxBackoff = "60s")
        public void removed(RemovedRouteEvent event) {
            throw new AssertionError("创建端不应执行任务");
        }

        @DeferXListener(maxAttempts = 5, initialBackoff = "60s", maxBackoff = "60s")
        public void five(Cap1TimeoutEvent event) {
            throw new AssertionError("创建端不应执行任务");
        }

        @DeferXListener(maxAttempts = 1, initialBackoff = "60s", maxBackoff = "60s")
        public void one(OrderTimeoutEvent event) {
            throw new AssertionError("创建端不应执行任务");
        }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableTransactionManagement
    @EnableAutoConfiguration(exclude = {
            DataSourceAutoConfiguration.class, DataSourceTransactionManagerAutoConfiguration.class,
            JdbcTemplateAutoConfiguration.class, RedisAutoConfiguration.class,
            RedisRepositoriesAutoConfiguration.class, SqlInitializationAutoConfiguration.class
    })
    static class C2RetryApp {
        @Bean
        DataSource dataSource() {
            return beanManager.getDataSource();
        }

        @Bean
        PlatformTransactionManager transactionManager() {
            return beanManager;
        }

        @Bean
        @ConditionalOnProperty(name = "c2.creator", havingValue = "true")
        CreationListeners creationListeners() {
            return new CreationListeners();
        }

        @Bean
        @ConditionalOnProperty(name = "c2.creator", havingValue = "false")
        C2FailingListener c2FailingListener() {
            return new C2FailingListener();
        }

        @Bean
        @ConditionalOnProperty(name = "c2.creator", havingValue = "false")
        C2Cap1FailingListener c2Cap1FailingListener() {
            return new C2Cap1FailingListener();
        }

        @Bean
        C2NonRetryableListener c2NonRetryableListener() {
            return new C2NonRetryableListener();
        }

        @Bean
        @ConditionalOnProperty(name = "c2.creator", havingValue = "false")
        C2FailThenSucceedListener c2FailThenSucceedListener() {
            return new C2FailThenSucceedListener();
        }
    }
}
