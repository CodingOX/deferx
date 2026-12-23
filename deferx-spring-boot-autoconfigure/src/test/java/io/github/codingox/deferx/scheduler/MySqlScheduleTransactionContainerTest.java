package io.github.codingox.deferx.scheduler;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import io.github.codingox.deferx.DeferXKey;
import io.github.codingox.deferx.DeferXListener;
import io.github.codingox.deferx.DeferXScheduler;
import io.github.codingox.deferx.DeferXType;
import io.github.codingox.deferx.ScheduleResult;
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
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.jdbc.datasource.TransactionAwareDataSourceProxy;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.annotation.EnableTransactionManagement;
import org.springframework.transaction.annotation.Transactional;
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
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * MySQL 5.7.44 真实事务贯通（提交、回滚、独立提交）、私有 Jackson 隔离与时间/文本边界验收测试。
 *
 * @author CodingOX
 * @since 2026-12-23
 */
@Tag("container")
@Timeout(60)
class MySqlScheduleTransactionContainerTest {

    private static final DateTimeFormatter MYSQL_RAW_UTC =
            DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSSSSS");

    private static MySQLContainer<?> container;
    private static DriverManagerDataSource dataSource;
    private static ConfigurableApplicationContext context;
    private static OrderTimeoutService orderService;
    private static DeferXScheduler deferX;

    @BeforeAll
    @Timeout(240)
    static void startUp() throws SQLException {
        container = BaselineDatabaseContainers.newMySqlContainer();
        container.start();

        dataSource = new DriverManagerDataSource(
                container.getJdbcUrl(), container.getUsername(), container.getPassword());
        dataSource.setDriverClassName(container.getDriverClassName());

        try (Connection conn = dataSource.getConnection()) {
            BaselineDatabaseContainers.DatabaseMetadataSnapshot snap =
                    BaselineDatabaseContainers.inspect(container, conn, "SELECT VERSION()");
            System.out.println(snap.formatForLog("MySQL-ScheduleTx", AuthoritativeDdlLoader.MYSQL_DDL_RELATIVE_PATH));
            AuthoritativeDdlLoader.execute(conn, AuthoritativeDdlLoader.resolveMySqlDdlPath());
            try (Statement stmt = conn.createStatement()) {
                stmt.execute("""
                        CREATE TABLE demo_orders (
                            order_id BIGINT NOT NULL PRIMARY KEY,
                            deadline DATETIME(3) NOT NULL
                        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4
                        """);
            }
        }

        DbHolder.dataSource = dataSource;
        SpringApplication app = new SpringApplication(MySqlDemoApp.class);
        app.setWebApplicationType(WebApplicationType.NONE);
        context = app.run("--deferx.redis.enabled=false", "--deferx.worker.enabled=false");
        orderService = context.getBean(OrderTimeoutService.class);
        deferX = context.getBean(DeferXScheduler.class);
    }

    @AfterAll
    static void tearDown() {
        if (context != null) {
            context.close();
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
    void shouldCommitOrderAndTaskTogetherAndIsolatePrivateJacksonFromWebSnakeCaseMapper() throws SQLException {
        Instant deadline = Instant.parse("2026-12-23T12:34:56.123Z");
        UUID taskId = orderService.createOrderAndSchedule(10001L, deadline, "超时关单");

        assertThat(taskId.version()).isEqualTo(7);
        assertThat(taskId.variant()).isEqualTo(2);

        try (Connection observer = openIndependentConnection()) {
            assertThat(countOrder(observer, 10001L)).isEqualTo(1);
            TaskRow row = readTaskById(observer, taskId);
            assertThat(row.eventType()).isEqualTo("ORDER_TIMEOUT");
            assertThat(row.businessKey()).isEqualTo("10001");
            assertThat(row.activeKey()).isEqualTo("10001".getBytes(StandardCharsets.UTF_8));
            assertThat(row.payload()).contains("\"orderId\":10001").doesNotContain("order_id");
            assertThat(row.remark()).isEqualTo("超时关单");
            assertThat(row.status()).isZero();
            assertThat(row.attempts()).isZero();
            assertThat(row.maxAttempts()).isEqualTo(5);
            assertThat(row.scheduledAtRaw()).isEqualTo("2026-12-23T12:34:56.123000");
            assertThat(row.executeAtRaw()).isEqualTo("2026-12-23T12:34:56.123000");
            assertThat(row.claimTokenIsNull()).isTrue();
            assertThat(row.claimedAtIsNull()).isTrue();
            assertThat(row.leaseUntilIsNull()).isTrue();
            assertThat(row.executionDeadlineIsNull()).isTrue();
            assertThat(row.lastErrorIsNull()).isTrue();
            assertThat(row.finishedAtIsNull()).isTrue();
            assertThat(Duration.between(row.createdAt(), Instant.now()).abs()).isLessThan(Duration.ofMinutes(2));
        }
    }

    @Test
    void shouldRollbackTaskTogetherWithOuterBusinessTransaction() throws SQLException {
        Instant deadline = Instant.parse("2026-12-23T13:00:00Z");

        assertThatThrownBy(() -> orderService.createOrderThenFail(10002L, deadline))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("模拟业务回滚");

        try (Connection observer = openIndependentConnection()) {
            assertThat(countOrder(observer, 10002L)).isZero();
            assertThat(countAllTasks(observer)).isZero();
        }
    }

    @Test
    void shouldCommitIndependentlyWithoutOuterTransactionIncludingKeylessAndOverriddenRetryEvent() throws SQLException {
        Instant eventTime = Instant.parse("2026-12-23T15:00:00.000Z");
        ScheduleResult result = deferX.schedule(new KeylessNoticeEvent("hello", eventTime), eventTime, null);
        assertThat(result).isInstanceOf(ScheduleResult.Created.class);
        UUID taskId = ((ScheduleResult.Created) result).taskId();

        try (Connection observer = openIndependentConnection()) {
            TaskRow row = readTaskById(observer, taskId);
            assertThat(row.eventType()).isEqualTo("KEYLESS_NOTICE");
            assertThat(row.businessKey()).isNull();
            assertThat(row.activeKey()).isNull();
            // 私有 Jackson 输出 ISO-8601 文本而非时间戳，且不受全局 SNAKE_CASE 影响
            assertThat(row.payload()).contains("\"createdAt\":\"2026-12-23T15:00:00Z\"");
            // 监听覆盖了 maxAttempts = 3
            assertThat(row.maxAttempts()).isEqualTo(3);
            assertThat(row.remark()).isNull();
        }
    }

    @Test
    void shouldRoundTripTimeWindowEndpointsAndRoundSubMillisecondsUpInUtc() throws SQLException {
        UUID minTask = createdId(deferX.schedule(new OrderTimeoutEvent(20001L), Instant.parse("1000-01-01T00:00:00Z")));
        UUID maxTask = createdId(deferX.schedule(new OrderTimeoutEvent(20002L), Instant.parse("9999-12-31T23:59:59Z")));
        UUID beforeMaxTask = createdId(deferX.schedule(new OrderTimeoutEvent(20003L), Instant.parse("9999-12-31T23:59:58.999999999Z")));
        UUID subMsTask = createdId(deferX.schedule(new OrderTimeoutEvent(20004L), Instant.parse("2026-12-23T12:34:56.123000001Z")));
        UUID exactMsTask = createdId(deferX.schedule(new OrderTimeoutEvent(20005L), Instant.parse("2026-12-23T12:34:56.123Z")));
        UUID pastTask = createdId(deferX.schedule(new OrderTimeoutEvent(20006L), Instant.parse("2020-01-01T00:00:00Z")));

        try (Connection observer = openIndependentConnection()) {
            assertThat(readTaskById(observer, minTask).scheduledAtRaw()).isEqualTo("1000-01-01T00:00:00.000000");
            assertThat(readTaskById(observer, maxTask).scheduledAtRaw()).isEqualTo("9999-12-31T23:59:59.000000");
            assertThat(readTaskById(observer, beforeMaxTask).scheduledAtRaw()).isEqualTo("9999-12-31T23:59:59.000000");
            assertThat(readTaskById(observer, subMsTask).scheduledAtRaw()).isEqualTo("2026-12-23T12:34:56.124000");
            assertThat(readTaskById(observer, exactMsTask).scheduledAtRaw()).isEqualTo("2026-12-23T12:34:56.123000");
            assertThat(readTaskById(observer, pastTask).scheduledAtRaw()).isEqualTo("2020-01-01T00:00:00.000000");
        }
    }

    @Test
    void shouldSupportZeroAndPositiveDurationAndRejectOverflowWithoutWriting() throws SQLException {
        Instant dbBefore = queryDbNowUtc();
        UUID zeroTask = createdId(deferX.schedule(new OrderTimeoutEvent(30001L), Duration.ZERO));
        UUID delayTask = createdId(deferX.schedule(new OrderTimeoutEvent(30002L), Duration.ofMinutes(15)));
        Instant dbAfter = queryDbNowUtc();

        try (Connection observer = openIndependentConnection()) {
            TaskRow zeroRow = readTaskById(observer, zeroTask);
            assertThat(zeroRow.scheduledAt()).isBetween(dbBefore, dbAfter.plusSeconds(1));

            TaskRow delayRow = readTaskById(observer, delayTask);
            assertThat(delayRow.scheduledAt()).isBetween(
                    dbBefore.plus(Duration.ofMinutes(15)),
                    dbAfter.plus(Duration.ofMinutes(15)).plusSeconds(1)
            );
        }

        int beforeCount;
        try (Connection observer = openIndependentConnection()) {
            beforeCount = countAllTasks(observer);
        }

        assertThatThrownBy(() -> deferX.schedule(new OrderTimeoutEvent(30003L), Duration.ofNanos(-1)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> deferX.schedule(new OrderTimeoutEvent(30004L), Duration.ofSeconds(Long.MAX_VALUE)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> deferX.schedule(new OrderTimeoutEvent(30005L), Duration.ofDays(10_000_000L)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> deferX.schedule(new OrderTimeoutEvent(30006L), Instant.parse("0999-12-31T23:59:59.999999999Z")))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> deferX.schedule(new OrderTimeoutEvent(30007L), Instant.parse("9999-12-31T23:59:59.000000001Z")))
                .isInstanceOf(IllegalArgumentException.class);

        try (Connection observer = openIndependentConnection()) {
            assertThat(countAllTasks(observer)).isEqualTo(beforeCount);
        }
    }

    @Test
    void shouldPreserveLiteralBackslashU0000AndTruncateRemarkByCodePointsWithoutSplittingSurrogatePairs() throws SQLException {
        Instant deadline = Instant.parse("2026-12-23T16:00:00Z");
        // 前 254 个 'a' + 1 个补充平面 emoji（占 2 个 UTF-16 char）+ 多余字符
        String emoji = "\uD83D\uDE80";
        String remark = "a".repeat(254) + emoji + "TAIL\\u0000";
        UUID taskId = createdId(deferX.schedule(new OrderTimeoutEvent(40001L), deadline, remark));

        UUID literalTask = createdId(deferX.schedule(new StringKeyEvent("k-\\u0000"), deadline, "字面\\u0000"));

        try (Connection observer = openIndependentConnection()) {
            TaskRow row = readTaskById(observer, taskId);
            assertThat(row.remark().codePointCount(0, row.remark().length())).isEqualTo(255);
            assertThat(row.remark()).isEqualTo("a".repeat(254) + emoji);

            TaskRow litRow = readTaskById(observer, literalTask);
            assertThat(litRow.businessKey()).isEqualTo("k-\\u0000");
            assertThat(litRow.remark()).isEqualTo("字面\\u0000");
        }
    }

    @Test
    void shouldRoundTripEmptyStringKeyAndZeroLongKey() throws SQLException {
        Instant deadline = Instant.parse("2026-12-23T17:00:00Z");
        UUID emptyKeyTask = createdId(deferX.schedule(new StringKeyEvent(""), deadline));
        UUID zeroKeyTask = createdId(deferX.schedule(new OrderTimeoutEvent(0L), deadline));

        try (Connection observer = openIndependentConnection()) {
            TaskRow emptyRow = readTaskById(observer, emptyKeyTask);
            assertThat(emptyRow.businessKey()).isEqualTo("");
            assertThat(emptyRow.activeKey()).isNotNull().isEmpty();

            TaskRow zeroRow = readTaskById(observer, zeroKeyTask);
            assertThat(zeroRow.businessKey()).isEqualTo("0");
            assertThat(zeroRow.activeKey()).isEqualTo("0".getBytes(StandardCharsets.UTF_8));
        }
    }

    @Test
    void shouldNotMarkOuterTransactionRollbackOnlyWhenDurationOverflowsAndIsCaught() throws SQLException {
        Instant deadline = Instant.parse("2026-12-23T18:00:00Z");
        orderService.createOrderAndCatchDurationOverflow(50001L, deadline);

        try (Connection observer = openIndependentConnection()) {
            assertThat(countOrder(observer, 50001L)).isEqualTo(1);
            assertThat(countAllTasks(observer)).isZero();
        }
    }

    @Test
    void shouldCommitAndRollbackWithTransactionAwareDataSourceProxy() throws SQLException {
        SpringApplication proxyApp = new SpringApplication(MySqlProxyDemoApp.class);
        proxyApp.setWebApplicationType(WebApplicationType.NONE);
        try (ConfigurableApplicationContext proxyCtx = proxyApp.run("--deferx.redis.enabled=false", "--deferx.worker.enabled=false")) {
            OrderTimeoutService proxyOrderService = proxyCtx.getBean(OrderTimeoutService.class);
            Instant deadline = Instant.parse("2026-12-23T19:00:00Z");

            UUID committedId = proxyOrderService.createOrderAndSchedule(60001L, deadline, "代理提交");
            assertThatThrownBy(() -> proxyOrderService.createOrderThenFail(60002L, deadline))
                    .isInstanceOf(IllegalStateException.class);

            try (Connection observer = openIndependentConnection()) {
                assertThat(countOrder(observer, 60001L)).isEqualTo(1);
                assertThat(readTaskById(observer, committedId).businessKey()).isEqualTo("60001");
                assertThat(countOrder(observer, 60002L)).isZero();
                assertThat(countAllTasks(observer)).isEqualTo(1);
            }
        }
    }

    private static UUID createdId(ScheduleResult result) {
        assertThat(result).isInstanceOf(ScheduleResult.Created.class);
        return ((ScheduleResult.Created) result).taskId();
    }

    private static Connection openIndependentConnection() throws SQLException {
        return DriverManager.getConnection(container.getJdbcUrl(), container.getUsername(), container.getPassword());
    }

    private static Instant queryDbNowUtc() throws SQLException {
        try (Connection conn = openIndependentConnection();
             Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT DATE_FORMAT(UTC_TIMESTAMP(3), '%Y-%m-%dT%H:%i:%s.%f')")) {
            rs.next();
            return LocalDateTime.parse(rs.getString(1), MYSQL_RAW_UTC).toInstant(ZoneOffset.UTC);
        }
    }

    private static int countOrder(Connection conn, long orderId) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("SELECT COUNT(*) FROM demo_orders WHERE order_id = ?")) {
            ps.setLong(1, orderId);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getInt(1);
            }
        }
    }

    private static int countAllTasks(Connection conn) throws SQLException {
        try (Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT COUNT(*) FROM deferx_task")) {
            rs.next();
            return rs.getInt(1);
        }
    }

    private static TaskRow readTaskById(Connection conn, UUID taskId) throws SQLException {
        String sql = """
                SELECT event_type, business_key, active_key, payload, remark,
                       `status`, attempts, max_attempts,
                       DATE_FORMAT(scheduled_at, '%Y-%m-%dT%H:%i:%s.%f') AS scheduled_at_raw,
                       DATE_FORMAT(execute_at, '%Y-%m-%dT%H:%i:%s.%f') AS execute_at_raw,
                       DATE_FORMAT(created_at, '%Y-%m-%dT%H:%i:%s.%f') AS created_at_raw,
                       claim_token, claimed_at, lease_until, execution_deadline, last_error, finished_at
                FROM deferx_task WHERE id = ?
                """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setBytes(1, uuidToBytes(taskId));
            try (ResultSet rs = ps.executeQuery()) {
                assertThat(rs.next()).as("独立连接应查到任务 %s", taskId).isTrue();
                String scheduledRaw = rs.getString("scheduled_at_raw");
                String createdRaw = rs.getString("created_at_raw");
                return new TaskRow(
                        new String(rs.getBytes("event_type"), StandardCharsets.UTF_8),
                        rs.getString("business_key"),
                        rs.getBytes("active_key"),
                        rs.getString("payload"),
                        rs.getString("remark"),
                        rs.getShort("status"),
                        rs.getInt("attempts"),
                        rs.getInt("max_attempts"),
                        scheduledRaw,
                        rs.getString("execute_at_raw"),
                        LocalDateTime.parse(scheduledRaw, MYSQL_RAW_UTC).toInstant(ZoneOffset.UTC),
                        LocalDateTime.parse(createdRaw, MYSQL_RAW_UTC).toInstant(ZoneOffset.UTC),
                        rs.getBytes("claim_token") == null,
                        rs.getObject("claimed_at") == null,
                        rs.getObject("lease_until") == null,
                        rs.getObject("execution_deadline") == null,
                        rs.getString("last_error") == null,
                        rs.getObject("finished_at") == null
                );
            }
        }
    }

    private static byte[] uuidToBytes(UUID uuid) {
        ByteBuffer buf = ByteBuffer.allocate(16);
        buf.putLong(uuid.getMostSignificantBits());
        buf.putLong(uuid.getLeastSignificantBits());
        return buf.array();
    }

    record TaskRow(
            String eventType,
            String businessKey,
            byte[] activeKey,
            String payload,
            String remark,
            short status,
            int attempts,
            int maxAttempts,
            String scheduledAtRaw,
            String executeAtRaw,
            Instant scheduledAt,
            Instant createdAt,
            boolean claimTokenIsNull,
            boolean claimedAtIsNull,
            boolean leaseUntilIsNull,
            boolean executionDeadlineIsNull,
            boolean lastErrorIsNull,
            boolean finishedAtIsNull
    ) {}

    static final class DbHolder {
        static DataSource dataSource;
    }

    @DeferXType("ORDER_TIMEOUT")
    record OrderTimeoutEvent(@DeferXKey long orderId) {}

    @DeferXType("KEYLESS_NOTICE")
    record KeylessNoticeEvent(String message, Instant createdAt) {}

    @DeferXType("STRING_KEY")
    record StringKeyEvent(@DeferXKey String key) {}

    public static class OrderTimeoutService {
        private final JdbcTemplate jdbcTemplate;
        private final DeferXScheduler deferX;

        public OrderTimeoutService(DataSource dataSource, DeferXScheduler deferX) {
            this.jdbcTemplate = new JdbcTemplate(dataSource);
            this.deferX = deferX;
        }

        @Transactional
        public UUID createOrderAndSchedule(long orderId, Instant deadline, String remark) {
            jdbcTemplate.update(
                    "INSERT INTO demo_orders (order_id, deadline) VALUES (?, ?)",
                    orderId,
                    DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS").withZone(ZoneOffset.UTC).format(deadline)
            );
            ScheduleResult result = deferX.schedule(new OrderTimeoutEvent(orderId), deadline, remark);
            if (result instanceof ScheduleResult.Created created) {
                return created.taskId();
            }
            throw new IllegalStateException("预期 Created");
        }

        @Transactional
        public void createOrderThenFail(long orderId, Instant deadline) {
            createOrderAndSchedule(orderId, deadline, "待回滚");
            throw new IllegalStateException("模拟业务回滚");
        }

        @Transactional
        public void createOrderAndCatchDurationOverflow(long orderId, Instant deadline) {
            jdbcTemplate.update(
                    "INSERT INTO demo_orders (order_id, deadline) VALUES (?, ?)",
                    orderId,
                    DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS").withZone(ZoneOffset.UTC).format(deadline)
            );
            try {
                deferX.schedule(new OrderTimeoutEvent(orderId), Duration.ofSeconds(Long.MAX_VALUE));
                throw new AssertionError("预期溢出抛出 IllegalArgumentException");
            } catch (IllegalArgumentException expected) {
                // 预期捕获非法延迟参数异常，外层业务事务应仍能正常提交
            }
        }

        @DeferXListener
        public void onTimeout(OrderTimeoutEvent event) {}

        @DeferXListener(maxAttempts = 3)
        public void onNotice(KeylessNoticeEvent event) {}

        @DeferXListener
        public void onStringKey(StringKeyEvent event) {}
    }

    @Configuration(proxyBeanMethods = false)
    @EnableTransactionManagement
    @EnableAutoConfiguration(exclude = {
            DataSourceAutoConfiguration.class, DataSourceTransactionManagerAutoConfiguration.class,
            JdbcTemplateAutoConfiguration.class, RedisAutoConfiguration.class,
            RedisRepositoriesAutoConfiguration.class, SqlInitializationAutoConfiguration.class
    })
    static class MySqlDemoApp {
        @Bean DataSource dataSource() { return DbHolder.dataSource; }
        @Bean PlatformTransactionManager transactionManager(DataSource ds) { return new DataSourceTransactionManager(ds); }
        @Bean ObjectMapper webObjectMapper() {
            return new ObjectMapper().setPropertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE);
        }
        @Bean OrderTimeoutService orderTimeoutService(DataSource ds, DeferXScheduler deferX) {
            return new OrderTimeoutService(ds, deferX);
        }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableTransactionManagement
    @EnableAutoConfiguration(exclude = {
            DataSourceAutoConfiguration.class, DataSourceTransactionManagerAutoConfiguration.class,
            JdbcTemplateAutoConfiguration.class, RedisAutoConfiguration.class,
            RedisRepositoriesAutoConfiguration.class, SqlInitializationAutoConfiguration.class
    })
    static class MySqlProxyDemoApp {
        @Bean DataSource dataSource() { return new TransactionAwareDataSourceProxy(DbHolder.dataSource); }
        @Bean PlatformTransactionManager transactionManager() { return new DataSourceTransactionManager(DbHolder.dataSource); }
        @Bean OrderTimeoutService orderTimeoutService(DataSource ds, DeferXScheduler deferX) {
            return new OrderTimeoutService(ds, deferX);
        }
    }
}
