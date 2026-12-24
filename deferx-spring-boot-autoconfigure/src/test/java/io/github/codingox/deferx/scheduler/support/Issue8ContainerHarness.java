package io.github.codingox.deferx.scheduler.support;

import io.github.codingox.deferx.DeferXKey;
import io.github.codingox.deferx.DeferXListener;
import io.github.codingox.deferx.DeferXScheduler;
import io.github.codingox.deferx.DeferXType;
import io.github.codingox.deferx.ScheduleResult;
import io.github.codingox.deferx.internal.worker.DeferXWorker;
import io.github.codingox.deferx.probe.AuthoritativeDdlLoader;
import io.github.codingox.deferx.probe.BaselineDatabaseContainers;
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
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.connection.RedisStandaloneConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.annotation.EnableTransactionManagement;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.JdbcDatabaseContainer;

import javax.sql.DataSource;
import java.nio.ByteBuffer;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentLinkedQueue;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #8 双库容器测试共享夹具：权威 DDL、最小 Spring 装配与独立观测连接。
 *
 * @author CodingOX
 * @since 2026-12-24
 */
public final class Issue8ContainerHarness implements AutoCloseable {

    public enum Dialect {
        MYSQL,
        POSTGRES
    }

    private static DataSource beanDataSource;

    private static final class RedisEndpoint {
        static String host;
        static int port;
    }

    private final Dialect dialect;
    private final JdbcDatabaseContainer<?> container;
    private final DriverManagerDataSource dataSource;
    private final ConfigurableApplicationContext context;
    private final DeferXScheduler scheduler;
    private final StringRedisTemplate redisObserver;
    private final LettuceConnectionFactory observerFactory;
    private final String queueKey;

    private Issue8ContainerHarness(
            Dialect dialect,
            JdbcDatabaseContainer<?> container,
            DriverManagerDataSource dataSource,
            ConfigurableApplicationContext context,
            DeferXScheduler scheduler,
            StringRedisTemplate redisObserver,
            LettuceConnectionFactory observerFactory,
            String queueKey) {
        this.dialect = dialect;
        this.container = container;
        this.dataSource = dataSource;
        this.context = context;
        this.scheduler = scheduler;
        this.redisObserver = redisObserver;
        this.observerFactory = observerFactory;
        this.queueKey = queueKey;
    }

    public static Issue8ContainerHarness start(JdbcDatabaseContainer<?> container, Dialect dialect)
            throws SQLException {
        DriverManagerDataSource dataSource = loadDdl(container, dialect);
        beanDataSource = dataSource;
        SpringApplication app = new SpringApplication(Issue8App.class);
        app.setWebApplicationType(WebApplicationType.NONE);
        ConfigurableApplicationContext context = app.run(
                "--deferx.redis.enabled=false",
                "--deferx.worker.enabled=false"
        );
        DeferXScheduler scheduler = context.getBean(DeferXScheduler.class);
        return new Issue8ContainerHarness(
                dialect, container, dataSource, context, scheduler, null, null, null);
    }

    public static Issue8ContainerHarness startWithRedis(
            JdbcDatabaseContainer<?> container,
            Dialect dialect,
            GenericContainer<?> redis,
            String prefix) throws SQLException {
        return startWithRedis(container, dialect, redis, 6379, prefix, false, null, true);
    }

    public static Issue8ContainerHarness startWithRedisWorker(
            JdbcDatabaseContainer<?> container,
            Dialect dialect,
            GenericContainer<?> redis,
            String prefix,
            Duration scanInterval) throws SQLException {
        return startWithRedisWorker(container, dialect, redis, 6379, prefix, scanInterval);
    }

    public static Issue8ContainerHarness startWithRedisWorker(
            JdbcDatabaseContainer<?> container, Dialect dialect, GenericContainer<?> redis,
            int redisPort, String prefix, Duration scanInterval) throws SQLException {
        return startWithRedis(container, dialect, redis, redisPort, prefix, true, scanInterval, true);
    }

    public Issue8ContainerHarness startReplicaWithWorker(GenericContainer<?> redis, String prefix,
            Duration scanInterval) throws SQLException {
        return startWithRedis(container, dialect, redis, 6379, prefix, true, scanInterval, false);
    }

    public static Issue8ContainerHarness startWithRedisIdentity(JdbcDatabaseContainer<?> container,
            Dialect dialect, GenericContainer<?> redis, String appName, String environment) throws SQLException {
        return startWithRedis(container, dialect, redis, 6379, "deferx:" + environment + ":" + appName,
                true, Duration.ofSeconds(30), true, "--spring.application.name=" + appName,
                "--spring.profiles.active=" + environment);
    }

    private static Issue8ContainerHarness startWithRedis(
            JdbcDatabaseContainer<?> container,
            Dialect dialect,
            GenericContainer<?> redis,
            int redisPort,
            String prefix,
            boolean workerEnabled,
            Duration scanInterval,
            boolean initializeSchema,
            String... identityArguments) throws SQLException {
        DriverManagerDataSource dataSource = initializeSchema ? loadDdl(container, dialect)
                : new DriverManagerDataSource(container.getJdbcUrl(), container.getUsername(), container.getPassword());
        RedisEndpoint.host = redis.getHost();
        RedisEndpoint.port = redis.getMappedPort(redisPort);

        RedisStandaloneConfiguration observerCfg =
                new RedisStandaloneConfiguration(RedisEndpoint.host, RedisEndpoint.port);
        LettuceConnectionFactory observerFactory = new LettuceConnectionFactory(observerCfg);
        observerFactory.afterPropertiesSet();
        StringRedisTemplate observer = new StringRedisTemplate(observerFactory);
        observer.afterPropertiesSet();

        beanDataSource = dataSource;
        SpringApplication app = new SpringApplication(Issue8RedisApp.class);
        app.setWebApplicationType(WebApplicationType.NONE);
        List<String> arguments = new ArrayList<>();
        arguments.add("--deferx.redis.enabled=true");
        if (identityArguments.length == 0) {
            arguments.add("--deferx.redis.prefix=" + prefix);
        } else {
            Collections.addAll(arguments, identityArguments);
        }
        arguments.add("--deferx.worker.enabled=" + workerEnabled);
        if (scanInterval != null) {
            arguments.add("--deferx.worker.scan-interval=" + scanInterval);
        }
        ConfigurableApplicationContext context = app.run(arguments.toArray(String[]::new));
        DeferXScheduler scheduler = context.getBean(DeferXScheduler.class);
        String queueKey = prefix + ":queue";
        if (!workerEnabled) {
            observer.delete(queueKey);
        }
        return new Issue8ContainerHarness(
                dialect, container, dataSource, context, scheduler, observer, observerFactory, queueKey);
    }

    private static DriverManagerDataSource loadDdl(JdbcDatabaseContainer<?> container, Dialect dialect)
            throws SQLException {
        DriverManagerDataSource dataSource = new DriverManagerDataSource(
                container.getJdbcUrl(), container.getUsername(), container.getPassword());
        dataSource.setDriverClassName(container.getDriverClassName());
        try (Connection conn = dataSource.getConnection()) {
            String versionSql = dialect == Dialect.MYSQL ? "SELECT VERSION()" : "SELECT version()";
            String label = dialect == Dialect.MYSQL ? "MySQL-Issue8" : "Postgres-Issue8";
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

    public DeferXScheduler scheduler() {
        return scheduler;
    }

    public DeferXWorker worker() {
        return context.getBean(DeferXWorker.class);
    }

    public List<Long> observedOrders() {
        return List.copyOf(context.getBean(Issue8Listeners.class).received);
    }

    public TransactionTemplate transactions() {
        return new TransactionTemplate(context.getBean(PlatformTransactionManager.class));
    }

    public void truncateTasks() throws SQLException {
        try (Connection conn = openIndependentConnection(); Statement stmt = conn.createStatement()) {
            stmt.execute("TRUNCATE TABLE deferx_task");
        }
        if (redisObserver != null && queueKey != null) {
            redisObserver.delete(queueKey);
        }
    }

    public Double redisScore(String member) {
        if (redisObserver == null) {
            throw new IllegalStateException("当前夹具未启用 Redis 观测");
        }
        return redisObserver.opsForZSet().score(queueKey, member);
    }

    public Set<String> redisMembersDueBy(long cutoffEpochMillis) {
        if (redisObserver == null) {
            throw new IllegalStateException("当前夹具未启用 Redis 观测");
        }
        Set<String> members = redisObserver.opsForZSet().rangeByScore(
                queueKey, Double.NEGATIVE_INFINITY, cutoffEpochMillis);
        return members == null ? Collections.emptySet() : members;
    }

    public Connection openIndependentConnection() throws SQLException {
        return DriverManager.getConnection(
                container.getJdbcUrl(), container.getUsername(), container.getPassword());
    }

    public UUID scheduleOrder(long orderId, Instant scheduledAt, String remark) {
        ScheduleResult result = scheduler.schedule(new OrderTimeoutEvent(orderId), scheduledAt, remark);
        assertThat(result).isInstanceOf(ScheduleResult.Created.class);
        return ((ScheduleResult.Created) result).taskId();
    }

    /**
     * 预置 PROCESSING 行（含租约字段与 attempts&gt;0，以满足 PG CHECK）。
     */
    public void markClaimedProcessing(UUID taskId) throws SQLException {
        Instant claimedAt = Instant.parse("2026-12-24T10:31:00Z");
        Instant leaseUntil = Instant.parse("2026-12-24T10:36:00Z");
        Instant deadline = Instant.parse("2026-12-24T10:41:00Z");
        UUID claimToken = UUID.fromString("11111111-1111-4111-8111-111111111111");
        try (Connection conn = openIndependentConnection()) {
            if (dialect == Dialect.MYSQL) {
                String sql = """
                        UPDATE deferx_task SET
                            `status` = 1, attempts = 1, claim_token = ?,
                            claimed_at = ?, lease_until = ?, execution_deadline = ?, updated_at = ?
                        WHERE id = ?
                        """;
                try (PreparedStatement ps = conn.prepareStatement(sql)) {
                    ps.setBytes(1, uuidToBytes(claimToken));
                    ps.setString(2, mysqlUtc(claimedAt));
                    ps.setString(3, mysqlUtc(leaseUntil));
                    ps.setString(4, mysqlUtc(deadline));
                    ps.setString(5, mysqlUtc(claimedAt));
                    ps.setBytes(6, uuidToBytes(taskId));
                    assertThat(ps.executeUpdate()).isEqualTo(1);
                }
                return;
            }
            String sql = """
                    UPDATE deferx_task SET
                        status = 1, attempts = 1, claim_token = ?,
                        claimed_at = ?, lease_until = ?, execution_deadline = ?, updated_at = ?
                    WHERE id = ?
                    """;
            try (PreparedStatement ps = conn.prepareStatement(sql)) {
                ps.setObject(1, claimToken);
                ps.setObject(2, utc(claimedAt));
                ps.setObject(3, utc(leaseUntil));
                ps.setObject(4, utc(deadline));
                ps.setObject(5, utc(claimedAt));
                ps.setObject(6, taskId);
                assertThat(ps.executeUpdate()).isEqualTo(1);
            }
        }
    }

    /**
     * 预置退避等待：仍为 PENDING，但 attempts&gt;0 且 execute_at 晚于 scheduled_at。
     */
    public void markBackoffPending(UUID taskId, Instant scheduledAt, Instant executeAt, int attempts)
            throws SQLException {
        if (attempts <= 0) {
            throw new IllegalArgumentException("退避等待必须 attempts>0");
        }
        Instant updatedAt = Instant.parse("2026-12-24T10:31:00Z");
        try (Connection conn = openIndependentConnection()) {
            if (dialect == Dialect.MYSQL) {
                String sql = """
                        UPDATE deferx_task SET
                            `status` = 0, attempts = ?,
                            scheduled_at = ?, execute_at = ?, updated_at = ?,
                            claim_token = NULL, claimed_at = NULL, lease_until = NULL, execution_deadline = NULL,
                            finished_at = NULL
                        WHERE id = ?
                        """;
                try (PreparedStatement ps = conn.prepareStatement(sql)) {
                    ps.setInt(1, attempts);
                    ps.setString(2, mysqlUtc(scheduledAt));
                    ps.setString(3, mysqlUtc(executeAt));
                    ps.setString(4, mysqlUtc(updatedAt));
                    ps.setBytes(5, uuidToBytes(taskId));
                    assertThat(ps.executeUpdate()).isEqualTo(1);
                }
                return;
            }
            String sql = """
                    UPDATE deferx_task SET
                        status = 0, attempts = ?,
                        scheduled_at = ?, execute_at = ?, updated_at = ?,
                        claim_token = NULL, claimed_at = NULL, lease_until = NULL, execution_deadline = NULL,
                        finished_at = NULL
                    WHERE id = ?
                    """;
            try (PreparedStatement ps = conn.prepareStatement(sql)) {
                ps.setInt(1, attempts);
                ps.setObject(2, utc(scheduledAt));
                ps.setObject(3, utc(executeAt));
                ps.setObject(4, utc(updatedAt));
                ps.setObject(5, taskId);
                assertThat(ps.executeUpdate()).isEqualTo(1);
            }
        }
    }

    /**
     * 在调用方事务连接上锁定任务行，供竞争切片持锁。
     */
    public void lockTaskForUpdate(Connection conn, UUID taskId) throws SQLException {
        String sql = dialect == Dialect.MYSQL
                ? "SELECT id FROM deferx_task WHERE id = ? FOR UPDATE"
                : "SELECT id FROM deferx_task WHERE id = ? FOR UPDATE";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            bindTaskId(ps, taskId);
            try (ResultSet rs = ps.executeQuery()) {
                assertThat(rs.next()).as("锁定时应查到任务 %s", taskId).isTrue();
            }
        }
    }

    /**
     * 在已持有行锁的连接上将任务更新为 PROCESSING，避免另开连接自锁。
     */
    public void markClaimedProcessing(Connection conn, UUID taskId) throws SQLException {
        Instant claimedAt = Instant.parse("2026-12-24T10:31:00Z");
        Instant leaseUntil = Instant.parse("2026-12-24T10:36:00Z");
        Instant deadline = Instant.parse("2026-12-24T10:41:00Z");
        UUID claimToken = UUID.fromString("11111111-1111-4111-8111-111111111111");
        if (dialect == Dialect.MYSQL) {
            String sql = """
                    UPDATE deferx_task SET
                        `status` = 1, attempts = 1, claim_token = ?,
                        claimed_at = ?, lease_until = ?, execution_deadline = ?, updated_at = ?
                    WHERE id = ?
                    """;
            try (PreparedStatement ps = conn.prepareStatement(sql)) {
                ps.setBytes(1, uuidToBytes(claimToken));
                ps.setString(2, mysqlUtc(claimedAt));
                ps.setString(3, mysqlUtc(leaseUntil));
                ps.setString(4, mysqlUtc(deadline));
                ps.setString(5, mysqlUtc(claimedAt));
                ps.setBytes(6, uuidToBytes(taskId));
                assertThat(ps.executeUpdate()).isEqualTo(1);
            }
            return;
        }
        String sql = """
                UPDATE deferx_task SET
                    status = 1, attempts = 1, claim_token = ?,
                    claimed_at = ?, lease_until = ?, execution_deadline = ?, updated_at = ?
                WHERE id = ?
                """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setObject(1, claimToken);
            ps.setObject(2, utc(claimedAt));
            ps.setObject(3, utc(leaseUntil));
            ps.setObject(4, utc(deadline));
            ps.setObject(5, utc(claimedAt));
            ps.setObject(6, taskId);
            assertThat(ps.executeUpdate()).isEqualTo(1);
        }
    }

    private void bindTaskId(PreparedStatement ps, UUID taskId) throws SQLException {
        if (dialect == Dialect.MYSQL) {
            ps.setBytes(1, uuidToBytes(taskId));
        } else {
            ps.setObject(1, taskId);
        }
    }

    /**
     * 预置保留期内终态行：写 finished_at 并释放 active_key。
     */
    public RawTask readRawTask(UUID taskId) throws SQLException {
        try (Connection conn = openIndependentConnection()) {
            if (dialect == Dialect.MYSQL) {
                String sql = """
                        SELECT `status`, active_key, attempts,
                               DATE_FORMAT(scheduled_at, '%Y-%m-%dT%H:%i:%s.%f') AS scheduled_at,
                               DATE_FORMAT(execute_at, '%Y-%m-%dT%H:%i:%s.%f') AS execute_at,
                               DATE_FORMAT(finished_at, '%Y-%m-%dT%H:%i:%s.%f') AS finished_at
                        FROM deferx_task WHERE id = ?
                        """;
                try (PreparedStatement ps = conn.prepareStatement(sql)) {
                    ps.setBytes(1, uuidToBytes(taskId));
                    try (ResultSet rs = ps.executeQuery()) {
                        assertThat(rs.next()).as("应查到任务 %s", taskId).isTrue();
                        return new RawTask(
                                rs.getShort("status"),
                                rs.getBytes("active_key"),
                                rs.getInt("attempts"),
                                parseMysqlInstant(rs.getString("scheduled_at")),
                                parseMysqlInstant(rs.getString("execute_at")),
                                parseMysqlInstant(rs.getString("finished_at"))
                        );
                    }
                }
            }
            String sql = """
                    SELECT status, active_key, attempts, scheduled_at, execute_at, finished_at
                    FROM deferx_task WHERE id = ?
                    """;
            try (PreparedStatement ps = conn.prepareStatement(sql)) {
                ps.setObject(1, taskId);
                try (ResultSet rs = ps.executeQuery()) {
                    assertThat(rs.next()).as("应查到任务 %s", taskId).isTrue();
                    return new RawTask(
                            rs.getShort("status"),
                            rs.getBytes("active_key"),
                            rs.getInt("attempts"),
                            toInstant(rs.getObject("scheduled_at", OffsetDateTime.class)),
                            toInstant(rs.getObject("execute_at", OffsetDateTime.class)),
                            toInstant(rs.getObject("finished_at", OffsetDateTime.class))
                    );
                }
            }
        }
    }

    public void markTerminal(UUID taskId, short status) throws SQLException {
        Instant finishedAt = Instant.parse("2026-12-24T10:32:00Z");
        try (Connection conn = openIndependentConnection()) {
            if (dialect == Dialect.MYSQL) {
                String sql = """
                        UPDATE deferx_task SET
                            `status` = ?, active_key = NULL, finished_at = ?, updated_at = ?,
                            claim_token = NULL, claimed_at = NULL, lease_until = NULL, execution_deadline = NULL
                        WHERE id = ?
                        """;
                try (PreparedStatement ps = conn.prepareStatement(sql)) {
                    ps.setShort(1, status);
                    ps.setString(2, mysqlUtc(finishedAt));
                    ps.setString(3, mysqlUtc(finishedAt));
                    ps.setBytes(4, uuidToBytes(taskId));
                    assertThat(ps.executeUpdate()).isEqualTo(1);
                }
                return;
            }
            String sql = """
                    UPDATE deferx_task SET
                        status = ?, active_key = NULL, finished_at = ?, updated_at = ?,
                        claim_token = NULL, claimed_at = NULL, lease_until = NULL, execution_deadline = NULL
                    WHERE id = ?
                    """;
            try (PreparedStatement ps = conn.prepareStatement(sql)) {
                ps.setShort(1, status);
                ps.setObject(2, utc(finishedAt));
                ps.setObject(3, utc(finishedAt));
                ps.setObject(4, taskId);
                assertThat(ps.executeUpdate()).isEqualTo(1);
            }
        }
    }

    private static String mysqlUtc(Instant instant) {
        return DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS").withZone(ZoneOffset.UTC).format(instant);
    }

    private static OffsetDateTime utc(Instant instant) {
        return OffsetDateTime.ofInstant(instant, ZoneOffset.UTC);
    }

    private static Instant parseMysqlInstant(String raw) {
        if (raw == null) {
            return null;
        }
        return java.time.LocalDateTime.parse(raw, DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSSSSS"))
                .toInstant(ZoneOffset.UTC);
    }

    private static Instant toInstant(OffsetDateTime value) {
        return value == null ? null : value.toInstant();
    }

    public record RawTask(
            short status,
            byte[] activeKey,
            int attempts,
            Instant scheduledAt,
            Instant executeAt,
            Instant finishedAt
    ) {
    }

    private static byte[] uuidToBytes(UUID uuid) {
        ByteBuffer buffer = ByteBuffer.allocate(16);
        buffer.putLong(uuid.getMostSignificantBits());
        buffer.putLong(uuid.getLeastSignificantBits());
        return buffer.array();
    }

    @Override
    public void close() {
        if (context != null) {
            context.close();
        }
        if (observerFactory != null) {
            observerFactory.destroy();
        }
        beanDataSource = null;
    }

    @DeferXType("ISSUE8_ORDER_TIMEOUT")
    public record OrderTimeoutEvent(@DeferXKey long orderId) {
    }

    public static class Issue8Listeners {
        private final ConcurrentLinkedQueue<Long> received = new ConcurrentLinkedQueue<>();

        @DeferXListener
        public void onTimeout(OrderTimeoutEvent event) {
            received.add(event.orderId());
        }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableTransactionManagement
    @EnableAutoConfiguration(exclude = {
            DataSourceAutoConfiguration.class, DataSourceTransactionManagerAutoConfiguration.class,
            JdbcTemplateAutoConfiguration.class, RedisAutoConfiguration.class,
            RedisRepositoriesAutoConfiguration.class, SqlInitializationAutoConfiguration.class
    })
    static class Issue8App {
        @Bean
        DataSource dataSource() {
            return beanDataSource;
        }

        @Bean
        PlatformTransactionManager transactionManager(DataSource ds) {
            return new DataSourceTransactionManager(ds);
        }

        @Bean
        Issue8Listeners issue8Listeners() {
            return new Issue8Listeners();
        }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableTransactionManagement
    @EnableAutoConfiguration(exclude = {
            DataSourceAutoConfiguration.class, DataSourceTransactionManagerAutoConfiguration.class,
            JdbcTemplateAutoConfiguration.class, RedisAutoConfiguration.class,
            RedisRepositoriesAutoConfiguration.class, SqlInitializationAutoConfiguration.class
    })
    static class Issue8RedisApp {
        @Bean
        DataSource dataSource() {
            return beanDataSource;
        }

        @Bean
        PlatformTransactionManager transactionManager(DataSource ds) {
            return new DataSourceTransactionManager(ds);
        }

        @Bean
        RedisConnectionFactory redisConnectionFactory() {
            RedisStandaloneConfiguration cfg = new RedisStandaloneConfiguration(
                    RedisEndpoint.host, RedisEndpoint.port);
            LettuceConnectionFactory factory = new LettuceConnectionFactory(cfg);
            factory.afterPropertiesSet();
            return factory;
        }

        @Bean
        Issue8Listeners issue8Listeners() {
            return new Issue8Listeners();
        }
    }
}
