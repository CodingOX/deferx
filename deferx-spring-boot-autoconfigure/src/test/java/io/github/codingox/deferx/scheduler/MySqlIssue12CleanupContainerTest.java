package io.github.codingox.deferx.scheduler;

import io.github.codingox.deferx.DeferXListener;
import io.github.codingox.deferx.DeferXScheduler;
import io.github.codingox.deferx.DeferXType;
import io.github.codingox.deferx.ScheduleResult;
import io.github.codingox.deferx.internal.cleanup.DeferXCleanup;
import io.github.codingox.deferx.internal.jdbc.DeferXTaskRepository;
import io.github.codingox.deferx.internal.worker.DeferXWorker;
import io.github.codingox.deferx.probe.AuthoritativeDdlLoader;
import io.github.codingox.deferx.probe.BaselineDatabaseContainers;
import io.github.codingox.deferx.scheduler.support.CleanupFixtureWriter;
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
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.annotation.EnableTransactionManagement;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.containers.MySQLContainer;

import javax.sql.DataSource;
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
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 工单 #12：MySQL 5.7.44 按终态分批清理，不删除活跃任务。
 *
 * @author CodingOX
 * @since 2026-12-24
 */
@Tag("container")
@Timeout(90)
class MySqlIssue12CleanupContainerTest {

    private static final DateTimeFormatter MYSQL_UTC =
            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS").withZone(ZoneOffset.UTC);
    private static final CleanupFixtureWriter.Dialect DIALECT = CleanupFixtureWriter.Dialect.MYSQL;
    private static final Instant BASE_TIME = Instant.parse("2020-01-01T00:00:00Z");

    private static MySQLContainer<?> container;
    private static DriverManagerDataSource dataSource;
    private static ConfigurableApplicationContext context;
    private static DeferXCleanup cleanup;
    private static DeferXTaskRepository taskRepository;
    private static DeferXScheduler scheduler;

    @BeforeAll
    @Timeout(240)
    static void startUp() throws SQLException {
        container = BaselineDatabaseContainers.newMySqlContainer();
        container.start();
        dataSource = new DriverManagerDataSource(
                container.getJdbcUrl(), container.getUsername(), container.getPassword());
        dataSource.setDriverClassName(container.getDriverClassName());
        try (Connection conn = dataSource.getConnection()) {
            AuthoritativeDdlLoader.execute(conn, AuthoritativeDdlLoader.resolveMySqlDdlPath());
        }
        DbHolder.dataSource = dataSource;
        SpringApplication app = new SpringApplication(MySqlCleanupApp.class);
        app.setWebApplicationType(WebApplicationType.NONE);
        context = app.run(
                "--deferx.redis.enabled=false",
                "--deferx.worker.enabled=false",
                "--deferx.cleanup.enabled=true",
                "--deferx.cleanup.interval=1h",
                "--deferx.cleanup.success-retention=1h",
                "--deferx.cleanup.cancelled-retention=1h",
                "--deferx.cleanup.failed-retention=never"
        );
        cleanup = context.getBean(DeferXCleanup.class);
        taskRepository = context.getBean(DeferXTaskRepository.class);
        scheduler = context.getBean(DeferXScheduler.class);
        assertThat(context.getBean(DeferXWorker.class).isRunning()).isFalse();
        assertThat(cleanup.isRunning()).isTrue();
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
    void truncate() throws SQLException {
        try (Connection conn = openIndependent(); Statement stmt = conn.createStatement()) {
            stmt.execute("TRUNCATE TABLE deferx_task");
        }
    }

    @Test
    void shouldDeleteExpiredTerminalsKeepActiveNeverFailedEqualCutoffAndRetryPending() throws SQLException {
        Instant now = taskRepository.queryDbNow();
        Instant cutoff = now.minus(Duration.ofHours(1));
        UUID expiredSuccess = UUID.randomUUID();
        UUID recentSuccess = UUID.randomUUID();
        UUID equalSuccess = UUID.randomUUID();
        UUID expiredCancelled = UUID.randomUUID();
        UUID expiredFailed = UUID.randomUUID();
        UUID pending = UUID.randomUUID();
        UUID processing = UUID.randomUUID();
        UUID retryPending = UUID.randomUUID();
        try (Connection conn = openIndependent()) {
            CleanupFixtureWriter.insert(conn, DIALECT, expiredSuccess, DeferXTaskRepository.STATUS_SUCCESS,
                    BASE_TIME, cutoff.minusSeconds(5), 1);
            CleanupFixtureWriter.insert(conn, DIALECT, recentSuccess, DeferXTaskRepository.STATUS_SUCCESS,
                    BASE_TIME, now.minusSeconds(30), 1);
            CleanupFixtureWriter.insert(conn, DIALECT, equalSuccess, DeferXTaskRepository.STATUS_SUCCESS,
                    BASE_TIME, cutoff, 1);
            CleanupFixtureWriter.insert(conn, DIALECT, expiredCancelled, DeferXTaskRepository.STATUS_CANCELLED,
                    BASE_TIME, cutoff.minusSeconds(5), 0);
            CleanupFixtureWriter.insert(conn, DIALECT, expiredFailed, DeferXTaskRepository.STATUS_FAILED,
                    BASE_TIME, cutoff.minus(Duration.ofDays(40)), 5);
            CleanupFixtureWriter.insert(conn, DIALECT, pending, DeferXTaskRepository.STATUS_PENDING,
                    BASE_TIME, null, 0);
            CleanupFixtureWriter.insert(conn, DIALECT, processing, DeferXTaskRepository.STATUS_PROCESSING,
                    BASE_TIME, null, 1, UUID.randomUUID());
            CleanupFixtureWriter.insert(conn, DIALECT, retryPending, DeferXTaskRepository.STATUS_PENDING,
                    BASE_TIME, null, 2);
        }

        // 等于 cutoff 只按同一截止时间核验，不走 runOnce 的新 DB 时钟
        assertThat(taskRepository.listFinishedIds(DeferXTaskRepository.STATUS_SUCCESS, cutoff, 32))
                .containsExactly(expiredSuccess);
        assertThat(taskRepository.deleteFinished(List.of(equalSuccess), DeferXTaskRepository.STATUS_SUCCESS, cutoff))
                .isZero();

        int deleted = cleanup.runOnce();
        assertThat(deleted).isGreaterThanOrEqualTo(2);
        assertThat(cleanup.lastQueriedStatuses())
                .containsExactly(DeferXTaskRepository.STATUS_SUCCESS, DeferXTaskRepository.STATUS_CANCELLED);
        assertThat(exists(expiredSuccess)).isFalse();
        assertThat(exists(expiredCancelled)).isFalse();
        assertThat(exists(recentSuccess)).isTrue();
        assertThat(exists(expiredFailed)).isTrue();
        assertThat(exists(pending)).isTrue();
        assertThat(exists(processing)).isTrue();
        assertThat(exists(retryPending)).isTrue();
        assertThat(finishedAt(retryPending)).isNull();
    }

    @Test
    void shouldCapListQueriesAtInternalBatchAndRoundLimits() throws SQLException {
        Instant finishedAt = taskRepository.queryDbNow().minus(Duration.ofHours(2));
        try (Connection conn = openIndependent()) {
            for (int i = 0; i < 40; i++) {
                CleanupFixtureWriter.insert(conn, DIALECT, UUID.randomUUID(),
                        DeferXTaskRepository.STATUS_SUCCESS, BASE_TIME, finishedAt, 1);
            }
        }
        assertThat(cleanup.runOnce()).isEqualTo(40);
        // 剩余不足一批时仍按内部上限请求 LIMIT 32，用返回行数 < want 停轮，不先 COUNT。
        assertThat(cleanup.lastListLimits()).isNotEmpty();
        assertThat(cleanup.lastListLimits().get(0)).isEqualTo(DeferXCleanup.INTERNAL_BATCH_LIMIT);
        assertThat(cleanup.lastListLimits())
                .allMatch(limit -> limit > 0 && limit <= DeferXCleanup.INTERNAL_BATCH_LIMIT);
        assertThat(countStatus(DeferXTaskRepository.STATUS_SUCCESS)).isZero();

        try (Connection conn = openIndependent()) {
            for (int i = 0; i < DeferXCleanup.INTERNAL_ROUND_LIMIT + 4; i++) {
                CleanupFixtureWriter.insert(conn, DIALECT, UUID.randomUUID(),
                        DeferXTaskRepository.STATUS_SUCCESS, BASE_TIME, finishedAt, 1);
            }
        }
        assertThat(cleanup.runOnce()).isEqualTo(DeferXCleanup.INTERNAL_ROUND_LIMIT);
        assertThat(countStatus(DeferXTaskRepository.STATUS_SUCCESS)).isEqualTo(4);
        assertThat(cleanup.runOnce()).isEqualTo(4);
        assertThat(countStatus(DeferXTaskRepository.STATUS_SUCCESS)).isZero();
    }

    @Test
    void shouldUseFinishedIndexAndAllowConcurrentDeleteToAffectZeroRows() throws SQLException {
        Instant finishedAt = taskRepository.queryDbNow().minus(Duration.ofHours(2));
        Instant cutoff = taskRepository.queryDbNow().minus(Duration.ofHours(1));
        List<UUID> ids = new ArrayList<>();
        try (Connection conn = openIndependent()) {
            for (int i = 0; i < 8; i++) {
                UUID id = UUID.randomUUID();
                ids.add(id);
                CleanupFixtureWriter.insert(conn, DIALECT, id,
                        DeferXTaskRepository.STATUS_SUCCESS, BASE_TIME, finishedAt, 1);
            }
        }
        String plan = explainCleanupSelect(cutoff);
        System.out.println("MySQL-Issue12-EXPLAIN\n" + plan);
        assertThat(plan).contains("idx_deferx_task_finished");

        int first = taskRepository.deleteFinished(ids, DeferXTaskRepository.STATUS_SUCCESS, cutoff);
        int second = taskRepository.deleteFinished(ids, DeferXTaskRepository.STATUS_SUCCESS, cutoff);
        assertThat(first).isEqualTo(8);
        assertThat(second).isZero();

        try (Connection conn = openIndependent()) {
            for (int i = 0; i < 10; i++) {
                CleanupFixtureWriter.insert(conn, DIALECT, UUID.randomUUID(),
                        DeferXTaskRepository.STATUS_CANCELLED, BASE_TIME, finishedAt, 0);
            }
        }
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            Callable<Integer> task = () -> cleanup.runOnce();
            Future<Integer> a = pool.submit(task);
            Future<Integer> b = pool.submit(task);
            int total = a.get() + b.get();
            assertThat(total).isEqualTo(10);
            assertThat(countStatus(DeferXTaskRepository.STATUS_CANCELLED)).isZero();
        } catch (Exception ex) {
            throw new IllegalStateException(ex);
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void shouldWriteFinishedAtAtomicallyAndLeaveRetryPendingWithoutFinishedAt() throws SQLException {
        UUID successId = UUID.randomUUID();
        UUID successToken = UUID.randomUUID();
        UUID rollbackId = UUID.randomUUID();
        UUID rollbackToken = UUID.randomUUID();
        UUID failedId = UUID.randomUUID();
        UUID failedToken = UUID.randomUUID();
        Instant now = BASE_TIME;
        try (Connection conn = openIndependent()) {
            CleanupFixtureWriter.insert(conn, DIALECT, successId, DeferXTaskRepository.STATUS_PROCESSING,
                    now, null, 1, successToken);
            CleanupFixtureWriter.insert(conn, DIALECT, rollbackId, DeferXTaskRepository.STATUS_PROCESSING,
                    now, null, 1, rollbackToken);
            CleanupFixtureWriter.insert(conn, DIALECT, failedId, DeferXTaskRepository.STATUS_PROCESSING,
                    now, null, 5, failedToken);
        }
        // 租约未过期的 FAILED 路径：先把 lease_until 写成已过期再 markExpiredFailed
        try (Connection conn = openIndependent();
             PreparedStatement ps = conn.prepareStatement(
                     "UPDATE deferx_task SET lease_until = ? WHERE id = ?")) {
            ps.setString(1, MYSQL_UTC.format(now));
            ps.setBytes(2, CleanupFixtureWriter.uuidToBytes(failedId));
            assertThat(ps.executeUpdate()).isEqualTo(1);
        }

        TransactionTemplate tx = new TransactionTemplate(context.getBean(PlatformTransactionManager.class));
        tx.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        tx.executeWithoutResult(status -> {
            assertThat(taskRepository.markSuccess(successId, successToken, taskRepository.queryDbNow())).isTrue();
        });
        assertThat(statusOf(successId)).isEqualTo(DeferXTaskRepository.STATUS_SUCCESS);
        assertThat(finishedAt(successId)).isNotNull();

        try {
            tx.executeWithoutResult(status -> {
                assertThat(taskRepository.markSuccess(rollbackId, rollbackToken, taskRepository.queryDbNow())).isTrue();
                status.setRollbackOnly();
            });
        } catch (RuntimeException ignored) {
            // rollbackOnly 不抛
        }
        assertThat(statusOf(rollbackId)).isEqualTo(DeferXTaskRepository.STATUS_PROCESSING);
        assertThat(finishedAt(rollbackId)).isNull();

        tx.executeWithoutResult(status -> {
            assertThat(taskRepository.markExpiredFailed(
                    failedId, failedToken, "LEASE:expired", taskRepository.queryDbNow())).isTrue();
        });
        assertThat(statusOf(failedId)).isEqualTo(DeferXTaskRepository.STATUS_FAILED);
        assertThat(finishedAt(failedId)).isNotNull();

        ScheduleResult created = scheduler.schedule(
                new CleanupProbeEvent("cancel-me"), Instant.parse("2030-01-01T00:00:00Z"));
        assertThat(created).isInstanceOf(ScheduleResult.Created.class);
        UUID cancelId = ((ScheduleResult.Created) created).taskId();
        scheduler.cancel(cancelId);
        assertThat(statusOf(cancelId)).isEqualTo(DeferXTaskRepository.STATUS_CANCELLED);
        assertThat(finishedAt(cancelId)).isNotNull();
    }

    private static String explainCleanupSelect(Instant cutoff) throws SQLException {
        String sql = """
                EXPLAIN SELECT id FROM deferx_task
                WHERE `status` = 2 AND finished_at IS NOT NULL AND finished_at < ?
                ORDER BY finished_at, id
                LIMIT 32
                """;
        StringBuilder out = new StringBuilder();
        try (Connection conn = openIndependent(); PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, MYSQL_UTC.format(cutoff));
            try (ResultSet rs = ps.executeQuery()) {
                int cols = rs.getMetaData().getColumnCount();
                while (rs.next()) {
                    for (int i = 1; i <= cols; i++) {
                        if (i > 1) {
                            out.append('\t');
                        }
                        out.append(rs.getMetaData().getColumnLabel(i)).append('=').append(rs.getString(i));
                    }
                    out.append('\n');
                }
            }
        }
        return out.toString();
    }

    private static boolean exists(UUID id) throws SQLException {
        try (Connection conn = openIndependent();
             PreparedStatement ps = conn.prepareStatement("SELECT 1 FROM deferx_task WHERE id = ?")) {
            ps.setBytes(1, CleanupFixtureWriter.uuidToBytes(id));
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next();
            }
        }
    }

    private static short statusOf(UUID id) throws SQLException {
        try (Connection conn = openIndependent();
             PreparedStatement ps = conn.prepareStatement("SELECT `status` FROM deferx_task WHERE id = ?")) {
            ps.setBytes(1, CleanupFixtureWriter.uuidToBytes(id));
            try (ResultSet rs = ps.executeQuery()) {
                assertThat(rs.next()).isTrue();
                return rs.getShort(1);
            }
        }
    }

    private static Instant finishedAt(UUID id) throws SQLException {
        try (Connection conn = openIndependent();
             PreparedStatement ps = conn.prepareStatement(
                     "SELECT DATE_FORMAT(finished_at, '%Y-%m-%dT%H:%i:%s.%f') FROM deferx_task WHERE id = ?")) {
            ps.setBytes(1, CleanupFixtureWriter.uuidToBytes(id));
            try (ResultSet rs = ps.executeQuery()) {
                assertThat(rs.next()).isTrue();
                String raw = rs.getString(1);
                if (raw == null) {
                    return null;
                }
                return java.time.LocalDateTime.parse(
                                raw, DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSSSSS"))
                        .toInstant(ZoneOffset.UTC);
            }
        }
    }

    private static int countStatus(short status) throws SQLException {
        try (Connection conn = openIndependent();
             PreparedStatement ps = conn.prepareStatement(
                     "SELECT COUNT(*) FROM deferx_task WHERE `status` = ?")) {
            ps.setShort(1, status);
            try (ResultSet rs = ps.executeQuery()) {
                assertThat(rs.next()).isTrue();
                return rs.getInt(1);
            }
        }
    }

    private static Connection openIndependent() throws SQLException {
        return DriverManager.getConnection(
                container.getJdbcUrl(), container.getUsername(), container.getPassword());
    }

    @DeferXType("CLEANUP_PROBE_EVENT")
    record CleanupProbeEvent(@io.github.codingox.deferx.DeferXKey String name) {
    }

    public static class CleanupProbeListener {
        @DeferXListener
        public void onEvent(CleanupProbeEvent event) {
        }
    }

    static final class DbHolder {
        static volatile DataSource dataSource;
    }

    @Configuration(proxyBeanMethods = false)
    @EnableTransactionManagement
    @EnableAutoConfiguration(exclude = {
            DataSourceAutoConfiguration.class, DataSourceTransactionManagerAutoConfiguration.class,
            JdbcTemplateAutoConfiguration.class, RedisAutoConfiguration.class,
            RedisRepositoriesAutoConfiguration.class, SqlInitializationAutoConfiguration.class
    })
    static class MySqlCleanupApp {
        @Bean
        DataSource dataSource() {
            return DbHolder.dataSource;
        }

        @Bean
        PlatformTransactionManager transactionManager(DataSource ds) {
            return new DataSourceTransactionManager(ds);
        }

        @Bean
        CleanupProbeListener cleanupProbeListener() {
            return new CleanupProbeListener();
        }
    }
}
