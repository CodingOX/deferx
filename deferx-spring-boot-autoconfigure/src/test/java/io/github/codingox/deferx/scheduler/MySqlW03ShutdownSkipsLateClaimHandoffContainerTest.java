package io.github.codingox.deferx.scheduler;

import io.github.codingox.deferx.DeferXKey;
import io.github.codingox.deferx.DeferXListener;
import io.github.codingox.deferx.DeferXScheduler;
import io.github.codingox.deferx.DeferXType;
import io.github.codingox.deferx.ScheduleResult;
import io.github.codingox.deferx.internal.worker.DeferXWorker;
import io.github.codingox.deferx.probe.AuthoritativeDdlLoader;
import io.github.codingox.deferx.probe.BaselineDatabaseContainers;
import io.github.codingox.deferx.probe.DualReplicaTestHarness;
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
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.annotation.EnableTransactionManagement;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.DefaultTransactionStatus;
import org.testcontainers.containers.MySQLContainer;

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
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * W-03 切片 1：MySQL 5.7.44 纯 DB。领取事务准备提交后、交接前暂停；
 * 关停闸门关闭后再放行提交。提交消耗一次领取且无监听入口，不得立即改回 PENDING
 * 或缩短租约；B 仅在实际租约过期并恢复退避后新领。
 *
 * @author CodingOX
 * @since 2026-12-24
 */
@Tag("container")
@Timeout(60)
class MySqlW03ShutdownSkipsLateClaimHandoffContainerTest {

    private static final short STATUS_PENDING = 0;
    private static final short STATUS_PROCESSING = 1;
    private static final long ORDER_ID = 40001L;
    private static final Duration INITIAL_BACKOFF = Duration.ofSeconds(1);
    private static final Duration LISTENER_WAIT = Duration.ofSeconds(20);
    private static final Duration COMMIT_WAIT = Duration.ofSeconds(15);
    private static final Duration STABLE_WINDOW = Duration.ofMillis(400);
    private static final Duration RECOVERY_WAIT = Duration.ofSeconds(12);
    private static final Duration CLAIM_WAIT = Duration.ofSeconds(12);
    private static final Duration POLL_TICK = Duration.ofMillis(50);
    private static final DateTimeFormatter MYSQL_READ_UTC =
            DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSSSSS");

    private static MySQLContainer<?> container;
    private static ConfigurableApplicationContext replicaA;
    private static DeferXScheduler schedulerA;
    private static DeferXWorker workerA;

    @BeforeAll
    @Timeout(240)
    static void startUp() throws SQLException {
        container = BaselineDatabaseContainers.newMySqlContainer();
        container.start();

        DriverManagerDataSource bootstrap = newReplicaDataSource();
        try (Connection conn = bootstrap.getConnection()) {
            BaselineDatabaseContainers.DatabaseMetadataSnapshot snap =
                    BaselineDatabaseContainers.inspect(container, conn, "SELECT VERSION()");
            System.out.println(snap.formatForLog(
                    "MySQL-W03ShutdownLateClaim", AuthoritativeDdlLoader.MYSQL_DDL_RELATIVE_PATH));
            AuthoritativeDdlLoader.execute(conn, AuthoritativeDdlLoader.resolveMySqlDdlPath());
            try (Statement stmt = conn.createStatement()) {
                stmt.execute("""
                        CREATE TABLE demo_orders (
                            order_id BIGINT NOT NULL PRIMARY KEY,
                            closed TINYINT NOT NULL
                        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4
                        """);
            }
        }

        ReplicaDbHolder.dataSource = newReplicaDataSource();
        replicaA = startReplica();
        schedulerA = replicaA.getBean(DeferXScheduler.class);
        workerA = replicaA.getBean(DeferXWorker.class);
    }

    @AfterAll
    static void tearDown() {
        ClaimCommitGate.allow.countDown();
        ListenerGate.allowBReturn.countDown();
        if (replicaA != null) {
            replicaA.close();
        }
        if (container != null) {
            container.stop();
        }
    }

    @BeforeEach
    void cleanTables() throws SQLException {
        ClaimCommitGate.reset();
        ListenerGate.reset();
        try (Connection conn = openIndependentConnection(); Statement stmt = conn.createStatement()) {
            stmt.execute("TRUNCATE TABLE deferx_task");
            stmt.execute("TRUNCATE TABLE demo_orders");
        }
    }

    @Test
    void shouldSkipHandoffForLateClaimCommitAfterShutdownGateOnMysql57()
            throws SQLException, InterruptedException {
        ConfigurableApplicationContext replicaB = null;
        Thread stopping = null;
        try {
        try (Connection arrange = openIndependentConnection();
             PreparedStatement insert = arrange.prepareStatement(
                     "INSERT INTO demo_orders (order_id, closed) VALUES (?, 0)")) {
            insert.setLong(1, ORDER_ID);
            insert.executeUpdate();
        }

        ClaimCommitGate.armed.set(true);
        ScheduleResult created = schedulerA.schedule(
                new OrderTimeoutEvent(ORDER_ID), Instant.parse("2020-01-01T00:00:00Z"));
        assertThat(created).isInstanceOf(ScheduleResult.Created.class);
        UUID taskId = ((ScheduleResult.Created) created).taskId();

        DualReplicaTestHarness.awaitLatch(
                ClaimCommitGate.ready, COMMIT_WAIT, "领取事务已准备提交、尚未交接");
        assertThat(ListenerGate.replicaAEntered.getCount())
                .as("闸门关闭前不得进入监听")
                .isEqualTo(1L);
        try (Connection observer = openIndependentConnection()) {
            TaskRow beforeCommit = readTask(observer, taskId);
            assertThat(beforeCommit.status())
                    .as("领取提交前独立连接仍应看到 PENDING")
                    .isEqualTo(STATUS_PENDING);
            assertThat(beforeCommit.attempts()).as("领取提交前不得消耗次数").isEqualTo(0);
        }

        stopping = new Thread(workerA::stop, "w03-stop-a");
        stopping.start();
        awaitWorkerStopped(workerA, COMMIT_WAIT);
        ClaimCommitGate.armed.set(false);
        ClaimCommitGate.allow.countDown();
        stopping.join(TimeUnit.SECONDS.toMillis(8));

        TaskRow afterCommit;
        try (Connection observer = openIndependentConnection()) {
            afterCommit = readTask(observer, taskId);
        }
        assertThat(ListenerGate.replicaAEntered.getCount())
                .as("关停后迟到提交不得进入 Handler")
                .isEqualTo(1L);
        assertThat(afterCommit.status())
                .as("迟到提交仍应消耗一次领取，保持 PROCESSING")
                .isEqualTo(STATUS_PROCESSING);
        assertThat(afterCommit.attempts()).as("本轮提交消耗一次尝试").isEqualTo(1);
        assertThat(afterCommit.claimToken()).as("领取提交须写入 claim_token").isNotNull();
        assertThat(afterCommit.leaseUntil()).as("领取提交须写入租约").isNotNull();
        Instant leaseUntilAtCommit = afterCommit.leaseUntil();
        UUID claimToken = afterCommit.claimToken();

        tick(STABLE_WINDOW);
        try (Connection observer = openIndependentConnection()) {
            TaskRow stable = readTask(observer, taskId);
            Instant dbNow = readDbNow(observer);
            assertThat(stable.status())
                    .as("关停不得立即改回 PENDING")
                    .isEqualTo(STATUS_PROCESSING);
            assertThat(stable.attempts()).as("关停不得改 attempts").isEqualTo(1);
            assertThat(stable.claimToken()).as("关停不得换 token").isEqualTo(claimToken);
            assertThat(stable.leaseUntil())
                    .as("关停不得缩短租约。dbNow=%s leaseUntil=%s", dbNow, stable.leaseUntil())
                    .isEqualTo(leaseUntilAtCommit)
                    .isAfter(dbNow);
        }
        System.out.println("[W03-MySQL 迟到提交] " + afterCommit);

        ListenerGate.assignNextToA.set(false);
        ReplicaDbHolder.dataSource = newReplicaDataSource();
        replicaB = startReplica();
        RecoveredPending recovered = awaitRecoveredPending(taskId, claimToken, RECOVERY_WAIT);
        assertThat(recovered.row().attempts())
                .as("过期恢复不增加、不返还已消耗次数")
                .isEqualTo(1);
        assertThat(recovered.observedAt())
                .as("恢复观察时间不得早于原租约")
                .isAfterOrEqualTo(leaseUntilAtCommit);
        assertThat(recovered.row().executeAt())
                .as("恢复后 execute_at 不得早于原租约加首轮退避")
                .isAfterOrEqualTo(leaseUntilAtCommit.plus(INITIAL_BACKOFF));
        DualReplicaTestHarness.awaitLatch(
                ListenerGate.replicaBEntered, CLAIM_WAIT, "副本 B 在租约过期并恢复退避后领取并进入监听");

        TaskRow byB;
        try (Connection observer = openIndependentConnection()) {
            byB = readTask(observer, taskId);
        }
        assertThat(byB.status()).as("B 再领后应为 PROCESSING").isEqualTo(STATUS_PROCESSING);
        assertThat(byB.attempts()).as("B 到期再领才增加一次").isEqualTo(2);
        assertThat(byB.claimToken()).as("B 必须取得新 token").isNotNull().isNotEqualTo(claimToken);
        assertThat(byB.claimedAt())
                .as("B.claimedAt 不得早于恢复后的 execute_at")
                .isAfterOrEqualTo(recovered.row().executeAt());
        System.out.println("[W03-MySQL B 再领] " + byB);
        } finally {
            ClaimCommitGate.armed.set(false);
            ClaimCommitGate.allow.countDown();
            ListenerGate.allowBReturn.countDown();
            if (stopping != null) {
                stopping.join(TimeUnit.SECONDS.toMillis(2));
            }
            if (replicaB != null) {
                replicaB.close();
            }
        }
    }

    private static void awaitWorkerStopped(DeferXWorker worker, Duration timeout) {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (worker.isRunning() && System.nanoTime() < deadline) {
            tick(POLL_TICK);
        }
        assertThat(worker.isRunning())
                .as("关停闸门必须在放行领取提交前关闭")
                .isFalse();
    }

    private static RecoveredPending awaitRecoveredPending(UUID taskId, UUID originalToken, Duration timeout)
            throws SQLException {
        long deadline = System.nanoTime() + timeout.toNanos();
        TaskRow last = null;
        Instant lastNow = null;
        while (System.nanoTime() < deadline) {
            try (Connection observer = openIndependentConnection()) {
                last = readTask(observer, taskId);
                lastNow = readDbNow(observer);
                if (last.status() == STATUS_PENDING
                        && last.attempts() == 1
                        && last.claimToken() == null) {
                    return new RecoveredPending(last, lastNow);
                }
            }
            tick(POLL_TICK);
        }
        throw new AssertionError("等待过期恢复回 PENDING 超时（" + timeout
                + "） originalToken=" + originalToken + " last=" + last + " dbNow=" + lastNow);
    }

    private static TaskRow readTask(Connection conn, UUID taskId) throws SQLException {
        String sql = """
                SELECT `status`, attempts, claim_token,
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
                String leaseRaw = rs.getString("lease_until");
                return new TaskRow(
                        rs.getShort("status"),
                        rs.getInt("attempts"),
                        tokenBytes == null ? null : bytesToUuid(tokenBytes),
                        parseMysqlUtcNullable(rs.getString("execute_at")),
                        parseMysqlUtcNullable(rs.getString("claimed_at")),
                        leaseRaw,
                        parseMysqlUtcNullable(leaseRaw),
                        parseMysqlUtcNullable(rs.getString("execution_deadline")),
                        parseMysqlUtcNullable(rs.getString("finished_at"))
                );
            }
        }
    }

    private static Instant readDbNow(Connection conn) throws SQLException {
        try (Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery(
                     "SELECT DATE_FORMAT(UTC_TIMESTAMP(3), '%Y-%m-%dT%H:%i:%s.%f')")) {
            assertThat(rs.next()).isTrue();
            return parseMysqlUtc(rs.getString(1));
        }
    }

    private static Instant parseMysqlUtc(String raw) {
        return LocalDateTime.parse(raw, MYSQL_READ_UTC).toInstant(ZoneOffset.UTC);
    }

    private static Instant parseMysqlUtcNullable(String raw) {
        return raw == null ? null : parseMysqlUtc(raw);
    }

    private static void tick(Duration wait) {
        CountDownLatch tick = new CountDownLatch(1);
        try {
            if (!tick.await(wait.toMillis(), TimeUnit.MILLISECONDS)) {
                return;
            }
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new AssertionError("轮询等待被中断", ex);
        }
    }

    private static Connection openIndependentConnection() throws SQLException {
        return DriverManager.getConnection(container.getJdbcUrl(), container.getUsername(), container.getPassword());
    }

    private static ConfigurableApplicationContext startReplica() {
        SpringApplication app = new SpringApplication(ReplicaApp.class);
        app.setWebApplicationType(WebApplicationType.NONE);
        return app.run(
                "--deferx.redis.enabled=false",
                "--deferx.worker.concurrency=1",
                "--deferx.worker.scan-interval=200ms",
                "--deferx.worker.recovery-interval=1s",
                "--deferx.worker.shutdown-timeout=8s",
                "--deferx.execution.lease-duration=2s",
                "--deferx.execution.renew-interval=500ms",
                "--deferx.execution.max-duration=30s",
                "--deferx.retry.initial-backoff=1s",
                "--deferx.retry.max-backoff=8s"
        );
    }

    private static DriverManagerDataSource newReplicaDataSource() {
        DriverManagerDataSource dataSource = new DriverManagerDataSource(
                container.getJdbcUrl(), container.getUsername(), container.getPassword());
        dataSource.setDriverClassName(container.getDriverClassName());
        return dataSource;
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
            short status,
            int attempts,
            UUID claimToken,
            Instant executeAt,
            Instant claimedAt,
            String leaseUntilRaw,
            Instant leaseUntil,
            Instant executionDeadline,
            Instant finishedAt) {}

    record RecoveredPending(TaskRow row, Instant observedAt) {}

    static final class ReplicaDbHolder {
        static DataSource dataSource;
    }

    static final class ClaimCommitGate {
        static final AtomicBoolean armed = new AtomicBoolean();
        static volatile CountDownLatch ready = new CountDownLatch(1);
        static volatile CountDownLatch allow = new CountDownLatch(1);

        static void reset() {
            armed.set(false);
            ready = new CountDownLatch(1);
            allow = new CountDownLatch(1);
        }
    }

    static final class ListenerGate {
        static volatile CountDownLatch replicaAEntered = new CountDownLatch(1);
        static volatile CountDownLatch replicaBEntered = new CountDownLatch(1);
        static volatile CountDownLatch allowBReturn = new CountDownLatch(1);
        static final AtomicInteger entries = new AtomicInteger();
        static final AtomicBoolean assignNextToA = new AtomicBoolean(true);

        static void reset() {
            replicaAEntered = new CountDownLatch(1);
            replicaBEntered = new CountDownLatch(1);
            allowBReturn = new CountDownLatch(1);
            entries.set(0);
            assignNextToA.set(true);
        }
    }

    @DeferXType("ORDER_TIMEOUT")
    record OrderTimeoutEvent(@DeferXKey long orderId) {}

    public static class OrderCloseService {
        private final JdbcTemplate jdbcTemplate;

        public OrderCloseService(DataSource dataSource) {
            this.jdbcTemplate = new JdbcTemplate(dataSource);
        }

        @DeferXListener
        @Transactional
        public void onTimeout(OrderTimeoutEvent event) {
            ListenerGate.entries.incrementAndGet();
            if (ListenerGate.assignNextToA.get()) {
                ListenerGate.replicaAEntered.countDown();
                return;
            }
            ListenerGate.replicaBEntered.countDown();
            DualReplicaTestHarness.awaitLatch(ListenerGate.allowBReturn, LISTENER_WAIT, "放行副本 B 监听返回");
            jdbcTemplate.update("UPDATE demo_orders SET closed = 1 WHERE order_id = ?", event.orderId());
        }
    }

    static final class GatedTransactionManager extends DataSourceTransactionManager {
        GatedTransactionManager(DataSource dataSource) {
            super(dataSource);
        }

        @Override
        protected void doCommit(DefaultTransactionStatus status) {
            if (ClaimCommitGate.armed.get()
                    && "deferx-worker".equals(Thread.currentThread().getName())) {
                ClaimCommitGate.ready.countDown();
                DualReplicaTestHarness.awaitLatch(
                        ClaimCommitGate.allow, Duration.ofSeconds(20), "关停闸门关闭后放行领取提交");
            }
            super.doCommit(status);
        }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableTransactionManagement
    @EnableAutoConfiguration(exclude = {
            DataSourceAutoConfiguration.class, DataSourceTransactionManagerAutoConfiguration.class,
            JdbcTemplateAutoConfiguration.class, RedisAutoConfiguration.class,
            RedisRepositoriesAutoConfiguration.class, SqlInitializationAutoConfiguration.class
    })
    static class ReplicaApp {
        @Bean
        DataSource dataSource() {
            return ReplicaDbHolder.dataSource;
        }

        @Bean
        PlatformTransactionManager transactionManager(DataSource ds) {
            return new GatedTransactionManager(ds);
        }

        @Bean
        OrderCloseService orderCloseService(DataSource ds) {
            return new OrderCloseService(ds);
        }
    }
}
