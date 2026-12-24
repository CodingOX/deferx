package io.github.codingox.deferx.scheduler;

import io.github.codingox.deferx.DeferXKey;
import io.github.codingox.deferx.DeferXListener;
import io.github.codingox.deferx.DeferXScheduler;
import io.github.codingox.deferx.DeferXType;
import io.github.codingox.deferx.ScheduleResult;
import io.github.codingox.deferx.internal.jdbc.DeferXTaskRepository;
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
import org.testcontainers.containers.PostgreSQLContainer;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * W-02 切片 3：PostgreSQL 15 纯 DB。真实等锁后在原租约到期前释放，续租必须成功；
 * 持旧快照的恢复不得覆盖尚有效租约。
 *
 * @author CodingOX
 * @since 2026-12-24
 */
@Tag("container")
@Timeout(60)
class PostgresW02RenewBeforeExpiryOldSnapshotContainerTest {

    private static final short STATUS_PROCESSING = 1;
    private static final long ORDER_ID = 30003L;
    private static final Duration LISTENER_WAIT = Duration.ofSeconds(45);
    private static final Duration WAITER_WAIT = Duration.ofSeconds(8);
    private static final Duration RENEW_WAIT = Duration.ofSeconds(8);
    private static final Duration POLL_TICK = Duration.ofMillis(50);

    private static PostgreSQLContainer<?> container;
    private static DriverManagerDataSource dataSource;
    private static ConfigurableApplicationContext context;
    private static DeferXScheduler deferX;
    private static DeferXTaskRepository taskRepository;

    @BeforeAll
    @Timeout(240)
    static void startUp() throws SQLException {
        container = BaselineDatabaseContainers.newPostgresContainer();
        container.start();

        dataSource = new DriverManagerDataSource(
                container.getJdbcUrl(), container.getUsername(), container.getPassword());
        dataSource.setDriverClassName(container.getDriverClassName());

        try (Connection conn = dataSource.getConnection()) {
            BaselineDatabaseContainers.DatabaseMetadataSnapshot snap =
                    BaselineDatabaseContainers.inspect(container, conn, "SELECT version()");
            System.out.println(snap.formatForLog(
                    "PG-W02RenewBeforeExpiry", AuthoritativeDdlLoader.POSTGRES_DDL_RELATIVE_PATH));
            AuthoritativeDdlLoader.execute(conn, AuthoritativeDdlLoader.resolvePostgresDdlPath());
            try (Statement stmt = conn.createStatement()) {
                stmt.execute("""
                        CREATE TABLE demo_orders (
                            order_id BIGINT NOT NULL PRIMARY KEY,
                            closed SMALLINT NOT NULL
                        )
                        """);
            }
        }

        DbHolder.dataSource = dataSource;
        SpringApplication app = new SpringApplication(PostgresW02DemoApp.class);
        app.setWebApplicationType(WebApplicationType.NONE);
        context = app.run(
                "--deferx.redis.enabled=false",
                "--deferx.worker.concurrency=1",
                "--deferx.worker.scan-interval=200ms",
                "--deferx.worker.shutdown-timeout=3s",
                "--deferx.execution.lease-duration=2s",
                "--deferx.execution.renew-interval=500ms",
                "--deferx.execution.max-duration=30s",
                "--deferx.worker.recovery-interval=1s"
        );
        deferX = context.getBean(DeferXScheduler.class);
        taskRepository = context.getBean(DeferXTaskRepository.class);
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
        ListenerGate.reset();
        try (Connection conn = openIndependentConnection(); Statement stmt = conn.createStatement()) {
            stmt.execute("TRUNCATE TABLE deferx_task");
            stmt.execute("TRUNCATE TABLE demo_orders");
        }
    }

    @Test
    void shouldRenewBeforeExpiryAndRejectOldSnapshotRecoveryOnPostgres15() throws SQLException {
        try (Connection arrange = openIndependentConnection();
             PreparedStatement insert = arrange.prepareStatement(
                     "INSERT INTO demo_orders (order_id, closed) VALUES (?, 0)")) {
            insert.setLong(1, ORDER_ID);
            insert.executeUpdate();
        }

        ScheduleResult result = deferX.schedule(
                new OrderTimeoutEvent(ORDER_ID), Instant.parse("2020-01-01T00:00:00Z"));
        assertThat(result).isInstanceOf(ScheduleResult.Created.class);
        UUID taskId = ((ScheduleResult.Created) result).taskId();

        DualReplicaTestHarness.awaitLatch(
                ListenerGate.entered, LISTENER_WAIT, "到期任务进入监听并阻塞，保持本轮租约");

        TaskLeaseRow before;
        String lockTimeout;
        try (Connection observer = openIndependentConnection()) {
            before = readTaskLease(observer, taskId);
            lockTimeout = readLockTimeout(observer);
        }
        assertThat(before.status()).as("领取后应为 PROCESSING").isEqualTo(STATUS_PROCESSING);
        assertThat(before.attempts()).as("本轮领取已消耗 1 次").isEqualTo(1);
        assertThat(before.leaseUntil()).as("领取后必须写入租约").isNotNull();
        assertThat(before.claimToken()).as("领取后必须写入 claim_token").isNotNull();
        assertThat(lockTimeoutEffectiveMillis(lockTimeout))
                .as("有效锁等待时限必须长于本片持锁窗口，避免客户端超时冒充明确失权。lock_timeout=%s", lockTimeout)
                .isGreaterThanOrEqualTo(10_000L);

        TaskLeaseRow after;
        long holdMillis;
        try (Connection holder = openIndependentConnection()) {
            holder.setAutoCommit(false);
            int holderPid = readBackendPid(holder);
            Instant remainingAtLock = lockRowForUpdate(holder, taskId);
            Duration remainingLease = Duration.between(remainingAtLock, before.leaseUntil());
            assertThat(remainingLease)
                    .as("持锁开始时租约必须仍有效，否则无法证明到期前续租。dbNow=%s leaseUntil=%s",
                            remainingAtLock, before.leaseUntil())
                    .isPositive();
            long holdStartNanos = System.nanoTime();
            try {
                LockWaitSnapshot waiter = awaitLockWaitBlockedBy(holderPid, WAITER_WAIT);
                Instant dbNowWhileWaiting = readDbNow(holder);
                assertThat(dbNowWhileWaiting)
                        .as("释放前 DB 时间必须仍早于原租约，否则无法证明到期前续租。dbNow=%s leaseUntil=%s",
                                dbNowWhileWaiting, before.leaseUntil())
                        .isBefore(before.leaseUntil());
                System.out.println("[W02-PG 到期前锁等待] " + waiter
                        + " | lock_timeout=" + lockTimeout
                        + " | remainingLeaseAtLock=" + remainingLease
                        + " | dbNowWhileWaiting=" + dbNowWhileWaiting
                        + " | originalLeaseUntil=" + before.leaseUntil());
            } finally {
                holder.rollback();
                holdMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - holdStartNanos);
            }
            awaitNoLockWaitBlockedBy(holderPid, WAITER_WAIT);
            System.out.println("[W02-PG 持锁时长] holdMillis=" + holdMillis
                    + " remainingLeaseAtLockMs=" + remainingLease.toMillis()
                    + " lock_timeout=" + lockTimeout);
            assertThat(holdMillis)
                    .as("持锁必须短于剩余租期，且短于有效锁等待时限")
                    .isLessThan(remainingLease.toMillis())
                    .isLessThan(lockTimeoutEffectiveMillis(lockTimeout));
        }

        after = awaitLeaseExtended(taskId, before.leaseUntil(), RENEW_WAIT);
        assertThat(after.status()).as("到期前续租成功后仍为 PROCESSING").isEqualTo(STATUS_PROCESSING);
        assertThat(after.attempts()).as("成功续租不得改 attempts").isEqualTo(before.attempts());
        assertThat(after.claimToken()).as("成功续租不得换 token").isEqualTo(before.claimToken());
        assertThat(after.leaseUntil())
                .as("到期前续租必须延长 lease_until")
                .isAfter(before.leaseUntil());
        System.out.println("[W02-PG 续租成功] status=" + after.status()
                + " attempts=" + after.attempts()
                + " token=" + after.claimToken()
                + " originalLeaseUntil=" + before.leaseUntil()
                + " renewedLeaseUntil=" + after.leaseUntil());

        Instant recoverAt = Instant.parse("2020-01-01T00:00:20Z");
        Instant dbNowForStaleRecover = awaitOriginalLeaseExpiredWhileCurrentStillValid(
                taskId, before.leaseUntil(), RENEW_WAIT);
        boolean recovered = taskRepository.markExpiredRecoveredPending(
                taskId, before.claimToken(), recoverAt, null, dbNowForStaleRecover);
        TaskLeaseRow afterStale;
        try (Connection observer = openIndependentConnection()) {
            afterStale = readTaskLease(observer, taskId);
        }
        assertThat(recovered)
                .as("持旧快照的恢复不得覆盖尚有效租约；更新影响行数必须为 0")
                .isFalse();
        assertThat(afterStale.status()).as("旧快照恢复后仍为 PROCESSING").isEqualTo(STATUS_PROCESSING);
        assertThat(afterStale.attempts()).as("旧快照恢复不得改 attempts").isEqualTo(after.attempts());
        assertThat(afterStale.claimToken()).as("旧快照恢复不得换 token").isEqualTo(after.claimToken());
        assertThat(afterStale.leaseUntil())
                .as("旧快照恢复不得把已续租行打回原租约或 PENDING")
                .isAfter(before.leaseUntil())
                .isAfter(dbNowForStaleRecover);
        System.out.println("[W02-PG 旧快照恢复拒绝] recovered=" + recovered
                + " leaseUntil=" + afterStale.leaseUntil());

        ListenerGate.allowReturn.countDown();
    }

    private static Instant awaitOriginalLeaseExpiredWhileCurrentStillValid(
            UUID taskId, Instant originalLease, Duration timeout) throws SQLException {
        long deadline = System.nanoTime() + timeout.toNanos();
        Instant lastNow = null;
        Instant lastLease = null;
        while (System.nanoTime() < deadline) {
            try (Connection observer = openIndependentConnection()) {
                lastNow = readDbNow(observer);
                lastLease = readTaskLease(observer, taskId).leaseUntil();
            }
            if (lastLease != null && !lastNow.isBefore(originalLease) && lastNow.isBefore(lastLease)) {
                return lastNow;
            }
            tick(POLL_TICK);
        }
        throw new AssertionError("等待旧租约过期且当前租约仍有效超时（" + timeout
                + "） dbNow=" + lastNow + " original=" + originalLease + " currentLease=" + lastLease);
    }

    private static TaskLeaseRow awaitLeaseExtended(UUID taskId, Instant originalLease, Duration timeout)
            throws SQLException {
        long deadline = System.nanoTime() + timeout.toNanos();
        TaskLeaseRow last = null;
        while (System.nanoTime() < deadline) {
            try (Connection observer = openIndependentConnection()) {
                last = readTaskLease(observer, taskId);
            }
            if (last.leaseUntil() != null && last.leaseUntil().isAfter(originalLease)) {
                return last;
            }
            tick(POLL_TICK);
        }
        throw new AssertionError("到期前释放行锁后未观察到续租成功（" + timeout
                + "） originalLeaseUntil=" + originalLease + " last=" + last);
    }

    private static Instant lockRowForUpdate(Connection holder, UUID taskId) throws SQLException {
        try (PreparedStatement ps = holder.prepareStatement(
                "SELECT id, date_trunc('milliseconds', clock_timestamp()) AS db_now "
                        + "FROM deferx_task WHERE id = ? FOR UPDATE")) {
            ps.setObject(1, taskId);
            try (ResultSet rs = ps.executeQuery()) {
                assertThat(rs.next()).as("持锁连接必须锁到目标行").isTrue();
                return rs.getObject("db_now", OffsetDateTime.class).toInstant();
            }
        }
    }

    private static LockWaitSnapshot awaitLockWaitBlockedBy(int holderPid, Duration timeout) throws SQLException {
        long deadline = System.nanoTime() + timeout.toNanos();
        LockWaitSnapshot last = null;
        while (System.nanoTime() < deadline) {
            try (Connection observer = openIndependentConnection()) {
                last = readLockWaitBlockedBy(observer, holderPid);
            }
            if (last != null) {
                return last;
            }
            tick(POLL_TICK);
        }
        throw new AssertionError("未观察到被持锁连接阻塞的真实续租锁等待（" + timeout
                + "） holderPid=" + holderPid + " last=" + last);
    }

    private static Instant awaitLeaseExpiredWhileWaiterPresent(
            int holderPid, Instant leaseUntil, Duration timeout) throws SQLException {
        long deadline = System.nanoTime() + timeout.toNanos();
        Instant lastNow = null;
        while (System.nanoTime() < deadline) {
            LockWaitSnapshot waiter;
            try (Connection observer = openIndependentConnection()) {
                lastNow = readDbNow(observer);
                waiter = readLockWaitBlockedBy(observer, holderPid);
            }
            if (waiter == null) {
                throw new AssertionError("租约到期前锁等待已消失，时序未命中。dbNow="
                        + lastNow + " leaseUntil=" + leaseUntil);
            }
            if (!lastNow.isBefore(leaseUntil)) {
                return lastNow;
            }
            tick(POLL_TICK);
        }
        throw new AssertionError("等待中未跨过原租约到期线（" + timeout
                + "） dbNow=" + lastNow + " leaseUntil=" + leaseUntil);
    }

    private static void awaitNoLockWaitBlockedBy(int holderPid, Duration timeout) throws SQLException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            LockWaitSnapshot waiter;
            try (Connection observer = openIndependentConnection()) {
                waiter = readLockWaitBlockedBy(observer, holderPid);
            }
            if (waiter == null) {
                return;
            }
            tick(POLL_TICK);
        }
        throw new AssertionError("释放行锁后仍观察到锁等待（" + timeout + "） holderPid=" + holderPid);
    }

    private static LockWaitSnapshot readLockWaitBlockedBy(Connection observer, int holderPid) throws SQLException {
        String sql = """
                SELECT a.pid AS waiting_pid,
                       a.wait_event,
                       a.wait_event_type,
                       a.query AS waiting_query
                FROM pg_stat_activity a
                WHERE a.datname = current_database()
                  AND a.pid <> pg_backend_pid()
                  AND a.wait_event_type = 'Lock'
                  AND ? = ANY (pg_blocking_pids(a.pid))
                """;
        try (PreparedStatement ps = observer.prepareStatement(sql)) {
            ps.setInt(1, holderPid);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return null;
                }
                return new LockWaitSnapshot(
                        rs.getInt("waiting_pid"),
                        rs.getString("wait_event"),
                        rs.getString("wait_event_type"),
                        rs.getString("waiting_query")
                );
            }
        }
    }

    private static TaskLeaseRow readTaskLease(Connection conn, UUID taskId) throws SQLException {
        String sql = """
                SELECT status, attempts, claim_token, lease_until
                FROM deferx_task WHERE id = ?
                """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setObject(1, taskId);
            try (ResultSet rs = ps.executeQuery()) {
                assertThat(rs.next()).as("独立连接应查到任务 %s", taskId).isTrue();
                OffsetDateTime lease = rs.getObject("lease_until", OffsetDateTime.class);
                return new TaskLeaseRow(
                        rs.getShort("status"),
                        rs.getInt("attempts"),
                        rs.getObject("claim_token", UUID.class),
                        lease == null ? null : lease.toInstant()
                );
            }
        }
    }

    private static Instant readDbNow(Connection conn) throws SQLException {
        try (Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT date_trunc('milliseconds', clock_timestamp())")) {
            assertThat(rs.next()).isTrue();
            return rs.getObject(1, OffsetDateTime.class).toInstant();
        }
    }

    private static String readLockTimeout(Connection conn) throws SQLException {
        try (Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery("SHOW lock_timeout")) {
            assertThat(rs.next()).isTrue();
            return rs.getString(1);
        }
    }

    /**
     * PG {@code lock_timeout=0} 表示无限等待；本片将其视为足够长的有效时限，而不是客户端超时。
     */
    private static long lockTimeoutEffectiveMillis(String lockTimeout) {
        if (lockTimeout == null) {
            return Long.MAX_VALUE;
        }
        String normalized = lockTimeout.trim().toLowerCase();
        if (normalized.isEmpty() || normalized.equals("0") || normalized.equals("0s")
                || normalized.equals("0ms") || normalized.equals("off")) {
            return Long.MAX_VALUE;
        }
        if (normalized.endsWith("ms")) {
            return Long.parseLong(normalized.substring(0, normalized.length() - 2).trim());
        }
        if (normalized.endsWith("s")) {
            return TimeUnit.SECONDS.toMillis(
                    Long.parseLong(normalized.substring(0, normalized.length() - 1).trim()));
        }
        return Long.parseLong(normalized);
    }

    private static int readBackendPid(Connection conn) throws SQLException {
        try (Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT pg_backend_pid()")) {
            assertThat(rs.next()).isTrue();
            return rs.getInt(1);
        }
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

    record TaskLeaseRow(short status, int attempts, UUID claimToken, Instant leaseUntil) {}

    record LockWaitSnapshot(int waitingPid, String waitEvent, String waitEventType, String waitingQuery) {}

    static final class DbHolder {
        static DataSource dataSource;
    }

    static final class ListenerGate {
        static volatile CountDownLatch entered = new CountDownLatch(1);
        static volatile CountDownLatch allowReturn = new CountDownLatch(1);

        static void reset() {
            entered = new CountDownLatch(1);
            allowReturn = new CountDownLatch(1);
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
            jdbcTemplate.update("UPDATE demo_orders SET closed = 1 WHERE order_id = ?", event.orderId());
            ListenerGate.entered.countDown();
            DualReplicaTestHarness.awaitLatch(ListenerGate.allowReturn, LISTENER_WAIT, "放行监听返回");
        }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableTransactionManagement
    @EnableAutoConfiguration(exclude = {
            DataSourceAutoConfiguration.class, DataSourceTransactionManagerAutoConfiguration.class,
            JdbcTemplateAutoConfiguration.class, RedisAutoConfiguration.class,
            RedisRepositoriesAutoConfiguration.class, SqlInitializationAutoConfiguration.class
    })
    static class PostgresW02DemoApp {
        @Bean
        DataSource dataSource() {
            return DbHolder.dataSource;
        }

        @Bean
        PlatformTransactionManager transactionManager(DataSource ds) {
            return new DataSourceTransactionManager(ds);
        }

        @Bean
        OrderCloseService orderCloseService(DataSource ds) {
            return new OrderCloseService(ds);
        }
    }
}
