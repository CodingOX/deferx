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
import static org.assertj.core.api.Assertions.assertThat;

/**
 * W-02 切片 3：MySQL 5.7.44 纯 DB。真实等锁后在原租约到期前释放，续租必须成功；
 * 持旧快照的恢复不得覆盖尚有效租约。
 *
 * @author CodingOX
 * @since 2026-12-24
 */
@Tag("container")
@Timeout(60)
class MySqlW02RenewBeforeExpiryOldSnapshotContainerTest {

    private static final short STATUS_PROCESSING = 1;
    private static final long ORDER_ID = 30003L;
    private static final Duration LISTENER_WAIT = Duration.ofSeconds(45);
    private static final Duration WAITER_WAIT = Duration.ofSeconds(8);
    private static final Duration RENEW_WAIT = Duration.ofSeconds(8);
    private static final Duration POLL_TICK = Duration.ofMillis(50);
    private static final DateTimeFormatter MYSQL_READ_UTC =
            DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSSSSS");

    private static MySQLContainer<?> container;
    private static DriverManagerDataSource dataSource;
    private static ConfigurableApplicationContext context;
    private static DeferXScheduler deferX;
    private static DeferXTaskRepository taskRepository;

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
            System.out.println(snap.formatForLog(
                    "MySQL-W02RenewBeforeExpiry", AuthoritativeDdlLoader.MYSQL_DDL_RELATIVE_PATH));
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
        // PROCESSLIST 看其他会话的 INFO 需要 PROCESS，测试账号默认没有
        try (Connection root = DriverManager.getConnection(
                container.getJdbcUrl(), "root", container.getPassword());
             Statement grant = root.createStatement()) {
            grant.execute("GRANT PROCESS ON *.* TO 'deferx_test'@'%'");
            grant.execute("FLUSH PRIVILEGES");
        }

        DbHolder.dataSource = dataSource;
        SpringApplication app = new SpringApplication(MySqlW02DemoApp.class);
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
    void shouldRenewBeforeExpiryAndRejectOldSnapshotRecoveryOnMysql57() throws SQLException {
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
        int lockWaitTimeoutSec;
        try (Connection observer = openIndependentConnection()) {
            before = readTaskLease(observer, taskId);
            lockWaitTimeoutSec = readLockWaitTimeoutSeconds(observer);
        }
        assertThat(before.status()).as("领取后应为 PROCESSING").isEqualTo(STATUS_PROCESSING);
        assertThat(before.attempts()).as("本轮领取已消耗 1 次").isEqualTo(1);
        assertThat(before.leaseUntil()).as("领取后必须写入租约").isNotNull();
        assertThat(before.claimToken()).as("领取后必须写入 claim_token").isNotNull();
        assertThat(lockWaitTimeoutSec)
                .as("有效锁等待时限必须长于本片持锁窗口，避免客户端超时冒充明确失权")
                .isGreaterThanOrEqualTo(10);

        TaskLeaseRow after;
        long holdMillis;
        try (Connection holder = openIndependentConnection()) {
            holder.setAutoCommit(false);
            int holderThreadId = readConnectionId(holder);
            Instant remainingAtLock = lockRowForUpdate(holder, taskId);
            Duration remainingLease = Duration.between(remainingAtLock, before.leaseUntil());
            assertThat(remainingLease)
                    .as("持锁开始时租约必须仍有效，否则无法证明「等待中途过期」。dbNow=%s leaseUntil=%s",
                            remainingAtLock, before.leaseUntil())
                    .isPositive();
            long holdStartNanos = System.nanoTime();
            try {
                LockWaitSnapshot waiter = awaitLockWaitBlockedBy(holderThreadId, WAITER_WAIT);
                Instant dbNowWhileWaiting = readDbNow(holder);
                assertThat(dbNowWhileWaiting)
                        .as("释放前 DB 时间必须仍早于原租约，否则无法证明到期前续租。dbNow=%s leaseUntil=%s",
                                dbNowWhileWaiting, before.leaseUntil())
                        .isBefore(before.leaseUntil());
                System.out.println("[W02-MySQL 到期前锁等待] " + waiter
                        + " | lockWaitTimeoutSec=" + lockWaitTimeoutSec
                        + " | remainingLeaseAtLock=" + remainingLease
                        + " | dbNowWhileWaiting=" + dbNowWhileWaiting
                        + " | originalLeaseUntil=" + before.leaseUntilRaw());
            } finally {
                holder.rollback();
                holdMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - holdStartNanos);
            }
            awaitNoLockWaitBlockedBy(holderThreadId, WAITER_WAIT);
            System.out.println("[W02-MySQL 持锁时长] holdMillis=" + holdMillis
                    + " remainingLeaseAtLockMs=" + remainingLease.toMillis()
                    + " lockWaitTimeoutSec=" + lockWaitTimeoutSec);
            assertThat(holdMillis)
                    .as("持锁必须短于剩余租期，且短于有效锁等待时限")
                    .isLessThan(remainingLease.toMillis())
                    .isLessThan(TimeUnit.SECONDS.toMillis(lockWaitTimeoutSec));
        }

        after = awaitLeaseExtended(taskId, before.leaseUntilRaw(), RENEW_WAIT);
        assertThat(after.status()).as("到期前续租成功后仍为 PROCESSING").isEqualTo(STATUS_PROCESSING);
        assertThat(after.attempts()).as("成功续租不得改 attempts").isEqualTo(before.attempts());
        assertThat(after.claimToken()).as("成功续租不得换 token").isEqualTo(before.claimToken());
        assertThat(after.leaseUntil())
                .as("到期前续租必须延长 lease_until")
                .isAfter(before.leaseUntil());
        System.out.println("[W02-MySQL 续租成功] status=" + after.status()
                + " attempts=" + after.attempts()
                + " token=" + after.claimToken()
                + " originalLeaseUntil=" + before.leaseUntilRaw()
                + " renewedLeaseUntil=" + after.leaseUntilRaw());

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
        System.out.println("[W02-MySQL 旧快照恢复拒绝] recovered=" + recovered
                + " leaseUntil=" + afterStale.leaseUntilRaw());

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

    private static TaskLeaseRow awaitLeaseExtended(UUID taskId, String originalLeaseRaw, Duration timeout)
            throws SQLException {
        long deadline = System.nanoTime() + timeout.toNanos();
        TaskLeaseRow last = null;
        while (System.nanoTime() < deadline) {
            try (Connection observer = openIndependentConnection()) {
                last = readTaskLease(observer, taskId);
            }
            if (last.leaseUntilRaw() != null && !last.leaseUntilRaw().equals(originalLeaseRaw)) {
                return last;
            }
            tick(POLL_TICK);
        }
        throw new AssertionError("到期前释放行锁后未观察到续租成功（" + timeout
                + "） originalLeaseUntil=" + originalLeaseRaw + " last=" + last);
    }

    private static Instant lockRowForUpdate(Connection holder, UUID taskId) throws SQLException {
        try (PreparedStatement ps = holder.prepareStatement(
                "SELECT id, DATE_FORMAT(UTC_TIMESTAMP(3), '%Y-%m-%dT%H:%i:%s.%f') AS db_now "
                        + "FROM deferx_task WHERE id = ? FOR UPDATE")) {
            ps.setBytes(1, uuidToBytes(taskId));
            try (ResultSet rs = ps.executeQuery()) {
                assertThat(rs.next()).as("持锁连接必须锁到目标行").isTrue();
                return parseMysqlUtc(rs.getString("db_now"));
            }
        }
    }

    private static LockWaitSnapshot awaitLockWaitBlockedBy(int holderThreadId, Duration timeout)
            throws SQLException {
        long deadline = System.nanoTime() + timeout.toNanos();
        LockWaitSnapshot last = null;
        while (System.nanoTime() < deadline) {
            try (Connection observer = openIndependentConnection()) {
                last = readLockWaitBlockedBy(observer, holderThreadId);
            }
            if (last != null) {
                return last;
            }
            tick(POLL_TICK);
        }
        throw new AssertionError("未观察到被持锁连接阻塞的真实续租锁等待（" + timeout
                + "） holderThreadId=" + holderThreadId + " last=" + last);
    }

    private static Instant awaitLeaseExpiredWhileWaiterPresent(
            int holderThreadId, Instant leaseUntil, Duration timeout) throws SQLException {
        long deadline = System.nanoTime() + timeout.toNanos();
        Instant lastNow = null;
        while (System.nanoTime() < deadline) {
            LockWaitSnapshot waiter;
            try (Connection observer = openIndependentConnection()) {
                lastNow = readDbNow(observer);
                waiter = readLockWaitBlockedBy(observer, holderThreadId);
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

    private static void awaitNoLockWaitBlockedBy(int holderThreadId, Duration timeout) throws SQLException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            LockWaitSnapshot waiter;
            try (Connection observer = openIndependentConnection()) {
                waiter = readLockWaitBlockedBy(observer, holderThreadId);
            }
            if (waiter == null) {
                return;
            }
            tick(POLL_TICK);
        }
        throw new AssertionError("释放行锁后仍观察到锁等待（" + timeout + "） holderThreadId=" + holderThreadId);
    }

    /**
     * MySQL 5.7 上 {@code innodb_lock_waits} 对「已进入 FOR UPDATE、尚未登记 InnoDB trx」的等待经常是空的。
     * 真实阻塞看 PROCESSLIST：续租连接的 {@code SELECT ... FOR UPDATE} 一直挂着，持锁连接则是 Sleep。
     */
    private static LockWaitSnapshot readLockWaitBlockedBy(Connection observer, int holderThreadId)
            throws SQLException {
        String sql = """
                SELECT waiter.ID AS waiting_thread,
                       waiter.INFO AS waiting_query,
                       waiter.TIME AS waiting_seconds,
                       waiter.STATE AS waiting_state
                FROM information_schema.processlist waiter
                INNER JOIN information_schema.processlist holder ON holder.ID = ?
                WHERE waiter.ID <> ?
                  AND waiter.ID <> CONNECTION_ID()
                  AND waiter.COMMAND = 'Query'
                  AND waiter.INFO LIKE '%FROM deferx_task%'
                  AND waiter.INFO LIKE '%FOR UPDATE%'
                """;
        try (PreparedStatement ps = observer.prepareStatement(sql)) {
            ps.setInt(1, holderThreadId);
            ps.setInt(2, holderThreadId);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return null;
                }
                return new LockWaitSnapshot(
                        rs.getLong("waiting_thread"),
                        rs.getString("waiting_query"),
                        String.valueOf(rs.getObject("waiting_seconds")),
                        rs.getString("waiting_state")
                );
            }
        }
    }

    private static TaskLeaseRow readTaskLease(Connection conn, UUID taskId) throws SQLException {
        String sql = """
                SELECT `status`, attempts, claim_token,
                       DATE_FORMAT(lease_until, '%Y-%m-%dT%H:%i:%s.%f') AS lease_until
                FROM deferx_task WHERE id = ?
                """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setBytes(1, uuidToBytes(taskId));
            try (ResultSet rs = ps.executeQuery()) {
                assertThat(rs.next()).as("独立连接应查到任务 %s", taskId).isTrue();
                byte[] tokenBytes = rs.getBytes("claim_token");
                String leaseRaw = rs.getString("lease_until");
                return new TaskLeaseRow(
                        rs.getShort("status"),
                        rs.getInt("attempts"),
                        tokenBytes == null ? null : bytesToUuid(tokenBytes),
                        leaseRaw,
                        leaseRaw == null ? null : parseMysqlUtc(leaseRaw)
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

    private static int readLockWaitTimeoutSeconds(Connection conn) throws SQLException {
        try (Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT @@innodb_lock_wait_timeout")) {
            assertThat(rs.next()).isTrue();
            return rs.getInt(1);
        }
    }

    private static int readConnectionId(Connection conn) throws SQLException {
        try (Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT CONNECTION_ID()")) {
            assertThat(rs.next()).isTrue();
            return rs.getInt(1);
        }
    }

    private static Instant parseMysqlUtc(String raw) {
        return LocalDateTime.parse(raw, MYSQL_READ_UTC).toInstant(ZoneOffset.UTC);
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

    record TaskLeaseRow(short status, int attempts, UUID claimToken, String leaseUntilRaw, Instant leaseUntil) {}

    record LockWaitSnapshot(long waitingThread, String waitingQuery, String waitingStarted, String waitingState) {}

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
    static class MySqlW02DemoApp {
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
