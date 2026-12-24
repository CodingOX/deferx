package io.github.codingox.deferx.scheduler;

import io.github.codingox.deferx.DeferXKey;
import io.github.codingox.deferx.DeferXListener;
import io.github.codingox.deferx.DeferXScheduler;
import io.github.codingox.deferx.DeferXType;
import io.github.codingox.deferx.ScheduleResult;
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
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * W-02 切片 2：MySQL 5.7.44 纯 DB。跨租约拒绝后续约恢复不增减已消耗次数，
 * 按 DB 裁决时间退避回 PENDING；B 到期再领才加一次并换 token；旧令牌迟到回写不得覆盖新领取。
 *
 * <p>本片不覆盖到期前续租成功对照或 Redis 路径。</p>
 *
 * @author CodingOX
 * @since 2026-12-24
 */
@Tag("container")
@Timeout(60)
class MySqlW02ExpiredLeaseRecoveryContainerTest {

    private static final short STATUS_PENDING = 0;
    private static final short STATUS_PROCESSING = 1;
    private static final long ORDER_ID = 30002L;
    private static final Duration INITIAL_BACKOFF = Duration.ofSeconds(2);
    private static final Duration LISTENER_WAIT = Duration.ofSeconds(45);
    private static final Duration WAITER_WAIT = Duration.ofSeconds(8);
    private static final Duration EXPIRY_WAIT = Duration.ofSeconds(8);
    private static final Duration RECOVERY_WAIT = Duration.ofSeconds(8);
    private static final Duration CLAIM_WAIT = Duration.ofSeconds(8);
    private static final Duration POLL_TICK = Duration.ofMillis(50);
    private static final DateTimeFormatter MYSQL_READ_UTC =
            DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSSSSS");

    private static MySQLContainer<?> container;
    private static ConfigurableApplicationContext replicaA;
    private static DeferXScheduler schedulerA;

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
                    "MySQL-W02ExpiredLeaseRecovery", AuthoritativeDdlLoader.MYSQL_DDL_RELATIVE_PATH));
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
        try (Connection root = DriverManager.getConnection(
                container.getJdbcUrl(), "root", container.getPassword());
             Statement grant = root.createStatement()) {
            grant.execute("GRANT PROCESS ON *.* TO 'deferx_test'@'%'");
            grant.execute("FLUSH PRIVILEGES");
        }

        ReplicaDbHolder.dataSource = newReplicaDataSource();
        replicaA = startReplica();
        schedulerA = replicaA.getBean(DeferXScheduler.class);
    }

    @AfterAll
    static void tearDown() {
        ListenerGate.allowAReturn.countDown();
        ListenerGate.replicaAReturned.countDown();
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
        ListenerGate.reset();
        try (Connection conn = openIndependentConnection(); Statement stmt = conn.createStatement()) {
            stmt.execute("TRUNCATE TABLE deferx_task");
            stmt.execute("TRUNCATE TABLE demo_orders");
        }
    }

    @Test
    void shouldRecoverExpiredLeaseWithoutChangingAttemptsThenRejectStaleWriteOnMysql57()
            throws SQLException {
        ConfigurableApplicationContext replicaB = null;
        try {
        try (Connection arrange = openIndependentConnection();
             PreparedStatement insert = arrange.prepareStatement(
                     "INSERT INTO demo_orders (order_id, closed) VALUES (?, 0)")) {
            insert.setLong(1, ORDER_ID);
            insert.executeUpdate();
        }

        ScheduleResult created = schedulerA.schedule(
                new OrderTimeoutEvent(ORDER_ID), Instant.parse("2020-01-01T00:00:00Z"));
        assertThat(created).isInstanceOf(ScheduleResult.Created.class);
        UUID taskId = ((ScheduleResult.Created) created).taskId();

        DualReplicaTestHarness.awaitLatch(
                ListenerGate.replicaAEntered, LISTENER_WAIT, "副本 A 进入监听并占用唯一执行槽");

        TaskRow claimed;
        int lockWaitTimeoutSec;
        try (Connection observer = openIndependentConnection()) {
            claimed = readTask(observer, taskId);
            lockWaitTimeoutSec = readLockWaitTimeoutSeconds(observer);
        }
        assertThat(claimed.status()).as("领取后应为 PROCESSING").isEqualTo(STATUS_PROCESSING);
        assertThat(claimed.attempts()).as("本轮领取已消耗 1 次").isEqualTo(1);
        assertThat(claimed.claimToken()).as("领取后必须写入 claim_token").isNotNull();
        assertThat(claimed.leaseUntil()).as("领取后必须写入租约").isNotNull();
        UUID originalToken = claimed.claimToken();
        Instant originalLeaseUntil = claimed.leaseUntil();
        assertThat(lockWaitTimeoutSec)
                .as("有效锁等待时限必须长于本片持锁窗口")
                .isGreaterThanOrEqualTo(10);

        try (Connection holder = openIndependentConnection()) {
            holder.setAutoCommit(false);
            int holderThreadId = readConnectionId(holder);
            Instant remainingAtLock = lockRowForUpdate(holder, taskId);
            Duration remainingLease = Duration.between(remainingAtLock, originalLeaseUntil);
            assertThat(remainingLease)
                    .as("持锁开始时租约必须仍有效。dbNow=%s leaseUntil=%s", remainingAtLock, originalLeaseUntil)
                    .isPositive();
            long holdStartNanos = System.nanoTime();
            try {
                awaitLockWaitBlockedBy(holderThreadId, WAITER_WAIT);
                awaitLeaseExpiredWhileWaiterPresent(holderThreadId, originalLeaseUntil, EXPIRY_WAIT);
            } finally {
                holder.rollback();
                long holdMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - holdStartNanos);
                assertThat(holdMillis)
                        .as("持锁时长必须覆盖剩余租期，且短于有效锁等待时限")
                        .isGreaterThan(remainingLease.toMillis())
                        .isLessThan(TimeUnit.SECONDS.toMillis(lockWaitTimeoutSec));
            }
            awaitNoLockWaitBlockedBy(holderThreadId, WAITER_WAIT);
        }

        TaskRow refused;
        try (Connection observer = openIndependentConnection()) {
            refused = readTask(observer, taskId);
        }
        assertThat(refused.status()).as("跨期续租拒绝后仍是 PROCESSING").isEqualTo(STATUS_PROCESSING);
        assertThat(refused.attempts()).as("拒绝续租不得改 attempts").isEqualTo(1);
        assertThat(refused.claimToken()).as("拒绝续租不得换 token").isEqualTo(originalToken);
        assertThat(refused.leaseUntilRaw()).as("拒绝续租须保持原租约").isEqualTo(claimed.leaseUntilRaw());

        RecoveredPending recovered = awaitRecoveredPending(taskId, originalToken, RECOVERY_WAIT);
        assertThat(ListenerGate.replicaBEntered.getCount())
                .as("恢复时副本 A 仍占槽，不得已有第二次监听入口")
                .isEqualTo(1L);
        assertThat(recovered.row().attempts())
                .as("过期恢复不增加、不返还已消耗次数")
                .isEqualTo(1);
        assertThat(recovered.row().claimToken()).as("恢复后必须清空 claim_token").isNull();
        assertThat(recovered.row().leaseUntil()).as("恢复后必须清空 lease_until").isNull();
        assertThat(recovered.row().claimedAt()).as("恢复后必须清空 claimed_at").isNull();
        assertThat(recovered.row().executionDeadline()).as("恢复后必须清空 execution_deadline").isNull();
        assertThat(recovered.row().finishedAt()).as("恢复不得进入终态").isNull();
        assertThat(recovered.row().executeAt())
                .as("退避 execute_at 必须按恢复裁决时间后移，不得沿用原计划时间")
                .isAfter(originalLeaseUntil);
        Duration remainingBackoff = Duration.between(recovered.observedAt(), recovered.row().executeAt());
        assertThat(remainingBackoff)
                .as("首次过期恢复退避应为 initialBackoff=2s（观察点略晚于裁决点）。observed=%s executeAt=%s",
                        recovered.observedAt(), recovered.row().executeAt())
                .isGreaterThan(Duration.ZERO)
                .isLessThanOrEqualTo(INITIAL_BACKOFF.plusMillis(500));
        System.out.println("[W02-MySQL 过期恢复] " + recovered.row()
                + " observedAt=" + recovered.observedAt()
                + " remainingBackoff=" + remainingBackoff);

        ReplicaDbHolder.dataSource = newReplicaDataSource();
        replicaB = startReplica();
        DualReplicaTestHarness.awaitLatch(
                ListenerGate.replicaBEntered, CLAIM_WAIT, "副本 B 在退避到期后领取并进入监听");

        TaskRow byB;
        try (Connection observer = openIndependentConnection()) {
            byB = readTask(observer, taskId);
        }
        assertThat(byB.status()).as("B 再领后应为 PROCESSING").isEqualTo(STATUS_PROCESSING);
        assertThat(byB.attempts()).as("B 到期再领才增加一次").isEqualTo(2);
        assertThat(byB.claimToken()).as("B 必须取得新 token").isNotNull().isNotEqualTo(originalToken);
        System.out.println("[W02-MySQL B 再领] " + byB);

        ListenerGate.allowAReturn.countDown();
        DualReplicaTestHarness.awaitLatch(
                ListenerGate.replicaAReturned, CLAIM_WAIT, "副本 A 监听已返回并完成业务写");
        awaitStaleWriteSettled(taskId, byB, Duration.ofSeconds(3));

        TaskRow afterStale;
        try (Connection observer = openIndependentConnection()) {
            afterStale = readTask(observer, taskId);
        }
        assertThat(afterStale.status()).as("旧令牌迟到回写不得覆盖新领取").isEqualTo(STATUS_PROCESSING);
        assertThat(afterStale.attempts()).as("迟到回写不得改 attempts").isEqualTo(2);
        assertThat(afterStale.claimToken()).as("迟到回写不得改 B 的 token").isEqualTo(byB.claimToken());
        assertThat(afterStale.leaseUntilRaw()).as("迟到回写不得改 B 的租约").isEqualTo(byB.leaseUntilRaw());
        assertThat(afterStale.finishedAt()).as("迟到回写不得写成终态").isNull();
        System.out.println("[W02-MySQL 迟到回写] " + afterStale);
        } finally {
            ListenerGate.allowAReturn.countDown();
            ListenerGate.allowBReturn.countDown();
            if (replicaB != null) {
                replicaB.close();
            }
        }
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
            }
            if (last.status() == STATUS_PENDING
                    && last.attempts() == 1
                    && last.claimToken() == null
                    && last.leaseUntil() == null) {
                return new RecoveredPending(last, lastNow);
            }
            tick(POLL_TICK);
        }
        throw new AssertionError("过期恢复未把任务带回 PENDING 且保持 attempts=1（" + timeout
                + "） last=" + last + " originalToken=" + originalToken + " dbNow=" + lastNow);
    }

    private static void awaitStaleWriteSettled(UUID taskId, TaskRow expected, Duration timeout)
            throws SQLException {
        long deadline = System.nanoTime() + timeout.toNanos();
        long stableNanos = 0L;
        TaskRow last = null;
        while (System.nanoTime() < deadline) {
            try (Connection observer = openIndependentConnection()) {
                last = readTask(observer, taskId);
            }
            if (last.status() == STATUS_PROCESSING
                    && last.attempts() == expected.attempts()
                    && expected.claimToken().equals(last.claimToken())
                    && expected.leaseUntilRaw().equals(last.leaseUntilRaw())) {
                if (stableNanos == 0L) {
                    stableNanos = System.nanoTime();
                } else if (System.nanoTime() - stableNanos >= Duration.ofMillis(200).toNanos()) {
                    return;
                }
            } else if (last.status() != STATUS_PROCESSING || last.attempts() != expected.attempts()) {
                throw new AssertionError("旧令牌迟到回写覆盖了新领取 last=" + last + " expected=" + expected);
            } else {
                stableNanos = 0L;
            }
            tick(POLL_TICK);
        }
        throw new AssertionError("等待迟到回写窗口结束超时（" + timeout + "） last=" + last);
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
                "--deferx.worker.shutdown-timeout=3s",
                "--deferx.execution.lease-duration=2s",
                "--deferx.execution.renew-interval=500ms",
                "--deferx.execution.max-duration=30s",
                "--deferx.retry.initial-backoff=2s",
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

    record LockWaitSnapshot(long waitingThread, String waitingQuery, String waitingSeconds, String waitingState) {}

    static final class ReplicaDbHolder {
        static DataSource dataSource;
    }

    static final class ListenerGate {
        static volatile CountDownLatch replicaAEntered = new CountDownLatch(1);
        static volatile CountDownLatch allowAReturn = new CountDownLatch(1);
        static volatile CountDownLatch replicaAReturned = new CountDownLatch(1);
        static volatile CountDownLatch replicaBEntered = new CountDownLatch(1);
        static volatile CountDownLatch allowBReturn = new CountDownLatch(1);
        static final AtomicInteger entries = new AtomicInteger();

        static void reset() {
            replicaAEntered = new CountDownLatch(1);
            allowAReturn = new CountDownLatch(1);
            replicaAReturned = new CountDownLatch(1);
            replicaBEntered = new CountDownLatch(1);
            allowBReturn = new CountDownLatch(1);
            entries.set(0);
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
            // 同一订单会被过期恢复后再领：先进入栅栏再改业务行，避免 A 未提交的行锁挡住 B 的入口计数
            int n = ListenerGate.entries.incrementAndGet();
            if (n == 1) {
                ListenerGate.replicaAEntered.countDown();
                DualReplicaTestHarness.awaitLatch(ListenerGate.allowAReturn, LISTENER_WAIT, "放行副本 A 监听返回");
            } else {
                ListenerGate.replicaBEntered.countDown();
                DualReplicaTestHarness.awaitLatch(ListenerGate.allowBReturn, LISTENER_WAIT, "放行副本 B 监听返回");
            }
            jdbcTemplate.update("UPDATE demo_orders SET closed = 1 WHERE order_id = ?", event.orderId());
            if (n == 1) {
                ListenerGate.replicaAReturned.countDown();
            }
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
            return new DataSourceTransactionManager(ds);
        }

        @Bean
        OrderCloseService orderCloseService(DataSource ds) {
            return new OrderCloseService(ds);
        }
    }
}
