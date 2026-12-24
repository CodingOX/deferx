package io.github.codingox.deferx.scheduler;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import com.zaxxer.hikari.HikariPoolMXBean;
import io.github.codingox.deferx.DeferXKey;
import io.github.codingox.deferx.DeferXListener;
import io.github.codingox.deferx.DeferXScheduler;
import io.github.codingox.deferx.DeferXType;
import io.github.codingox.deferx.ScheduleResult;
import io.github.codingox.deferx.internal.jdbc.DeferXDbTimeouts;
import io.github.codingox.deferx.internal.worker.DeferXWorker;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.DbCallEvent;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.DbOperation;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.DbOutcomeKind;
import io.github.codingox.deferx.probe.DualReplicaTestHarness;
import org.junit.jupiter.api.AfterEach;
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
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.annotation.EnableTransactionManagement;
import org.springframework.transaction.annotation.Transactional;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 工单 #13 切片 1（AC 1）双库抽象容器测试：
 * 覆盖三组对照（真实锁等待超时 + 池归还会话无污染、未取得连接写入未开始、W-02 锁后明确拒绝 + 停续租）
 * 并记录实际生效的连接获取、锁等待、SQL 时限及来源。
 *
 * @author CodingOX
 * @since 2026-12-24
 */
@Tag("container")
@Timeout(60)
abstract class AbstractIssue13TimeoutAndClassificationContainerTest {

    protected static final short STATUS_PROCESSING = 1;
    protected static final long ORDER_ID = 13001L;
    protected static final Duration LISTENER_WAIT = Duration.ofSeconds(30);
    protected static final Duration WAITER_APPEAR_WAIT = Duration.ofSeconds(8);
    protected static final Duration HOLD_LOCK_DURATION = Duration.ofSeconds(7);
    protected static final Duration MAX_EXPECTED_LOCK_WAIT = Duration.ofMillis(6500);
    protected static final Duration POLL_TICK = Duration.ofMillis(50);

    private HikariDataSource workerPool;
    private ConfigurableApplicationContext context;
    private DeferXScheduler deferX;
    private DeferXWorker worker;
    private RecordingObserver observerEvents;

    protected abstract String jdbcUrl();

    protected abstract String username();

    protected abstract String password();

    protected abstract String driverClassName();

    protected abstract Connection openIndependentConnection() throws SQLException;

    protected abstract int readSessionId(Connection conn) throws SQLException;

    protected abstract Instant lockRowForUpdateAndReadDbNow(Connection holder, UUID taskId) throws SQLException;

    protected abstract Instant readDbNow(Connection observer) throws SQLException;

    protected abstract TaskLeaseRow readTaskLease(Connection conn, UUID taskId) throws SQLException;

    protected abstract LockWaitSnapshot readLockWaitBlockedBy(Connection observer, int holderSessionId)
            throws SQLException;

    protected abstract String readEffectiveDefaultLockTimeout(Connection observer) throws SQLException;

    protected abstract String expectedDefaultLockTimeoutAfterRestore();

    protected abstract String expectedLockWaitSource();

    protected abstract String expectedSqlTimeoutSource();

    protected abstract String expectedLockTimeoutDetailMarker();

    @BeforeEach
    void resetState() throws SQLException {
        ListenerGate.reset();
        observerEvents = new RecordingObserver();
        try (Connection conn = openIndependentConnection(); Statement stmt = conn.createStatement()) {
            stmt.execute("TRUNCATE TABLE deferx_task");
            stmt.execute("TRUNCATE TABLE demo_orders");
        }
    }

    @AfterEach
    void stopContext() {
        ListenerGate.allowReturn.countDown();
        if (context != null) {
            context.close();
            context = null;
        }
        if (workerPool != null) {
            workerPool.close();
            workerPool = null;
        }
        deferX = null;
        worker = null;
    }

    /**
     * 对照组 1：真实行锁等待超时（7s 持锁期间于 6.5s 内因 DB 锁等待超时退出）+ 池归还会话无污染。
     */
    @Test
    void shouldExitRenewLockWaitWithinFiniteTimeoutBeforeSevenSecondHoldEnds() throws SQLException {
        startWorkerApp(Duration.ofSeconds(20), Duration.ofMillis(400), Duration.ofSeconds(60), 3, 1500L);
        insertOrderRow();

        ScheduleResult result = deferX.schedule(
                new OrderTimeoutEvent(ORDER_ID), Instant.parse("2020-01-01T00:00:00Z"));
        assertThat(result).isInstanceOf(ScheduleResult.Created.class);
        UUID taskId = ((ScheduleResult.Created) result).taskId();

        DualReplicaTestHarness.awaitLatch(
                ListenerGate.entered, LISTENER_WAIT, "到期任务进入监听并阻塞，保持本轮租约");

        TaskLeaseRow before;
        String serverDefaultLockTimeout;
        try (Connection observer = openIndependentConnection()) {
            serverDefaultLockTimeout = readEffectiveDefaultLockTimeout(observer);
        }

        boolean waiterExitedEarly = false;
        long waitedMillis;
        try (Connection holder = openIndependentConnection()) {
            holder.setAutoCommit(false);
            int holderSessionId = readSessionId(holder);
            Instant lockedDbNow = lockRowForUpdateAndReadDbNow(holder, taskId);
            before = readTaskLease(holder, taskId);
            assertThat(before.status()).isEqualTo(STATUS_PROCESSING);
            assertThat(before.attempts()).isEqualTo(1);
            assertThat(before.claimToken()).isNotNull();

            Duration remainingLease = Duration.between(lockedDbNow, before.leaseUntil());
            assertThat(remainingLease)
                    .as("本案需保持租约未过期，证明续租因锁等待超时失败而非租约过期拒绝。remaining=%s", remainingLease)
                    .isGreaterThan(HOLD_LOCK_DURATION);

            LockWaitSnapshot firstWaiter = awaitLockWaitBlockedBy(holderSessionId, WAITER_APPEAR_WAIT);
            long holdStartNanos = System.nanoTime();
            long holdDeadlineNanos = holdStartNanos + HOLD_LOCK_DURATION.toNanos();
            try {
                while (System.nanoTime() < holdDeadlineNanos) {
                    LockWaitSnapshot current;
                    try (Connection observer = openIndependentConnection()) {
                        current = readLockWaitBlockedBy(observer, holderSessionId);
                    }
                    if (current == null) {
                        waiterExitedEarly = true;
                        break;
                    }
                    tick(POLL_TICK);
                }
                waitedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - holdStartNanos);
            } finally {
                holder.rollback();
            }

            System.out.println("[Issue13-Slice1 GREEN LockWait] serverDefaultLockTimeout=" + serverDefaultLockTimeout
                    + " | firstWaiter=" + firstWaiter
                    + " | waitedMillis=" + waitedMillis
                    + " | waiterExitedEarly=" + waiterExitedEarly
                    + " | holdLimitMs=" + HOLD_LOCK_DURATION.toMillis());
        }

        DbCallEvent renewFailure = observerEvents.awaitEvent(
                e -> e.operation() == DbOperation.RENEW
                        && e.taskId().equals(taskId)
                        && e.outcome() == DbOutcomeKind.DB_LOCK_OR_SQL_FAILED,
                Duration.ofSeconds(3),
                "等待 RENEW 锁等待超时诊断事件");

        DeferXDbTimeouts.DbTimeoutSnapshot timeouts = renewFailure.effectiveTimeouts();
        System.out.println("[Issue13-Slice1 GREEN Timeouts] event=" + renewFailure.outcome()
                + " writeStarted=" + renewFailure.writeStarted()
                + " durationMs=" + TimeUnit.NANOSECONDS.toMillis(renewFailure.durationNanos())
                + " snapshot=" + timeouts
                + " detail=" + renewFailure.detail());

        assertThat(waiterExitedEarly)
                .as("独立连接持行锁 7 秒期间，Worker 续租必须在有限锁等待时限内（<= %dms）因 DB 锁等待超时退出，"
                                + "actualWaitedMs=%d, serverDefault=%s",
                        MAX_EXPECTED_LOCK_WAIT.toMillis(), waitedMillis, serverDefaultLockTimeout)
                .isTrue();
        assertThat(waitedMillis).isLessThanOrEqualTo(MAX_EXPECTED_LOCK_WAIT.toMillis());
        assertThat(renewFailure.writeStarted()).as("锁等待超时发生在 FOR UPDATE，写入尚未开始").isFalse();
        assertThat(renewFailure.detail())
                .as("锁等待超时诊断摘要必须包含数据库错误码/SQLState 标记 %s，实际=%s",
                        expectedLockTimeoutDetailMarker(), renewFailure.detail())
                .contains(expectedLockTimeoutDetailMarker());
        assertThat(timeouts).isNotNull();
        assertThat(timeouts.connectionTimeoutMillis()).isEqualTo(1500L);
        assertThat(timeouts.connectionTimeoutSource()).isEqualTo("pool.getConnectionTimeout");
        assertThat(timeouts.lockWaitTimeoutMillis()).isEqualTo(5000L);
        assertThat(timeouts.lockWaitTimeoutSource()).isEqualTo(expectedLockWaitSource());
        assertThat(timeouts.sqlTimeoutMillis()).isEqualTo(10000L);
        assertThat(timeouts.sqlTimeoutSource()).isEqualTo(expectedSqlTimeoutSource());

        TaskLeaseRow after;
        try (Connection observer = openIndependentConnection()) {
            after = readTaskLease(observer, taskId);
        }
        assertThat(after.status())
                .as("锁等待超时不得把任务标为失败或释放回 PENDING")
                .isEqualTo(STATUS_PROCESSING);
        assertThat(after.claimToken()).isEqualTo(before.claimToken());
        assertThat(after.attempts()).isEqualTo(1);

        // 停止 Worker 后借出连接池全部连接，确认 1205/55P03 后会话级锁等待超时未被污染
        ListenerGate.allowReturn.countDown();
        worker.stop();
        List<String> poolSessionTimeouts = inspectAllPooledLockTimeouts();
        System.out.println("[Issue13-Slice1 GREEN PoolSessionCheck] expected="
                + expectedDefaultLockTimeoutAfterRestore() + " actual=" + poolSessionTimeouts);
        assertThat(poolSessionTimeouts)
                .isNotEmpty()
                .allSatisfy(v -> assertThat(v)
                        .as("归还连接池的会话锁等待超时必须已恢复，不得残留 5s/5000ms")
                        .isEqualTo(expectedDefaultLockTimeoutAfterRestore()));
    }

    /**
     * 对照组 2：耗尽连接池触发连接获取超时，分类为 CONNECTION_ACQUISITION_FAILED 且写入未开始、DB 原文不变。
     */
    @Test
    void shouldClassifyConnectionStarvationWithoutStartingWrite() throws SQLException {
        startWorkerApp(Duration.ofSeconds(20), Duration.ofMillis(300), Duration.ofSeconds(60), 3, 800L);
        insertOrderRow();

        ScheduleResult result = deferX.schedule(
                new OrderTimeoutEvent(ORDER_ID), Instant.parse("2020-01-01T00:00:00Z"));
        assertThat(result).isInstanceOf(ScheduleResult.Created.class);
        UUID taskId = ((ScheduleResult.Created) result).taskId();

        DualReplicaTestHarness.awaitLatch(
                ListenerGate.entered, LISTENER_WAIT, "到期任务进入监听并阻塞，持有 1 条池连接");

        TaskLeaseRow before;
        try (Connection observer = openIndependentConnection()) {
            before = readTaskLease(observer, taskId);
        }
        assertThat(before.status()).isEqualTo(STATUS_PROCESSING);

        List<Connection> held = new ArrayList<>();
        try {
            HikariPoolMXBean poolMx = workerPool.getHikariPoolMXBean();
            // 监听本身已占用 1 条事务连接，继续借光剩余池连接使池满且无空闲
            while (poolMx.getIdleConnections() > 0 || poolMx.getActiveConnections() < workerPool.getMaximumPoolSize()) {
                held.add(workerPool.getConnection());
            }
            assertThat(poolMx.getActiveConnections()).isEqualTo(workerPool.getMaximumPoolSize());
            assertThat(poolMx.getIdleConnections()).isZero();

            DbCallEvent starvation = observerEvents.awaitEvent(
                    e -> e.operation() == DbOperation.RENEW
                            && taskId.equals(e.taskId())
                            && e.outcome() == DbOutcomeKind.CONNECTION_ACQUISITION_FAILED,
                    Duration.ofSeconds(5),
                    "等待连接饥饿触发 CONNECTION_ACQUISITION_FAILED");

            long durationMs = TimeUnit.NANOSECONDS.toMillis(starvation.durationNanos());
            System.out.println("[Issue13-Slice1 GREEN Starvation] active=" + poolMx.getActiveConnections()
                    + " idle=" + poolMx.getIdleConnections()
                    + " outcome=" + starvation.outcome()
                    + " writeStarted=" + starvation.writeStarted()
                    + " durationMs=" + durationMs
                    + " detail=" + starvation.detail());

            assertThat(starvation.writeStarted())
                    .as("连接尚未取得，写入必须为未开始")
                    .isFalse();
            assertThat(durationMs)
                    .as("应真实经历 HikariCP 800ms connectionTimeout 等待")
                    .isGreaterThanOrEqualTo(650L);

            TaskLeaseRow after;
            try (Connection observer = openIndependentConnection()) {
                after = readTaskLease(observer, taskId);
            }
            assertThat(after.status()).isEqualTo(STATUS_PROCESSING);
            assertThat(after.attempts()).isEqualTo(before.attempts());
            assertThat(after.claimToken()).isEqualTo(before.claimToken());
            assertThat(after.leaseUntil()).isEqualTo(before.leaseUntil());
        } finally {
            for (Connection conn : held) {
                try {
                    conn.close();
                } catch (SQLException ignored) {
                    // 测试收尾忽略已失效连接
                }
            }
        }
    }

    /**
     * 对照组 3：W-02 跨租约等待后由 DB 明确拒绝，标记 EXPLICIT_REFUSAL、租约不变且不再继续发起续租。
     */
    @Test
    void shouldStopRenewingAfterExplicitCrossLeaseRefusalOnW02() throws SQLException {
        startWorkerApp(Duration.ofSeconds(2), Duration.ofMillis(400), Duration.ofSeconds(30), 3, 1500L);
        insertOrderRow();

        ScheduleResult result = deferX.schedule(
                new OrderTimeoutEvent(ORDER_ID), Instant.parse("2020-01-01T00:00:00Z"));
        assertThat(result).isInstanceOf(ScheduleResult.Created.class);
        UUID taskId = ((ScheduleResult.Created) result).taskId();

        DualReplicaTestHarness.awaitLatch(
                ListenerGate.entered, LISTENER_WAIT, "到期任务进入监听并阻塞，保持本轮租约");

        TaskLeaseRow before;
        try (Connection holder = openIndependentConnection()) {
            holder.setAutoCommit(false);
            int holderSessionId = readSessionId(holder);
            Instant lockedDbNow = lockRowForUpdateAndReadDbNow(holder, taskId);
            before = readTaskLease(holder, taskId);
            Duration remainingLease = Duration.between(lockedDbNow, before.leaseUntil());
            assertThat(remainingLease)
                    .as("持锁开始时租约必须仍有效，才能命中等待中途过期。dbNow=%s leaseUntil=%s",
                            lockedDbNow, before.leaseUntil())
                    .isPositive()
                    .isLessThan(Duration.ofSeconds(5));

            try {
                LockWaitSnapshot waiter = awaitLockWaitBlockedBy(holderSessionId, WAITER_APPEAR_WAIT);
                Instant expiredDbNow = awaitLeaseExpiredWhileWaiterPresent(
                        holderSessionId, before.leaseUntil(), Duration.ofSeconds(6));
                System.out.println("[Issue13-Slice1 GREEN W02Lock] waiter=" + waiter
                        + " remainingLease=" + remainingLease
                        + " expiredDbNow=" + expiredDbNow
                        + " originalLeaseUntil=" + before.leaseUntil());
            } finally {
                holder.rollback();
            }
        }

        DbCallEvent refusal = observerEvents.awaitEvent(
                e -> e.operation() == DbOperation.RENEW
                        && taskId.equals(e.taskId())
                        && e.outcome() == DbOutcomeKind.EXPLICIT_REFUSAL,
                Duration.ofSeconds(4),
                "等待跨租约锁后明确拒绝事件");

        int renewCountAtRefusal = observerEvents.count(
                e -> e.operation() == DbOperation.RENEW && taskId.equals(e.taskId()));
        // 等待超过 3 个续租周期，确认不再继续发起任何续租
        tick(Duration.ofMillis(1400));
        int renewCountAfterWait = observerEvents.count(
                e -> e.operation() == DbOperation.RENEW && taskId.equals(e.taskId()));

        System.out.println("[Issue13-Slice1 GREEN W02Refusal] outcome=" + refusal.outcome()
                + " writeStarted=" + refusal.writeStarted()
                + " detail=" + refusal.detail()
                + " timeouts=" + refusal.effectiveTimeouts()
                + " renewCountAtRefusal=" + renewCountAtRefusal
                + " renewCountAfterWait=" + renewCountAfterWait);

        assertThat(refusal.writeStarted()).isFalse();
        assertThat(refusal.detail()).isEqualTo("lease-expired");
        assertThat(refusal.effectiveTimeouts().lockWaitTimeoutMillis()).isEqualTo(5000L);
        assertThat(refusal.effectiveTimeouts().lockWaitTimeoutSource()).isEqualTo(expectedLockWaitSource());
        assertThat(refusal.effectiveTimeouts().sqlTimeoutMillis()).isEqualTo(10000L);
        assertThat(refusal.effectiveTimeouts().sqlTimeoutSource()).isEqualTo(expectedSqlTimeoutSource());
        assertThat(renewCountAfterWait)
                .as("明确失权后不得再继续发起后续续租")
                .isEqualTo(renewCountAtRefusal);

        TaskLeaseRow after;
        try (Connection observer = openIndependentConnection()) {
            after = readTaskLease(observer, taskId);
        }
        assertThat(after.status()).isEqualTo(STATUS_PROCESSING);
        assertThat(after.attempts()).isEqualTo(before.attempts());
        assertThat(after.claimToken()).isEqualTo(before.claimToken());
        assertThat(after.leaseUntil()).isEqualTo(before.leaseUntil());
    }

    private List<String> inspectAllPooledLockTimeouts() throws SQLException {
        List<Connection> borrowed = new ArrayList<>();
        List<String> values = new ArrayList<>();
        try {
            int max = workerPool.getMaximumPoolSize();
            for (int i = 0; i < max; i++) {
                Connection conn = workerPool.getConnection();
                borrowed.add(conn);
                values.add(readEffectiveDefaultLockTimeout(conn));
            }
            return values;
        } finally {
            for (Connection conn : borrowed) {
                try {
                    conn.close();
                } catch (SQLException ignored) {
                    // 清理忽略
                }
            }
        }
    }

    private void startWorkerApp(
            Duration leaseDuration,
            Duration renewInterval,
            Duration maxDuration,
            int maxPoolSize,
            long connectionTimeoutMs) {
        HikariConfig config = new HikariConfig();
        config.setPoolName("issue13-worker-pool");
        config.setJdbcUrl(jdbcUrl());
        config.setUsername(username());
        config.setPassword(password());
        config.setDriverClassName(driverClassName());
        config.setMaximumPoolSize(maxPoolSize);
        config.setMinimumIdle(1);
        config.setConnectionTimeout(connectionTimeoutMs);
        workerPool = new HikariDataSource(config);

        DbHolder.dataSource = workerPool;
        SpringApplication app = new SpringApplication(Issue13DemoApp.class);
        app.setWebApplicationType(WebApplicationType.NONE);
        context = app.run(
                "--deferx.redis.enabled=false",
                "--deferx.worker.concurrency=1",
                "--deferx.worker.scan-interval=200ms",
                "--deferx.worker.recovery-interval=60s",
                "--deferx.worker.shutdown-timeout=3s",
                "--deferx.execution.lease-duration=" + leaseDuration.toMillis() + "ms",
                "--deferx.execution.renew-interval=" + renewInterval.toMillis() + "ms",
                "--deferx.execution.max-duration=" + maxDuration.toMillis() + "ms"
        );
        deferX = context.getBean(DeferXScheduler.class);
        worker = context.getBean(DeferXWorker.class);
        worker.setDiagnosticObserver(observerEvents);
    }

    private void insertOrderRow() throws SQLException {
        try (Connection arrange = openIndependentConnection();
             PreparedStatement insert = arrange.prepareStatement(
                     "INSERT INTO demo_orders (order_id, closed) VALUES (?, 0)")) {
            insert.setLong(1, ORDER_ID);
            insert.executeUpdate();
        }
    }

    private LockWaitSnapshot awaitLockWaitBlockedBy(int holderSessionId, Duration timeout) throws SQLException {
        long deadline = System.nanoTime() + timeout.toNanos();
        LockWaitSnapshot last = null;
        while (System.nanoTime() < deadline) {
            try (Connection observer = openIndependentConnection()) {
                last = readLockWaitBlockedBy(observer, holderSessionId);
            }
            if (last != null) {
                return last;
            }
            tick(POLL_TICK);
        }
        throw new AssertionError("未观察到被持锁连接阻塞的真实续租锁等待（" + timeout
                + "） holderSessionId=" + holderSessionId + " last=" + last);
    }

    private Instant awaitLeaseExpiredWhileWaiterPresent(
            int holderSessionId, Instant leaseUntil, Duration timeout) throws SQLException {
        long deadline = System.nanoTime() + timeout.toNanos();
        Instant lastNow = null;
        while (System.nanoTime() < deadline) {
            LockWaitSnapshot waiter;
            try (Connection observer = openIndependentConnection()) {
                lastNow = readDbNow(observer);
                waiter = readLockWaitBlockedBy(observer, holderSessionId);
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

    protected static void tick(Duration wait) {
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

    protected record TaskLeaseRow(short status, int attempts, UUID claimToken, Instant leaseUntil) {}

    protected record LockWaitSnapshot(long waitingSessionId, String waitDetail, String waitingQuery) {}

    static final class RecordingObserver implements WorkerDiagnostics.WorkerDiagnosticObserver {
        private final List<DbCallEvent> events = new CopyOnWriteArrayList<>();

        @Override
        public void onDbCall(DbCallEvent event) {
            events.add(event);
        }

        int count(Predicate<DbCallEvent> predicate) {
            int n = 0;
            for (DbCallEvent e : events) {
                if (predicate.test(e)) {
                    n++;
                }
            }
            return n;
        }

        DbCallEvent awaitEvent(Predicate<DbCallEvent> predicate, Duration timeout, String desc) {
            long deadline = System.nanoTime() + timeout.toNanos();
            while (System.nanoTime() < deadline) {
                for (DbCallEvent e : events) {
                    if (predicate.test(e)) {
                        return e;
                    }
                }
                tick(Duration.ofMillis(30));
            }
            throw new AssertionError(desc + " 超时（" + timeout + "），已观察事件=" + events);
        }
    }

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
    static class Issue13DemoApp {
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
