package io.github.codingox.deferx.scheduler;

import io.github.codingox.deferx.DeferXKey;
import io.github.codingox.deferx.DeferXListener;
import io.github.codingox.deferx.DeferXScheduler;
import io.github.codingox.deferx.DeferXType;
import io.github.codingox.deferx.ScheduleResult;
import io.github.codingox.deferx.internal.worker.DeferXWorker;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics;
import io.github.codingox.deferx.probe.AuthoritativeDdlLoader;
import io.github.codingox.deferx.probe.BaselineDatabaseContainers;
import io.github.codingox.deferx.probe.DualReplicaTestHarness;
import io.github.codingox.deferx.scheduler.support.W01R0xProbeSupport;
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
import org.springframework.transaction.annotation.EnableTransactionManagement;
import org.springframework.transaction.annotation.Transactional;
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
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * W-01 / R-03：MySQL 5.7.44 纯 DB。覆盖两案（并发 4 / 20 条、并发 33 / 40 条）；
 * 完成首轮快照后放行全部监听，校验每轮上限与相邻非空轮次间隔，积压须持续补位排空。
 *
 * @author CodingOX
 * @since 2026-12-24
 */
@Tag("container")
@Timeout(90)
class MySqlW01R03DrainBacklogContainerTest {

    private static final short STATUS_PENDING = 0;
    private static final short STATUS_PROCESSING = 1;
    private static final short STATUS_SUCCESS = 2;
    private static final int INTERNAL_CAP = 32;
    private static final long ORDER_BASE = 15601L;
    private static final Duration WAIT = Duration.ofSeconds(20);
    private static final Duration SCAN_INTERVAL = Duration.ofSeconds(30);

    private static MySQLContainer<?> container;
    private static final W01R0xProbeSupport.ListDueProbe LIST_DUE_PROBE = new W01R0xProbeSupport.ListDueProbe();
    private static final W01R0xProbeSupport.DiscoveryRecorder RECORDER = new W01R0xProbeSupport.DiscoveryRecorder();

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
                    "MySQL-W01R03DrainBacklog", AuthoritativeDdlLoader.MYSQL_DDL_RELATIVE_PATH));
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
    }

    @AfterAll
    static void tearDown() {
        ListenerGate.releaseAll.countDown();
        if (container != null) {
            container.stop();
        }
    }

    @BeforeEach
    void resetState() throws SQLException {
        LIST_DUE_PROBE.reset();
        RECORDER.reset();
        ListenerGate.reset(4);
        try (Connection conn = openIndependentConnection(); Statement stmt = conn.createStatement()) {
            stmt.execute("TRUNCATE TABLE deferx_task");
            stmt.execute("TRUNCATE TABLE demo_orders");
        }
    }

    @Test
    void shouldKeepRefillingUntilBacklogDrainsOnMysql57PureDb() throws SQLException {
        runDrainCase(4, 20, ORDER_BASE);
    }

    @Test
    void shouldKeepRefillingUntilBacklogDrainsForConcurrency33OnMysql57PureDb() throws SQLException {
        runDrainCase(33, 40, ORDER_BASE + 100);
    }

    private void runDrainCase(int concurrency, int taskCount, long orderBase) throws SQLException {
        ListenerGate.reset(concurrency);
        try (ConfigurableApplicationContext replica = startReplica(concurrency)) {
            DeferXScheduler scheduler = replica.getBean(DeferXScheduler.class);
            DeferXWorker worker = replica.getBean(DeferXWorker.class);
            worker.stop();
            worker.setDiagnosticObserver(RECORDER);

            try (Connection arrange = openIndependentConnection();
                 PreparedStatement insert = arrange.prepareStatement(
                         "INSERT INTO demo_orders (order_id, closed) VALUES (?, 0)")) {
                for (int i = 0; i < taskCount; i++) {
                    insert.setLong(1, orderBase + i);
                    insert.executeUpdate();
                }
            }
            Instant due = Instant.parse("2020-01-01T00:00:00Z");
            for (int i = 0; i < taskCount; i++) {
                ScheduleResult created = scheduler.schedule(new OrderTimeoutEvent(orderBase + i), due);
                assertThat(created).isInstanceOf(ScheduleResult.Created.class);
            }

            LIST_DUE_PROBE.armed.set(true);
            RECORDER.arm();
            long startedAt = System.nanoTime();
            worker.start();

            DualReplicaTestHarness.awaitLatch(
                    ListenerGate.allSlotsEntered, WAIT, "首轮 " + concurrency + " 个监听必须进入");
            long filledAt = System.nanoTime();
            assertThat(ListenerGate.entered.get()).isEqualTo(concurrency);

            Snapshot first;
            try (Connection observer = openIndependentConnection()) {
                first = snapshot(observer);
            }
            assertThat(first.processing()).isEqualTo(concurrency);
            assertThat(first.pending()).isEqualTo(taskCount - concurrency);
            assertThat(first.success()).isEqualTo(0);
            assertThat(first.pendingWithAttempts()).isEqualTo(0);
            assertThat(LIST_DUE_PROBE.calls).isNotEmpty();
            assertThat(LIST_DUE_PROBE.calls.get(0).limit()).isEqualTo(Math.min(concurrency, INTERNAL_CAP));
            assertThat(LIST_DUE_PROBE.calls.get(0).returnedCount()).isEqualTo(Math.min(concurrency, INTERNAL_CAP));

            int callsAfterFirst = LIST_DUE_PROBE.calls.size();
            ListenerGate.releaseAll.countDown();
            Snapshot drained = awaitSnapshot(taskCount, 0, 0, WAIT);
            long drainedAt = System.nanoTime();

            assertThat(TimeUnit.NANOSECONDS.toMillis(drainedAt - filledAt))
                    .isLessThan(SCAN_INTERVAL.toMillis() / 2);
            assertThat(TimeUnit.NANOSECONDS.toMillis(drainedAt - startedAt))
                    .isLessThan(SCAN_INTERVAL.toMillis());
            assertThat(drained.success()).isEqualTo(taskCount);
            assertThat(drained.processing()).isEqualTo(0);
            assertThat(drained.pending()).isEqualTo(0);
            assertThat(LIST_DUE_PROBE.calls.size()).isGreaterThan(callsAfterFirst);

            assertLimitsAndIntervals(concurrency, LIST_DUE_PROBE.calls, RECORDER.snapshotDiscoveries());
            System.out.println("[W01-R03-MySQL c=" + concurrency + "] calls=" + LIST_DUE_PROBE.calls.size()
                    + " limits=" + LIST_DUE_PROBE.limits
                    + " first=" + first
                    + " drained=" + drained
                    + " drainMs=" + TimeUnit.NANOSECONDS.toMillis(drainedAt - filledAt));
            worker.stop();
        } finally {
            ListenerGate.releaseAll.countDown();
        }
    }

    private static void assertLimitsAndIntervals(
            int concurrency,
            List<W01R0xProbeSupport.CandidateCall> calls,
            List<WorkerDiagnostics.DiscoveryEvent> discoveries) {
        int cap = Math.min(concurrency, INTERNAL_CAP);
        for (W01R0xProbeSupport.CandidateCall call : calls) {
            assertThat(call.limit())
                    .as("每轮请求上限必须在 [1, %s] 内，实际=%s", cap, call)
                    .isBetween(1, cap);
            assertThat(call.returnedCount()).isBetween(0, call.limit());
        }
        for (WorkerDiagnostics.DiscoveryEvent event : discoveries) {
            W01R0xProbeSupport.assertDiscoveryInvariant(event, concurrency);
        }
        long maxGapMs = SCAN_INTERVAL.toMillis() / 4;
        long prevNonEmpty = -1L;
        for (W01R0xProbeSupport.CandidateCall call : calls) {
            if (call.returnedCount() <= 0) {
                continue;
            }
            if (prevNonEmpty > 0L) {
                long gapMs = TimeUnit.NANOSECONDS.toMillis(call.timestampNanos() - prevNonEmpty);
                assertThat(gapMs)
                        .as("相邻非空补位轮次间隔不得停顿等定时扫描（阈值 %sms）", maxGapMs)
                        .isLessThan(maxGapMs);
            }
            prevNonEmpty = call.timestampNanos();
        }
    }

    private static Snapshot awaitSnapshot(int success, int processing, int pending, Duration timeout)
            throws SQLException {
        long deadline = System.nanoTime() + timeout.toNanos();
        Snapshot last = null;
        while (System.nanoTime() < deadline) {
            try (Connection observer = openIndependentConnection()) {
                last = snapshot(observer);
            }
            if (last.success() == success && last.processing() == processing && last.pending() == pending) {
                return last;
            }
            CountDownLatch tick = new CountDownLatch(1);
            try {
                tick.await(20, TimeUnit.MILLISECONDS);
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                throw new AssertionError("等待快照被中断", ex);
            }
        }
        throw new AssertionError("超时未等到 success=" + success + " processing=" + processing
                + " pending=" + pending + " last=" + last);
    }

    private static Snapshot snapshot(Connection conn) throws SQLException {
        int pending = 0;
        int processing = 0;
        int success = 0;
        int pendingWithAttempts = 0;
        try (Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT `status`, attempts FROM deferx_task")) {
            while (rs.next()) {
                short status = rs.getShort(1);
                int attempts = rs.getInt(2);
                if (status == STATUS_PENDING) {
                    pending++;
                    if (attempts != 0) {
                        pendingWithAttempts++;
                    }
                } else if (status == STATUS_PROCESSING) {
                    processing++;
                } else if (status == STATUS_SUCCESS) {
                    success++;
                }
            }
        }
        return new Snapshot(pending, processing, success, pendingWithAttempts);
    }

    private static Connection openIndependentConnection() throws SQLException {
        return DriverManager.getConnection(container.getJdbcUrl(), container.getUsername(), container.getPassword());
    }

    private static ConfigurableApplicationContext startReplica(int concurrency) {
        SpringApplication app = new SpringApplication(ReplicaApp.class);
        app.setWebApplicationType(WebApplicationType.NONE);
        return app.run(
                "--deferx.redis.enabled=false",
                "--deferx.worker.concurrency=" + concurrency,
                "--deferx.worker.scan-interval=30s",
                "--deferx.worker.recovery-interval=1h",
                "--deferx.worker.shutdown-timeout=8s",
                "--deferx.execution.lease-duration=30s",
                "--deferx.execution.renew-interval=1h",
                "--deferx.execution.max-duration=60s"
        );
    }

    private static DriverManagerDataSource newReplicaDataSource() {
        DriverManagerDataSource dataSource = new DriverManagerDataSource(
                container.getJdbcUrl(), container.getUsername(), container.getPassword());
        dataSource.setDriverClassName(container.getDriverClassName());
        return dataSource;
    }

    record Snapshot(int pending, int processing, int success, int pendingWithAttempts) {}

    static final class ReplicaDbHolder {
        static DataSource dataSource;
    }

    static final class ListenerGate {
        static final AtomicInteger entered = new AtomicInteger();
        static volatile int targetSlots = 4;
        static volatile CountDownLatch allSlotsEntered = new CountDownLatch(4);
        static volatile CountDownLatch releaseAll = new CountDownLatch(1);

        static void reset(int concurrency) {
            entered.set(0);
            targetSlots = concurrency;
            allSlotsEntered = new CountDownLatch(concurrency);
            releaseAll = new CountDownLatch(1);
        }
    }

    @DeferXType("ORDER_TIMEOUT")
    record OrderTimeoutEvent(@DeferXKey long orderId) {}

    public static class OrderCloseService {
        @DeferXListener
        @Transactional
        public void onTimeout(OrderTimeoutEvent event) {
            int n = ListenerGate.entered.incrementAndGet();
            if (n <= ListenerGate.targetSlots) {
                ListenerGate.allSlotsEntered.countDown();
            }
            DualReplicaTestHarness.awaitLatch(ListenerGate.releaseAll, WAIT, "R-03 首轮快照后再放行全部监听");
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
            return LIST_DUE_PROBE.wrap(ReplicaDbHolder.dataSource);
        }

        @Bean
        PlatformTransactionManager transactionManager(DataSource ds) {
            return new DataSourceTransactionManager(ds);
        }

        @Bean
        OrderCloseService orderCloseService() {
            return new OrderCloseService();
        }
    }
}
