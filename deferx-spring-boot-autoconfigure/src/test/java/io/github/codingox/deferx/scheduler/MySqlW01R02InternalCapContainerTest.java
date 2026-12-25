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
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * W-01 / R-02 第二案：MySQL 5.7.44 纯 DB。并发 33、预置 40 条到期任务；
 * 严格 2 次 listDue：首轮 LIMIT=32 且实取 32，下一轮 LIMIT=1 且实取 1，满载不发新查询。
 *
 * @author CodingOX
 * @since 2026-12-24
 */
@Tag("container")
@Timeout(90)
class MySqlW01R02InternalCapContainerTest {

    private static final short STATUS_PENDING = 0;
    private static final short STATUS_PROCESSING = 1;
    private static final short STATUS_SUCCESS = 2;
    private static final int CONCURRENCY = 33;
    private static final int INTERNAL_CAP = 32;
    private static final int TASK_COUNT = 40;
    private static final long ORDER_BASE = 15401L;
    private static final Duration WAIT = Duration.ofSeconds(20);
    private static final Duration SCAN_INTERVAL = Duration.ofSeconds(30);

    private static MySQLContainer<?> container;
    private static ConfigurableApplicationContext replica;
    private static DeferXScheduler scheduler;
    private static DeferXWorker worker;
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
                    "MySQL-W01R02InternalCap", AuthoritativeDdlLoader.MYSQL_DDL_RELATIVE_PATH));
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
        replica = startReplica();
        scheduler = replica.getBean(DeferXScheduler.class);
        worker = replica.getBean(DeferXWorker.class);
        worker.setDiagnosticObserver(RECORDER);
    }

    @AfterAll
    static void tearDown() {
        ListenerGate.releaseAll.countDown();
        if (replica != null) {
            replica.close();
        }
        if (container != null) {
            container.stop();
        }
    }

    @BeforeEach
    void cleanTables() throws SQLException {
        worker.stop();
        LIST_DUE_PROBE.reset();
        RECORDER.reset();
        ListenerGate.reset();
        try (Connection conn = openIndependentConnection(); Statement stmt = conn.createStatement()) {
            stmt.execute("TRUNCATE TABLE deferx_task");
            stmt.execute("TRUNCATE TABLE demo_orders");
        }
    }

    @Test
    void shouldCapFirstRoundToInternalLimitThenRefillOneSlotOnMysql57PureDb()
            throws SQLException {
        try (Connection arrange = openIndependentConnection();
             PreparedStatement insert = arrange.prepareStatement(
                     "INSERT INTO demo_orders (order_id, closed) VALUES (?, 0)")) {
            for (int i = 0; i < TASK_COUNT; i++) {
                insert.setLong(1, ORDER_BASE + i);
                insert.executeUpdate();
            }
        }

        Instant due = Instant.parse("2020-01-01T00:00:00Z");
        for (int i = 0; i < TASK_COUNT; i++) {
            ScheduleResult created = scheduler.schedule(new OrderTimeoutEvent(ORDER_BASE + i), due);
            assertThat(created).isInstanceOf(ScheduleResult.Created.class);
        }

        int skipsBefore = worker.fullLoadSkipCount();
        LIST_DUE_PROBE.armed.set(true);
        RECORDER.arm();
        long startedAt = System.nanoTime();
        worker.start();

        DualReplicaTestHarness.awaitLatch(ListenerGate.thirtyTwoEntered, WAIT, "首轮 32 个监听必须进入");
        long thirtyTwoAt = System.nanoTime();
        DualReplicaTestHarness.awaitLatch(ListenerGate.thirtyThreeEntered, WAIT, "剩余 1 槽须在扫描周期前补位第 33 条");
        long thirtyThreeAt = System.nanoTime();
        awaitFullLoadSkips(skipsBefore + 1, WAIT);
        assertThat(TimeUnit.NANOSECONDS.toMillis(thirtyThreeAt - thirtyTwoAt))
                .isLessThan(SCAN_INTERVAL.toMillis() / 2);
        assertThat(TimeUnit.NANOSECONDS.toMillis(thirtyThreeAt - startedAt))
                .isLessThan(SCAN_INTERVAL.toMillis());
        assertThat(ListenerGate.entered.get()).isEqualTo(CONCURRENCY);

        Snapshot second;
        try (Connection observer = openIndependentConnection()) {
            second = snapshot(observer);
        }
        assertThat(second.success()).isEqualTo(0);
        assertThat(second.processing()).isEqualTo(CONCURRENCY);
        assertThat(second.pending()).isEqualTo(TASK_COUNT - CONCURRENCY);
        assertThat(second.pendingWithAttempts()).isEqualTo(0);
        assertThat(LIST_DUE_PROBE.calls)
                .as("内部上限 32 后补 1 即满载，总 listDue 必须严格为 2")
                .hasSize(2);
        assertThat(LIST_DUE_PROBE.calls.get(0).limit()).isEqualTo(INTERNAL_CAP);
        assertThat(LIST_DUE_PROBE.calls.get(0).returnedCount()).isEqualTo(INTERNAL_CAP);
        assertThat(LIST_DUE_PROBE.calls.get(1).limit()).isEqualTo(1);
        assertThat(LIST_DUE_PROBE.calls.get(1).returnedCount()).isEqualTo(1);
        for (WorkerDiagnostics.DiscoveryEvent event : RECORDER.snapshotDiscoveries()) {
            W01R0xProbeSupport.assertDiscoveryInvariant(event, CONCURRENCY);
        }
        System.out.println("[W01-R02-MySQL-Cap32] calls=" + LIST_DUE_PROBE.calls
                + " snapshot=" + second
                + " fullLoadSkips=" + (worker.fullLoadSkipCount() - skipsBefore)
                + " refillMs=" + TimeUnit.NANOSECONDS.toMillis(thirtyThreeAt - thirtyTwoAt));

        ListenerGate.releaseAll.countDown();
    }

    private static void awaitFullLoadSkips(int minTotal, Duration timeout) {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            if (worker.fullLoadSkipCount() >= minTotal) {
                return;
            }
            CountDownLatch tick = new CountDownLatch(1);
            try {
                tick.await(20, TimeUnit.MILLISECONDS);
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                throw new AssertionError("等待满载跳过被中断", ex);
            }
        }
        throw new AssertionError("超时未等到 fullLoadSkipCount >= " + minTotal + "，实际=" + worker.fullLoadSkipCount());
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

    private static ConfigurableApplicationContext startReplica() {
        SpringApplication app = new SpringApplication(ReplicaApp.class);
        app.setWebApplicationType(WebApplicationType.NONE);
        return app.run(
                "--deferx.redis.enabled=false",
                "--deferx.worker.concurrency=" + CONCURRENCY,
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
        static volatile CountDownLatch thirtyTwoEntered = new CountDownLatch(INTERNAL_CAP);
        static volatile CountDownLatch thirtyThreeEntered = new CountDownLatch(1);
        static volatile CountDownLatch releaseAll = new CountDownLatch(1);

        static void reset() {
            entered.set(0);
            thirtyTwoEntered = new CountDownLatch(INTERNAL_CAP);
            thirtyThreeEntered = new CountDownLatch(1);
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
            if (n <= INTERNAL_CAP) {
                ListenerGate.thirtyTwoEntered.countDown();
            }
            if (n == CONCURRENCY) {
                ListenerGate.thirtyThreeEntered.countDown();
            }
            DualReplicaTestHarness.awaitLatch(ListenerGate.releaseAll, WAIT, "第二案不放行任何已开始监听");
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
