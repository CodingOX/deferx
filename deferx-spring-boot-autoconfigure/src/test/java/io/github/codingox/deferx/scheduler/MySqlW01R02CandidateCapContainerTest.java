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
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DelegatingDataSource;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.annotation.EnableTransactionManagement;
import org.springframework.transaction.annotation.Transactional;
import org.testcontainers.containers.MySQLContainer;

import javax.sql.DataSource;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Locale;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * W-01 / R-02 第一案：MySQL 5.7.44 纯 DB。并发 4、预置 20 条到期任务；
 * 首轮 listDue 绑定 {@code LIMIT=4}，挡住四个监听后独立连接看到 4 条 PROCESSING / 16 条 PENDING；
 * 只放行其中一个完成后，还槽补位轮 {@code LIMIT=1}，在扫描周期前进入第五个监听。
 *
 * @author CodingOX
 * @since 2026-12-24
 */
@Tag("container")
@Timeout(60)
class MySqlW01R02CandidateCapContainerTest {

    private static final short STATUS_PENDING = 0;
    private static final short STATUS_PROCESSING = 1;
    private static final short STATUS_SUCCESS = 2;
    private static final int CONCURRENCY = 4;
    private static final int TASK_COUNT = 20;
    private static final long ORDER_BASE = 15201L;
    private static final Duration WAIT = Duration.ofSeconds(15);
    private static final Duration SCAN_INTERVAL = Duration.ofSeconds(30);

    private static MySQLContainer<?> container;
    private static ConfigurableApplicationContext replica;
    private static DeferXScheduler scheduler;
    private static DeferXWorker worker;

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
                    "MySQL-W01R02CandidateCap", AuthoritativeDdlLoader.MYSQL_DDL_RELATIVE_PATH));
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
    }

    @AfterAll
    static void tearDown() {
        ListenerGate.releaseFirst.countDown();
        ListenerGate.releaseRest.countDown();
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
        ListDueProbe.reset();
        ListenerGate.reset();
        try (Connection conn = openIndependentConnection(); Statement stmt = conn.createStatement()) {
            stmt.execute("TRUNCATE TABLE deferx_task");
            stmt.execute("TRUNCATE TABLE demo_orders");
        }
    }

    @Test
    void shouldCapFirstRoundToConcurrencyThenRefillOneSlotOnMysql57PureDb()
            throws SQLException, InterruptedException {
        try (Connection arrange = openIndependentConnection();
             PreparedStatement insert = arrange.prepareStatement(
                     "INSERT INTO demo_orders (order_id, closed) VALUES (?, 0)")) {
            for (int i = 0; i < TASK_COUNT; i++) {
                insert.setLong(1, ORDER_BASE + i);
                insert.executeUpdate();
            }
        }

        UUID[] taskIds = new UUID[TASK_COUNT];
        Instant due = Instant.parse("2020-01-01T00:00:00Z");
        for (int i = 0; i < TASK_COUNT; i++) {
            ScheduleResult created = scheduler.schedule(new OrderTimeoutEvent(ORDER_BASE + i), due);
            assertThat(created).isInstanceOf(ScheduleResult.Created.class);
            taskIds[i] = ((ScheduleResult.Created) created).taskId();
        }

        ListDueProbe.armed.set(true);
        long startedAt = System.nanoTime();
        worker.start();

        DualReplicaTestHarness.awaitLatch(ListenerGate.fourEntered, WAIT, "首轮四个监听必须进入");
        long fourEnteredAt = System.nanoTime();
        assertThat(ListenerGate.entered.get())
                .as("挡住首轮四条时不得再交接更多监听")
                .isEqualTo(CONCURRENCY);

        Snapshot first;
        try (Connection observer = openIndependentConnection()) {
            first = snapshot(observer);
        }
        assertThat(first.processing()).as("首轮独立连接 PROCESSING").isEqualTo(CONCURRENCY);
        assertThat(first.pending()).as("首轮独立连接 PENDING").isEqualTo(TASK_COUNT - CONCURRENCY);
        assertThat(first.success()).as("首轮尚无成功").isEqualTo(0);
        assertThat(first.pendingWithAttempts()).as("未领取行 attempts 必须为 0").isEqualTo(0);
        assertThat(ListDueProbe.limits)
                .as("首轮必须发出 listDue，且 LIMIT 绑定空槽")
                .isNotEmpty();
        int firstLimit = ListDueProbe.limits.get(0);
        assertThat(firstLimit)
                .as("首轮请求上限不得超过并发 4；超限即使终态正确也失败")
                .isEqualTo(CONCURRENCY);
        assertThat(first.processing())
                .as("返回数 ≤ 请求上限 ≤ 实际预留 ≤ min(空槽, 32)")
                .isLessThanOrEqualTo(firstLimit);

        ListenerGate.releaseFirst.countDown();
        DualReplicaTestHarness.awaitLatch(ListenerGate.fifthEntered, WAIT, "还槽后须在扫描周期前补位第五条");
        long fifthEnteredAt = System.nanoTime();
        assertThat(TimeUnit.NANOSECONDS.toMillis(fifthEnteredAt - fourEnteredAt))
                .as("第五条须由还槽唤醒，不得等 %s 扫描定时器".formatted(SCAN_INTERVAL))
                .isLessThan(SCAN_INTERVAL.toMillis() / 2);
        assertThat(TimeUnit.NANOSECONDS.toMillis(fifthEnteredAt - startedAt))
                .as("补位必须发生在首轮扫描周期内")
                .isLessThan(SCAN_INTERVAL.toMillis());

        Snapshot second;
        try (Connection observer = openIndependentConnection()) {
            second = snapshot(observer);
        }
        assertThat(second.success()).as("只放行其中一个后应有 1 条 SUCCESS").isEqualTo(1);
        assertThat(second.processing()).as("三条仍阻塞 + 补位一条 = 4 条 PROCESSING").isEqualTo(CONCURRENCY);
        assertThat(second.pending()).as("剩余未领取").isEqualTo(TASK_COUNT - CONCURRENCY - 1);
        assertThat(second.pendingWithAttempts()).as("未领取行 attempts 仍为 0").isEqualTo(0);
        assertThat(ListDueProbe.limits.size())
                .as("还槽补位必须再发一次 listDue")
                .isGreaterThanOrEqualTo(2);
        int refillLimit = ListDueProbe.limits.get(1);
        assertThat(refillLimit)
                .as("单槽归还后的补位轮请求上限必须为 1")
                .isEqualTo(1);
        System.out.println("[W01-R02-MySQL] limits=" + ListDueProbe.limits
                + " first=" + first
                + " second=" + second
                + " refillMs=" + TimeUnit.NANOSECONDS.toMillis(fifthEnteredAt - fourEnteredAt));

        ListenerGate.releaseRest.countDown();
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

    static final class ListDueProbe {
        static final AtomicBoolean armed = new AtomicBoolean();
        static final List<Integer> limits = new CopyOnWriteArrayList<>();

        static void reset() {
            armed.set(false);
            limits.clear();
        }
    }

    static final class ListenerGate {
        static final AtomicInteger entered = new AtomicInteger();
        static volatile CountDownLatch fourEntered = new CountDownLatch(CONCURRENCY);
        static volatile CountDownLatch fifthEntered = new CountDownLatch(1);
        static volatile CountDownLatch releaseFirst = new CountDownLatch(1);
        static volatile CountDownLatch releaseRest = new CountDownLatch(1);

        static void reset() {
            entered.set(0);
            fourEntered = new CountDownLatch(CONCURRENCY);
            fifthEntered = new CountDownLatch(1);
            releaseFirst = new CountDownLatch(1);
            releaseRest = new CountDownLatch(1);
        }
    }

    static final class ProbingDataSource extends DelegatingDataSource {
        ProbingDataSource(DataSource target) {
            super(target);
        }

        @Override
        public Connection getConnection() throws SQLException {
            return probeConnection(super.getConnection());
        }

        @Override
        public Connection getConnection(String username, String password) throws SQLException {
            return probeConnection(super.getConnection(username, password));
        }

        private static Connection probeConnection(Connection conn) {
            return (Connection) Proxy.newProxyInstance(
                    Connection.class.getClassLoader(),
                    new Class<?>[] {Connection.class},
                    (proxy, method, args) -> {
                        try {
                            if ("prepareStatement".equals(method.getName())
                                    && args != null && args.length >= 1 && args[0] instanceof String sql
                                    && isListDueSql(sql)) {
                                PreparedStatement ps = (PreparedStatement) method.invoke(conn, args);
                                return probeListDue(ps);
                            }
                            if ("unwrap".equals(method.getName())) {
                                return conn.unwrap((Class<?>) args[0]);
                            }
                            if ("isWrapperFor".equals(method.getName())) {
                                return conn.isWrapperFor((Class<?>) args[0]);
                            }
                            return method.invoke(conn, args);
                        } catch (InvocationTargetException ex) {
                            throw ex.getCause();
                        }
                    });
        }

        private static boolean isListDueSql(String sql) {
            String normalized = sql.replace("`", "").toLowerCase(Locale.ROOT);
            return normalized.contains("from deferx_task")
                    && normalized.contains("limit ?")
                    && normalized.contains("status = 0")
                    && normalized.contains("execute_at")
                    && !normalized.contains("lease_until");
        }

        private static PreparedStatement probeListDue(PreparedStatement ps) {
            int[] bound = new int[8];
            return (PreparedStatement) Proxy.newProxyInstance(
                    PreparedStatement.class.getClassLoader(),
                    new Class<?>[] {PreparedStatement.class},
                    (proxy, method, args) -> {
                        try {
                            if ("setInt".equals(method.getName()) && args != null && args.length >= 2) {
                                int index = (Integer) args[0];
                                if (index >= 0 && index < bound.length) {
                                    bound[index] = (Integer) args[1];
                                }
                            }
                            Object result = method.invoke(ps, args);
                            if ("executeQuery".equals(method.getName()) && ListDueProbe.armed.get()) {
                                ListDueProbe.limits.add(bound[2]);
                            }
                            return result;
                        } catch (InvocationTargetException ex) {
                            throw ex.getCause();
                        }
                    });
        }
    }

    @DeferXType("ORDER_TIMEOUT")
    record OrderTimeoutEvent(@DeferXKey long orderId) {}

    public static class OrderCloseService {
        @DeferXListener
        @Transactional
        public void onTimeout(OrderTimeoutEvent event) {
            int n = ListenerGate.entered.incrementAndGet();
            if (n <= CONCURRENCY) {
                ListenerGate.fourEntered.countDown();
            }
            if (n == CONCURRENCY + 1) {
                ListenerGate.fifthEntered.countDown();
            }
            if (n == 1) {
                DualReplicaTestHarness.awaitLatch(ListenerGate.releaseFirst, WAIT, "放行首个监听完成");
            } else {
                DualReplicaTestHarness.awaitLatch(ListenerGate.releaseRest, WAIT, "其余监听保持阻塞");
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
            return new ProbingDataSource(ReplicaDbHolder.dataSource);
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
