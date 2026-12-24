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
 * W-01 / R-04：MySQL 5.7.44 纯 DB。并发 4、预置 20 条到期任务排空后，
 * 捕获一次真实空候选查询；还槽后到下次扫描前不得再请求候选。
 *
 * @author CodingOX
 * @since 2026-12-24
 */
@Tag("container")
@Timeout(60)
class MySqlW01R04EmptyScanDoesNotSelfWakeContainerTest {

    private static final short STATUS_PENDING = 0;
    private static final short STATUS_PROCESSING = 1;
    private static final short STATUS_SUCCESS = 2;
    private static final int CONCURRENCY = 4;
    private static final int TASK_COUNT = 20;
    private static final long ORDER_BASE = 15901L;
    private static final Duration WAIT = Duration.ofSeconds(15);
    private static final Duration SCAN_INTERVAL = Duration.ofSeconds(30);
    private static final Duration QUIET = Duration.ofSeconds(2);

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
                    "MySQL-W01R04EmptyScan", AuthoritativeDdlLoader.MYSQL_DDL_RELATIVE_PATH));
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
        ListDueProbe.reset();
        ListenerGate.reset();
        try (Connection conn = openIndependentConnection(); Statement stmt = conn.createStatement()) {
            stmt.execute("TRUNCATE TABLE deferx_task");
            stmt.execute("TRUNCATE TABLE demo_orders");
        }
    }

    @Test
    void shouldNotRequestCandidatesAgainAfterEmptyScanOnMysql57PureDb()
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

        int limitsAfterFirst = ListDueProbe.limits.size();
        ListenerGate.releaseAll.countDown();
        Snapshot drained = awaitSnapshot(TASK_COUNT, 0, 0, WAIT);
        long drainedAt = System.nanoTime();
        assertThat(TimeUnit.NANOSECONDS.toMillis(drainedAt - fourEnteredAt))
                .as("积压须由还槽/循环持续补位排空，不得等 %s 扫描定时器".formatted(SCAN_INTERVAL))
                .isLessThan(SCAN_INTERVAL.toMillis() / 2);
        assertThat(TimeUnit.NANOSECONDS.toMillis(drainedAt - startedAt))
                .as("全部完成必须发生在首轮扫描周期内")
                .isLessThan(SCAN_INTERVAL.toMillis());
        assertThat(drained.success()).as("全部任务 SUCCESS").isEqualTo(TASK_COUNT);
        assertThat(drained.processing()).as("排空后不得残留 PROCESSING").isEqualTo(0);
        assertThat(drained.pending()).as("排空后不得残留 PENDING").isEqualTo(0);
        assertThat(ListDueProbe.limits.size())
                .as("放行后只要还有积压就必须继续 listDue，不得停在首轮")
                .isGreaterThan(limitsAfterFirst);
        int queriesAtDrain = ListDueProbe.limits.size();
        awaitQuiet(QUIET);
        int queriesAfterEmpty = ListDueProbe.limits.size();
        assertThat(queriesAfterEmpty - queriesAtDrain)
                .as("排空后至多再捕获一次空候选查询，多出来就是还槽自唤醒")
                .isLessThanOrEqualTo(1);
        assertThat(ListDueProbe.emptyLimits)
                .as("必须捕获至少一次真实空候选查询")
                .isNotEmpty();
        awaitQuiet(QUIET);
        assertThat(ListDueProbe.limits.size())
                .as("空查还槽后到下次扫描前不得再请求候选；即使短暂进入等待后自唤醒也失败")
                .isEqualTo(queriesAfterEmpty);
        assertThat(QUIET.toMillis())
                .as("静默窗口必须短于扫描周期，终点事件触发的正常请求不计入")
                .isLessThan(SCAN_INTERVAL.toMillis() / 2);
        System.out.println("[W01-R04-MySQL] limits=" + ListDueProbe.limits
                + " emptyLimits=" + ListDueProbe.emptyLimits
                + " first=" + first
                + " drained=" + drained
                + " drainMs=" + TimeUnit.NANOSECONDS.toMillis(drainedAt - fourEnteredAt)
                + " queriesAtDrain=" + queriesAtDrain
                + " queriesAfterEmpty=" + queriesAfterEmpty);
    }

    private static void awaitQuiet(Duration quiet) {
        CountDownLatch tick = new CountDownLatch(1);
        try {
            if (!tick.await(quiet.toMillis(), TimeUnit.MILLISECONDS)) {
                return;
            }
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new AssertionError("静默窗口被中断", ex);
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
        static final List<Integer> emptyLimits = new CopyOnWriteArrayList<>();

        static void reset() {
            armed.set(false);
            limits.clear();
            emptyLimits.clear();
        }
    }

    static final class ListenerGate {
        static final AtomicInteger entered = new AtomicInteger();
        static volatile CountDownLatch fourEntered = new CountDownLatch(CONCURRENCY);
        static volatile CountDownLatch releaseAll = new CountDownLatch(1);

        static void reset() {
            entered.set(0);
            fourEntered = new CountDownLatch(CONCURRENCY);
            releaseAll = new CountDownLatch(1);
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
                                return probeDueResultSet((ResultSet) result, bound[2]);
                            }
                            return result;
                        } catch (InvocationTargetException ex) {
                            throw ex.getCause();
                        }
                    });
        }

        private static ResultSet probeDueResultSet(ResultSet rs, int limit) {
            AtomicBoolean firstNext = new AtomicBoolean(true);
            return (ResultSet) Proxy.newProxyInstance(
                    ResultSet.class.getClassLoader(),
                    new Class<?>[] {ResultSet.class},
                    (proxy, method, args) -> {
                        try {
                            Object result = method.invoke(rs, args);
                            if ("next".equals(method.getName()) && firstNext.compareAndSet(true, false)
                                    && !Boolean.TRUE.equals(result)) {
                                ListDueProbe.emptyLimits.add(limit);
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
            DualReplicaTestHarness.awaitLatch(ListenerGate.releaseAll, WAIT, "R-04 首轮快照后再放行全部监听");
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
