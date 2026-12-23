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
import org.springframework.aop.support.AopUtils;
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
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * W-01 满载不预领：MySQL 5.7.44 纯 DB 双副本。A 占满单槽后不得预领下一条；B 领取第二条；
 * 关闭 B 后再还 A 的槽，由 A 处理下一条。
 *
 * @author CodingOX
 * @since 2026-12-23
 */
@Tag("container")
@Timeout(60)
class MySqlW01FullLoadNoPreclaimContainerTest {

    private static final short STATUS_PENDING = 0;
    private static final short STATUS_PROCESSING = 1;
    private static final short STATUS_SUCCESS = 2;
    private static final long ORDER_1 = 1L;
    private static final long ORDER_2 = 2L;
    private static final long ORDER_3 = 3L;
    private static final Duration ENTER_WAIT = Duration.ofSeconds(15);
    private static final Duration RELEASE_WAIT = Duration.ofSeconds(45);
    private static final Duration POLL_WAIT = Duration.ofSeconds(5);
    private static final Duration OBSERVE_WINDOW = Duration.ofSeconds(1);
    private static final Instant ALREADY_DUE = Instant.parse("2020-01-01T00:00:00Z");

    private static MySQLContainer<?> container;
    private static ConfigurableApplicationContext replicaA;
    private static ConfigurableApplicationContext replicaB;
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
            System.out.println(snap.formatForLog("MySQL-W01FullLoadNoPreclaim", AuthoritativeDdlLoader.MYSQL_DDL_RELATIVE_PATH));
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
        closeQuietly(replicaB);
        closeQuietly(replicaA);
        if (container != null) {
            container.stop();
        }
    }

    @BeforeEach
    void resetGate() {
        ListenerGate.reset();
    }

    @Test
    void shouldNotPreclaimWhenReplicaAIsFullThenBClaimsAndATakesNextAfterSlotReturn() throws SQLException {
        assertThat(AopUtils.isAopProxy(replicaA.getBean(OrderCloseService.class)))
                .as("副本 A 监听 Bean 必须经过 Spring AOP 代理")
                .isTrue();

        insertOpenOrder(ORDER_1);
        UUID task1 = scheduleDue(ORDER_1);
        DualReplicaTestHarness.awaitLatch(ListenerGate.order1Entered, ENTER_WAIT, "A 已进入订单1监听");
        awaitFullLoadSkip(workerA, POLL_WAIT);

        insertOpenOrder(ORDER_2);
        UUID task2 = scheduleDue(ORDER_2);
        assertStaysPendingForAtLeastOneScanCycle(task2);
        assertThat(workerA.fullLoadSkipCount())
                .as("满载调度须记录至少一次 reserved==0 跳过（未拉取/预领候选）")
                .isGreaterThanOrEqualTo(1);

        ReplicaDbHolder.dataSource = newReplicaDataSource();
        replicaB = startReplica();
        assertThat(AopUtils.isAopProxy(replicaB.getBean(OrderCloseService.class)))
                .as("副本 B 监听 Bean 必须经过 Spring AOP 代理")
                .isTrue();
        DualReplicaTestHarness.awaitLatch(ListenerGate.order2Entered, ENTER_WAIT, "B 已进入订单2监听");

        try (Connection observer = openIndependentConnection()) {
            assertTask(observer, task1, STATUS_PROCESSING, 1, "A 阻塞中的任务1");
            assertTask(observer, task2, STATUS_PROCESSING, 1, "B 已领取的任务2");
        }

        insertOpenOrder(ORDER_3);
        UUID task3 = scheduleDue(ORDER_3);
        try (Connection observer = openIndependentConnection()) {
            assertTask(observer, task1, STATUS_PROCESSING, 1, "双满载快照任务1");
            assertTask(observer, task2, STATUS_PROCESSING, 1, "双满载快照任务2");
            assertTask(observer, task3, STATUS_PENDING, 0, "双满载时任务3不得被预领");
        }

        replicaB.getBean(DeferXWorker.class).stop();
        ListenerGate.order2Release.countDown();
        awaitTask(task2, POLL_WAIT, "B 完成订单2 SUCCESS", STATUS_SUCCESS, 1);
        assertThat(ListenerGate.order2Executions.get()).as("B 执行订单2恰好一次").isEqualTo(1);
        try (Connection observer = openIndependentConnection()) {
            assertThat(readOrderClosed(observer, ORDER_2)).as("订单2应已关闭").isEqualTo(1);
            assertTask(observer, task3, STATUS_PENDING, 0, "A 仍满载时任务3保持 PENDING");
        }
        replicaB.close();
        replicaB = null;

        ListenerGate.order1Release.countDown();
        DualReplicaTestHarness.awaitLatch(ListenerGate.order3Entered, ENTER_WAIT, "A 还槽后进入订单3监听");
        awaitTask(task1, POLL_WAIT, "A 完成订单1 SUCCESS", STATUS_SUCCESS, 1);
        awaitTask(task3, POLL_WAIT, "A 还槽后处理任务3 SUCCESS", STATUS_SUCCESS, 1);

        try (Connection observer = openIndependentConnection()) {
            assertThat(readOrderClosed(observer, ORDER_1)).as("订单1应已关闭").isEqualTo(1);
            assertThat(readOrderClosed(observer, ORDER_3)).as("订单3应已关闭").isEqualTo(1);
        }
        assertThat(ListenerGate.order1Executions.get()).as("A 执行订单1恰好一次").isEqualTo(1);
        assertThat(ListenerGate.order3Executions.get()).as("A 执行订单3恰好一次").isEqualTo(1);
        assertThat(ListenerGate.order2Executions.get()).as("B 不得重跑订单2").isEqualTo(1);
    }

    private static ConfigurableApplicationContext startReplica() {
        SpringApplication app = new SpringApplication(ReplicaApp.class);
        app.setWebApplicationType(WebApplicationType.NONE);
        return app.run(
                "--deferx.redis.enabled=false",
                "--deferx.worker.enabled=true",
                "--deferx.worker.concurrency=1",
                "--deferx.worker.shutdown-timeout=500ms"
        );
    }

    private static DriverManagerDataSource newReplicaDataSource() {
        DriverManagerDataSource dataSource = new DriverManagerDataSource(
                container.getJdbcUrl(), container.getUsername(), container.getPassword());
        dataSource.setDriverClassName(container.getDriverClassName());
        return dataSource;
    }

    private static UUID scheduleDue(long orderId) {
        ScheduleResult result = schedulerA.schedule(new OrderTimeoutEvent(orderId), ALREADY_DUE);
        assertThat(result).isInstanceOf(ScheduleResult.Created.class);
        return ((ScheduleResult.Created) result).taskId();
    }

    private static void insertOpenOrder(long orderId) throws SQLException {
        try (Connection arrange = openIndependentConnection();
             PreparedStatement insert = arrange.prepareStatement(
                     "INSERT INTO demo_orders (order_id, closed) VALUES (?, 0)")) {
            insert.setLong(1, orderId);
            insert.executeUpdate();
        }
    }

    private static void assertStaysPendingForAtLeastOneScanCycle(UUID taskId) throws SQLException {
        long start = System.nanoTime();
        TaskRow last;
        do {
            try (Connection observer = openIndependentConnection()) {
                last = readTask(observer, taskId);
            }
            assertThat(last.status())
                    .as("满载不得预领：任务2须保持 PENDING；若已 PROCESSING 即为预领")
                    .isEqualTo(STATUS_PENDING);
            assertThat(last.attempts())
                    .as("满载不得预领：任务2 attempts 须为 0")
                    .isEqualTo(0);
            if (Duration.ofNanos(System.nanoTime() - start).compareTo(OBSERVE_WINDOW) >= 0) {
                return;
            }
            parkPollInterval();
        } while (Duration.ofNanos(System.nanoTime() - start).compareTo(POLL_WAIT) < 0);
        throw new AssertionError("未坚持观察到至少一个扫描周期的 PENDING: " + last);
    }

    private static void awaitFullLoadSkip(DeferXWorker worker, Duration timeout) {
        long deadline = System.nanoTime() + timeout.toNanos();
        int last = 0;
        while (System.nanoTime() < deadline) {
            last = worker.fullLoadSkipCount();
            if (last >= 1) {
                return;
            }
            parkPollInterval();
        }
        assertThat(last)
                .as("满载调度须记录至少一次 reserved==0 跳过（未拉取/预领候选）")
                .isGreaterThanOrEqualTo(1);
    }

    private static void awaitTask(UUID taskId, Duration timeout, String description, short status, int attempts)
            throws SQLException {
        long deadline = System.nanoTime() + timeout.toNanos();
        TaskRow last = null;
        while (System.nanoTime() < deadline) {
            try (Connection observer = openIndependentConnection()) {
                last = readTask(observer, taskId);
            }
            if (last.status() == status && last.attempts() == attempts) {
                return;
            }
            parkPollInterval();
        }
        throw new AssertionError("等待超时（" + timeout + "）: " + description + " last=" + last);
    }

    private static void parkPollInterval() {
        CountDownLatch tick = new CountDownLatch(1);
        try {
            tick.await(50, TimeUnit.MILLISECONDS);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new AssertionError("轮询等待被中断", ex);
        }
    }

    private static Connection openIndependentConnection() throws SQLException {
        return DriverManager.getConnection(container.getJdbcUrl(), container.getUsername(), container.getPassword());
    }

    private static void assertTask(Connection conn, UUID taskId, short status, int attempts, String label)
            throws SQLException {
        TaskRow row = readTask(conn, taskId);
        assertThat(row.status()).as("%s status", label).isEqualTo(status);
        assertThat(row.attempts()).as("%s attempts", label).isEqualTo(attempts);
    }

    private static int readOrderClosed(Connection conn, long orderId) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(
                "SELECT closed FROM demo_orders WHERE order_id = ?")) {
            ps.setLong(1, orderId);
            try (ResultSet rs = ps.executeQuery()) {
                assertThat(rs.next()).as("独立连接应查到订单 %s", orderId).isTrue();
                return rs.getInt(1);
            }
        }
    }

    private static TaskRow readTask(Connection conn, UUID taskId) throws SQLException {
        String sql = "SELECT `status`, attempts FROM deferx_task WHERE id = ?";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setBytes(1, uuidToBytes(taskId));
            try (ResultSet rs = ps.executeQuery()) {
                assertThat(rs.next()).as("独立连接应查到任务 %s", taskId).isTrue();
                return new TaskRow(rs.getShort("status"), rs.getInt("attempts"));
            }
        }
    }

    private static byte[] uuidToBytes(UUID uuid) {
        ByteBuffer buf = ByteBuffer.allocate(16);
        buf.putLong(uuid.getMostSignificantBits());
        buf.putLong(uuid.getLeastSignificantBits());
        return buf.array();
    }

    private static void closeQuietly(ConfigurableApplicationContext context) {
        if (context != null) {
            context.close();
        }
    }

    record TaskRow(short status, int attempts) {}

    static final class ReplicaDbHolder {
        static DataSource dataSource;
    }

    static final class ListenerGate {
        static volatile CountDownLatch order1Entered = new CountDownLatch(1);
        static volatile CountDownLatch order1Release = new CountDownLatch(1);
        static volatile CountDownLatch order2Entered = new CountDownLatch(1);
        static volatile CountDownLatch order2Release = new CountDownLatch(1);
        static volatile CountDownLatch order3Entered = new CountDownLatch(1);
        static final AtomicInteger order1Executions = new AtomicInteger();
        static final AtomicInteger order2Executions = new AtomicInteger();
        static final AtomicInteger order3Executions = new AtomicInteger();

        static void reset() {
            order1Entered = new CountDownLatch(1);
            order1Release = new CountDownLatch(1);
            order2Entered = new CountDownLatch(1);
            order2Release = new CountDownLatch(1);
            order3Entered = new CountDownLatch(1);
            order1Executions.set(0);
            order2Executions.set(0);
            order3Executions.set(0);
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
            long orderId = event.orderId();
            if (orderId == ORDER_1) {
                ListenerGate.order1Executions.incrementAndGet();
                ListenerGate.order1Entered.countDown();
                DualReplicaTestHarness.awaitLatch(ListenerGate.order1Release, RELEASE_WAIT, "A 监听等待放行订单1");
                jdbcTemplate.update("UPDATE demo_orders SET closed = 1 WHERE order_id = ?", orderId);
                return;
            }
            if (orderId == ORDER_2) {
                ListenerGate.order2Executions.incrementAndGet();
                ListenerGate.order2Entered.countDown();
                DualReplicaTestHarness.awaitLatch(ListenerGate.order2Release, RELEASE_WAIT, "B 监听等待放行订单2");
                jdbcTemplate.update("UPDATE demo_orders SET closed = 1 WHERE order_id = ?", orderId);
                return;
            }
            if (orderId == ORDER_3) {
                ListenerGate.order3Executions.incrementAndGet();
                jdbcTemplate.update("UPDATE demo_orders SET closed = 1 WHERE order_id = ?", orderId);
                ListenerGate.order3Entered.countDown();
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
