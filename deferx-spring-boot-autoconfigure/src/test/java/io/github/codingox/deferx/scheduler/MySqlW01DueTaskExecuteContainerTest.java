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
import org.springframework.transaction.support.TransactionSynchronizationManager;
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
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * W-01 前置 tracer：MySQL 5.7.44 纯 DB 路径下，到期任务被 Worker 领取后调用真实 Spring 监听并写成功终态。
 *
 * <p>本切片只覆盖单条已到期任务的最小可观测行为，不含满载双实例、Redis 或 R-01～R-04。</p>
 *
 * @author CodingOX
 * @since 2026-12-23
 */
@Tag("container")
@Timeout(60)
class MySqlW01DueTaskExecuteContainerTest {

    private static final short STATUS_PROCESSING = 1;
    private static final short STATUS_SUCCESS = 2;
    private static final long ORDER_ID = 10001L;
    private static final Duration LISTENER_WAIT = Duration.ofSeconds(15);

    private static MySQLContainer<?> container;
    private static DriverManagerDataSource dataSource;
    private static ConfigurableApplicationContext context;
    private static DeferXScheduler deferX;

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
            System.out.println(snap.formatForLog("MySQL-W01DueExecute", AuthoritativeDdlLoader.MYSQL_DDL_RELATIVE_PATH));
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

        DbHolder.dataSource = dataSource;
        SpringApplication app = new SpringApplication(MySqlW01DemoApp.class);
        app.setWebApplicationType(WebApplicationType.NONE);
        // 刻意省略 deferx.worker.enabled，实证默认自动启动 Worker
        context = app.run("--deferx.redis.enabled=false");
        deferX = context.getBean(DeferXScheduler.class);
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
    void shouldClaimDueTaskInvokeProxyListenerAndWriteSuccessOnMysql57PureDb() throws SQLException {
        OrderCloseService service = context.getBean(OrderCloseService.class);
        assertThat(AopUtils.isAopProxy(service))
                .as("监听 Bean 必须经过 Spring AOP 代理")
                .isTrue();

        // 1. 先落一笔未关闭订单，作为监听业务写的外部可见对象
        try (Connection arrange = openIndependentConnection();
             PreparedStatement insert = arrange.prepareStatement(
                     "INSERT INTO demo_orders (order_id, closed) VALUES (?, 0)")) {
            insert.setLong(1, ORDER_ID);
            insert.executeUpdate();
        }

        // 2. 经公开 API 提交一条已到期任务（过去时间可写入，Worker 应持槽领取）
        ScheduleResult result = deferX.schedule(
                new OrderTimeoutEvent(ORDER_ID), Instant.parse("2020-01-01T00:00:00Z"));
        assertThat(result).isInstanceOf(ScheduleResult.Created.class);
        UUID taskId = ((ScheduleResult.Created) result).taskId();

        // 3. 在 @Transactional 代理提交前核对隔离边界：订单尚未对外可见、任务领取事务已独立提交
        DualReplicaTestHarness.awaitLatch(
                ListenerGate.afterWriteBeforeCommit, LISTENER_WAIT, "到期任务进入监听并完成事务内业务写");
        assertThat(ListenerGate.txActive.get())
                .as("监听方法内必须处于真实 Spring @Transactional 事务中")
                .isTrue();
        try (Connection observer = openIndependentConnection()) {
            assertThat(readOrderClosed(observer, ORDER_ID))
                    .as("业务事务提交前，独立连接不应看到未提交的关闭状态（验证走 Spring 事务代理而非 auto-commit）")
                    .isEqualTo(0);
            TaskFinishRow mid = readTaskFinish(observer, taskId);
            assertThat(mid.status()).as("领取短事务应已提交且独立于业务事务").isEqualTo(STATUS_PROCESSING);
            assertThat(mid.attempts()).as("领取阶段已消耗一次尝试").isEqualTo(1);
        }

        // 4. 放行业务事务提交，等待 SUCCESS 独立回写提交
        ListenerGate.allowCommit.countDown();
        DualReplicaTestHarness.awaitLatch(ListenerGate.executed, LISTENER_WAIT, "到期任务监听完成并返回");
        awaitTaskSuccess(taskId, LISTENER_WAIT);

        // 5. 独立连接核对外可见业务结果与任务终态
        try (Connection observer = openIndependentConnection()) {
            assertThat(readOrderClosed(observer, ORDER_ID))
                    .as("业务事务提交后订单应已关闭")
                    .isEqualTo(1);
            TaskFinishRow row = readTaskFinish(observer, taskId);
            assertThat(row.status()).as("任务应回写 SUCCESS").isEqualTo(STATUS_SUCCESS);
            assertThat(row.attempts()).as("成功领取一次").isEqualTo(1);
            assertThat(row.finishedAtIsNull()).as("终态须写入 finished_at").isFalse();
            assertThat(row.activeKey()).as("终态须释放 active_key").isNull();
        }
    }

    private static void awaitTaskSuccess(UUID taskId, Duration timeout) throws SQLException {
        long deadline = System.nanoTime() + timeout.toNanos();
        TaskFinishRow last = null;
        while (System.nanoTime() < deadline) {
            try (Connection observer = openIndependentConnection()) {
                last = readTaskFinish(observer, taskId);
            }
            if (last.status() == STATUS_SUCCESS) {
                return;
            }
            CountDownLatch tick = new CountDownLatch(1);
            try {
                tick.await(50, TimeUnit.MILLISECONDS);
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                throw new AssertionError("等待 SUCCESS 回写被中断", ex);
            }
        }
        throw new AssertionError("等待 SUCCESS 回写超时（" + timeout + "） last=" + last);
    }

    private static Connection openIndependentConnection() throws SQLException {
        return DriverManager.getConnection(container.getJdbcUrl(), container.getUsername(), container.getPassword());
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

    private static TaskFinishRow readTaskFinish(Connection conn, UUID taskId) throws SQLException {
        String sql = "SELECT `status`, attempts, finished_at, active_key FROM deferx_task WHERE id = ?";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setBytes(1, uuidToBytes(taskId));
            try (ResultSet rs = ps.executeQuery()) {
                assertThat(rs.next()).as("独立连接应查到任务 %s", taskId).isTrue();
                return new TaskFinishRow(
                        rs.getShort("status"),
                        rs.getInt("attempts"),
                        rs.getObject("finished_at") == null,
                        rs.getBytes("active_key")
                );
            }
        }
    }

    private static byte[] uuidToBytes(UUID uuid) {
        ByteBuffer buf = ByteBuffer.allocate(16);
        buf.putLong(uuid.getMostSignificantBits());
        buf.putLong(uuid.getLeastSignificantBits());
        return buf.array();
    }

    record TaskFinishRow(short status, int attempts, boolean finishedAtIsNull, byte[] activeKey) {}

    static final class DbHolder {
        static DataSource dataSource;
    }

    static final class ListenerGate {
        static volatile CountDownLatch afterWriteBeforeCommit = new CountDownLatch(1);
        static volatile CountDownLatch allowCommit = new CountDownLatch(1);
        static volatile CountDownLatch executed = new CountDownLatch(1);
        static final AtomicBoolean txActive = new AtomicBoolean(false);

        static void reset() {
            afterWriteBeforeCommit = new CountDownLatch(1);
            allowCommit = new CountDownLatch(1);
            executed = new CountDownLatch(1);
            txActive.set(false);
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
            ListenerGate.txActive.set(TransactionSynchronizationManager.isActualTransactionActive());
            jdbcTemplate.update("UPDATE demo_orders SET closed = 1 WHERE order_id = ?", event.orderId());
            ListenerGate.afterWriteBeforeCommit.countDown();
            DualReplicaTestHarness.awaitLatch(ListenerGate.allowCommit, LISTENER_WAIT, "放行业务事务提交");
            ListenerGate.executed.countDown();
        }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableTransactionManagement
    @EnableAutoConfiguration(exclude = {
            DataSourceAutoConfiguration.class, DataSourceTransactionManagerAutoConfiguration.class,
            JdbcTemplateAutoConfiguration.class, RedisAutoConfiguration.class,
            RedisRepositoriesAutoConfiguration.class, SqlInitializationAutoConfiguration.class
    })
    static class MySqlW01DemoApp {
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
