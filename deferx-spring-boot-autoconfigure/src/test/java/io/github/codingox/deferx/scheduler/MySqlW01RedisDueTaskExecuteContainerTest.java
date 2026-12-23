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
import org.springframework.data.redis.connection.RedisConnection;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.connection.RedisStandaloneConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.annotation.EnableTransactionManagement;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.utility.DockerImageName;

import javax.sql.DataSource;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * W-01 Redis 路径：MySQL 5.7.44 + Redis 6.2，到期任务经 Lua 弹出后执行并写 SUCCESS。
 *
 * <p>ZSET 成员使用 taskId 的 canonical UUID 字符串（{@code UUID.toString()}，带连字符）。
 * 独立 Lettuce 观测连接不复用应用 {@code RedisConnectionFactory}。
 * 不覆盖 scan-interval，Redis 正常默认 10s；Lua 弹出由 {@code redisPopCount()} 证明，不能把 DB 兜底当成 Redis 路径。</p>
 *
 * @author CodingOX
 * @since 2026-12-23
 */
@Tag("container")
@Timeout(60)
class MySqlW01RedisDueTaskExecuteContainerTest {

    private static final short STATUS_PROCESSING = 1;
    private static final short STATUS_SUCCESS = 2;
    private static final long ORDER_ID = 10001L;
    private static final Duration LISTENER_WAIT = Duration.ofSeconds(15);
    private static final Duration REDIS_WAIT = Duration.ofSeconds(5);
    private static final String REDIS_PREFIX = "deferx:test:w01mysql";
    private static final String QUEUE_KEY = REDIS_PREFIX + ":queue";
    private static final String REDIS_IMAGE =
            "docker.io/library/redis:6.2@sha256:c1198c5ef10fbd0fefe26662bf27eec3fec17dbae77b025e1a45aeb6b9a4f231";

    private static MySQLContainer<?> mysql;
    private static GenericContainer<?> redis;
    private static DriverManagerDataSource dataSource;
    private static LettuceConnectionFactory observerFactory;
    private static StringRedisTemplate observer;
    private static ConfigurableApplicationContext context;
    private static DeferXScheduler deferX;
    private static DeferXWorker worker;

    @BeforeAll
    @Timeout(240)
    static void startUp() throws Exception {
        mysql = BaselineDatabaseContainers.newMySqlContainer();
        mysql.start();

        redis = new GenericContainer<>(DockerImageName.parse(REDIS_IMAGE))
                .withExposedPorts(6379)
                .withStartupTimeout(Duration.ofSeconds(60));
        redis.start();

        var info = redis.execInContainer("redis-cli", "INFO", "server");
        System.out.println(info.getStdout());
        assertThat(info.getStdout())
                .as("验收 Redis 6.2.x")
                .contains("redis_version:6.2");

        dataSource = new DriverManagerDataSource(
                mysql.getJdbcUrl(), mysql.getUsername(), mysql.getPassword());
        dataSource.setDriverClassName(mysql.getDriverClassName());

        try (Connection conn = dataSource.getConnection()) {
            BaselineDatabaseContainers.DatabaseMetadataSnapshot snap =
                    BaselineDatabaseContainers.inspect(mysql, conn, "SELECT VERSION()");
            System.out.println(snap.formatForLog("MySQL-W01RedisDueExecute", AuthoritativeDdlLoader.MYSQL_DDL_RELATIVE_PATH));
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

        observerFactory = newObserverFactory();
        observer = new StringRedisTemplate(observerFactory);
        observer.afterPropertiesSet();
        try (RedisConnection connection = observerFactory.getConnection()) {
            Properties server = connection.serverCommands().info("server");
            System.out.println("observer INFO server: " + server);
            assertThat(String.valueOf(server.get("redis_version")))
                    .as("独立观测连接 redis_version")
                    .startsWith("6.2");
        }

        DbHolder.dataSource = dataSource;
        RedisHolder.host = redis.getHost();
        RedisHolder.port = redis.getMappedPort(6379);

        SpringApplication app = new SpringApplication(MySqlW01RedisDemoApp.class);
        app.setWebApplicationType(WebApplicationType.NONE);
        context = app.run(
                "--deferx.redis.enabled=true",
                "--deferx.redis.prefix=" + REDIS_PREFIX,
                "--deferx.worker.enabled=true"
        );
        deferX = context.getBean(DeferXScheduler.class);
        worker = context.getBean(DeferXWorker.class);
    }

    @AfterAll
    static void tearDown() {
        if (context != null) {
            context.close();
        }
        if (observerFactory != null) {
            observerFactory.destroy();
        }
        if (redis != null) {
            redis.stop();
        }
        if (mysql != null) {
            mysql.stop();
        }
    }

    @BeforeEach
    void cleanTables() throws SQLException {
        ListenerGate.reset();
        try (Connection conn = openIndependentConnection(); Statement stmt = conn.createStatement()) {
            stmt.execute("TRUNCATE TABLE deferx_task");
            stmt.execute("TRUNCATE TABLE demo_orders");
        }
        observer.delete(QUEUE_KEY);
    }

    @Test
    void shouldLuaPopDueTaskInvokeListenerAndWriteSuccessOnMysql57Redis62() throws SQLException {
        OrderCloseService service = context.getBean(OrderCloseService.class);
        assertThat(AopUtils.isAopProxy(service))
                .as("监听 Bean 必须经过 Spring AOP 代理")
                .isTrue();

        try (Connection arrange = openIndependentConnection();
             PreparedStatement insert = arrange.prepareStatement(
                     "INSERT INTO demo_orders (order_id, closed) VALUES (?, 0)")) {
            insert.setLong(1, ORDER_ID);
            insert.executeUpdate();
        }

        // 先暂停 Worker 再投递并确认 ZSET 成员存在，消除并发弹出导致的 TOCTOU 竞态
        worker.stop();
        UUID taskId;
        String member;
        try {
            ScheduleResult result = deferX.schedule(
                    new OrderTimeoutEvent(ORDER_ID), Instant.parse("2020-01-01T00:00:00Z"));
            assertThat(result).isInstanceOf(ScheduleResult.Created.class);
            taskId = ((ScheduleResult.Created) result).taskId();
            member = taskId.toString();

            awaitQueueMember(member, REDIS_WAIT);
        } finally {
            worker.start();
        }

        DualReplicaTestHarness.awaitLatch(
                ListenerGate.afterWriteBeforeCommit, LISTENER_WAIT, "到期任务进入监听并完成事务内业务写");
        assertThat(ListenerGate.txActive.get())
                .as("监听方法内必须处于真实 Spring @Transactional 事务中")
                .isTrue();
        try (Connection dbObserver = openIndependentConnection()) {
            assertThat(readOrderClosed(dbObserver, ORDER_ID))
                    .as("业务事务提交前，独立连接不应看到未提交的关闭状态")
                    .isEqualTo(0);
            TaskFinishRow mid = readTaskFinish(dbObserver, taskId);
            assertThat(mid.status()).as("领取短事务应已提交且独立于业务事务").isEqualTo(STATUS_PROCESSING);
            assertThat(mid.attempts()).as("领取阶段已消耗一次尝试").isEqualTo(1);
        }

        ListenerGate.allowCommit.countDown();
        DualReplicaTestHarness.awaitLatch(ListenerGate.executed, LISTENER_WAIT, "到期任务监听完成并返回");
        awaitTaskSuccess(taskId, LISTENER_WAIT);
        awaitRedisPopCount(worker, LISTENER_WAIT);

        try (Connection dbObserver = openIndependentConnection()) {
            assertThat(readOrderClosed(dbObserver, ORDER_ID))
                    .as("业务事务提交后订单应已关闭")
                    .isEqualTo(1);
            TaskFinishRow row = readTaskFinish(dbObserver, taskId);
            assertThat(row.status()).as("任务应回写 SUCCESS").isEqualTo(STATUS_SUCCESS);
            assertThat(row.attempts()).as("成功领取一次").isEqualTo(1);
            assertThat(row.finishedAtIsNull()).as("终态须写入 finished_at").isFalse();
            assertThat(row.activeKey()).as("终态须释放 active_key").isNull();
        }
        assertThat(observer.opsForZSet().score(QUEUE_KEY, member))
                .as("SUCCESS 后独立 Redis 观测：成员必须已从 ZSET 消失")
                .isNull();
    }

    @Test
    void shouldPickUpMissedRedisIndexTaskViaIndependentDbFallbackEvenWhileRedisQueueNonEmpty() throws SQLException {
        String fallbackPrefix = REDIS_PREFIX + ":fallback";
        String fallbackQueueKey = fallbackPrefix + ":queue";
        long missedOrderId = 20002L;
        UUID missedTaskId = UUID.randomUUID();
        observer.delete(fallbackQueueKey);

        // 暂停主上下文 Worker，避免竞争消费同一张表
        worker.stop();
        ConfigurableApplicationContext fbContext = null;
        try {
            try (Connection arrange = openIndependentConnection()) {
                try (PreparedStatement insertOrder = arrange.prepareStatement(
                        "INSERT INTO demo_orders (order_id, closed) VALUES (?, 0)")) {
                    insertOrder.setLong(1, missedOrderId);
                    insertOrder.executeUpdate();
                }
                // 直接向 DB 插入漏写 Redis 索引的到期任务
                try (PreparedStatement insertTask = arrange.prepareStatement("""
                        INSERT INTO deferx_task (
                            id, event_type, business_key, active_key, payload, remark,
                            `status`, scheduled_at, execute_at, attempts, max_attempts,
                            claim_token, claimed_at, lease_until, execution_deadline,
                            last_error, created_at, updated_at, finished_at
                        ) VALUES (?, ?, ?, ?, ?, NULL, 0, '2020-01-01 00:00:00.000', '2020-01-01 00:00:00.000',
                                  0, 5, NULL, NULL, NULL, NULL, NULL,
                                  '2020-01-01 00:00:00.000', '2020-01-01 00:00:00.000', NULL)
                        """)) {
                    String bizKey = Long.toString(missedOrderId);
                    insertTask.setBytes(1, uuidToBytes(missedTaskId));
                    insertTask.setBytes(2, "ORDER_TIMEOUT".getBytes(StandardCharsets.UTF_8));
                    insertTask.setString(3, bizKey);
                    insertTask.setBytes(4, bizKey.getBytes(StandardCharsets.UTF_8));
                    insertTask.setString(5, "{\"orderId\":" + missedOrderId + "}");
                    insertTask.executeUpdate();
                }
            }
            // 在 Redis 中预置足够多的到期占位成员，模拟持续 Redis 流量
            for (int i = 0; i < 20; i++) {
                observer.opsForZSet().add(fallbackQueueKey, UUID.randomUUID().toString(), 1577836800000.0 + i);
            }
            assertThat(observer.opsForZSet().score(fallbackQueueKey, missedTaskId.toString())).isNull();

            SpringApplication app = new SpringApplication(MySqlW01RedisDemoApp.class);
            app.setWebApplicationType(WebApplicationType.NONE);
            fbContext = app.run(
                    "--deferx.redis.enabled=true",
                    "--deferx.redis.prefix=" + fallbackPrefix,
                    "--deferx.worker.enabled=true",
                    "--deferx.worker.concurrency=1",
                    "--deferx.worker.scan-interval=500ms"
            );
            DeferXWorker fbWorker = fbContext.getBean(DeferXWorker.class);
            ListenerGate.allowCommit.countDown();
            awaitTaskSuccess(missedTaskId, LISTENER_WAIT);

            assertThat(fbWorker.redisPopCount())
                    .as("Redis 路径应确实被持续弹出")
                    .isGreaterThanOrEqualTo(1);
            assertThat(fbWorker.dbFallbackScanCount())
                    .as("即使 Redis 队列仍非空，独立 DB 兜底扫描也必须执行并拾回漏索引任务")
                    .isGreaterThanOrEqualTo(1);
            assertThat(observer.opsForZSet().zCard(fallbackQueueKey))
                    .as("漏索引任务被 DB 拾回时，Redis 队列仍有剩余占位成员")
                    .isGreaterThan(0L);
            try (Connection dbObserver = openIndependentConnection()) {
                assertThat(readOrderClosed(dbObserver, missedOrderId)).isEqualTo(1);
                TaskFinishRow row = readTaskFinish(dbObserver, missedTaskId);
                assertThat(row.status()).isEqualTo(STATUS_SUCCESS);
                assertThat(row.attempts()).isEqualTo(1);
            }
        } finally {
            if (fbContext != null) {
                fbContext.close();
            }
            observer.delete(fallbackQueueKey);
            worker.start();
        }
    }

    private static void awaitQueueMember(String member, Duration timeout) {
        long deadline = System.nanoTime() + timeout.toNanos();
        Double last = null;
        while (System.nanoTime() < deadline) {
            last = observer.opsForZSet().score(QUEUE_KEY, member);
            if (last != null) {
                return;
            }
            parkPollInterval();
        }
        throw new AssertionError("独立 Redis 未观测到 ZSET 成员 member="
                + member + " key=" + QUEUE_KEY + " lastScore=" + last);
    }

    private static void awaitRedisPopCount(DeferXWorker target, Duration timeout) {
        long deadline = System.nanoTime() + timeout.toNanos();
        int last = 0;
        while (System.nanoTime() < deadline) {
            last = target.redisPopCount();
            if (last >= 1) {
                return;
            }
            parkPollInterval();
        }
        assertThat(last)
                .as("须有实际 Lua 弹出证据；仅 DB listDue 兜底不算 Redis 路径通过")
                .isGreaterThanOrEqualTo(1);
    }

    private static void awaitTaskSuccess(UUID taskId, Duration timeout) throws SQLException {
        long deadline = System.nanoTime() + timeout.toNanos();
        TaskFinishRow last = null;
        while (System.nanoTime() < deadline) {
            try (Connection dbObserver = openIndependentConnection()) {
                last = readTaskFinish(dbObserver, taskId);
            }
            if (last.status() == STATUS_SUCCESS) {
                return;
            }
            parkPollInterval();
        }
        throw new AssertionError("等待 SUCCESS 回写超时（" + timeout + "） last=" + last);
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

    private static LettuceConnectionFactory newObserverFactory() {
        RedisStandaloneConfiguration cfg = new RedisStandaloneConfiguration(
                redis.getHost(), redis.getMappedPort(6379));
        LettuceConnectionFactory factory = new LettuceConnectionFactory(cfg);
        factory.afterPropertiesSet();
        return factory;
    }

    private static Connection openIndependentConnection() throws SQLException {
        return DriverManager.getConnection(mysql.getJdbcUrl(), mysql.getUsername(), mysql.getPassword());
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

    static final class RedisHolder {
        static String host;
        static int port;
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
    static class MySqlW01RedisDemoApp {
        @Bean
        DataSource dataSource() {
            return DbHolder.dataSource;
        }

        @Bean
        PlatformTransactionManager transactionManager(DataSource ds) {
            return new DataSourceTransactionManager(ds);
        }

        @Bean
        RedisConnectionFactory redisConnectionFactory() {
            RedisStandaloneConfiguration cfg = new RedisStandaloneConfiguration(
                    RedisHolder.host, RedisHolder.port);
            return new LettuceConnectionFactory(cfg);
        }

        @Bean
        OrderCloseService orderCloseService(DataSource ds) {
            return new OrderCloseService(ds);
        }
    }
}
