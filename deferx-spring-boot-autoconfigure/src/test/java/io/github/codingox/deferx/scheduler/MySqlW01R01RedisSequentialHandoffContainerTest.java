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
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.connection.RedisStandaloneConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.annotation.EnableTransactionManagement;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.DefaultTransactionStatus;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.utility.DockerImageName;

import javax.sql.DataSource;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.ByteBuffer;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * W-01 / R-01：MySQL 5.7.44 + Redis 6.2.24。单次 Lua POP 弹出同批两条后仍按条领取再交接：
 * 第二条 FOR UPDATE 被挡住时第一条已 PROCESSING、监听已进；放行后两条均收尾 SUCCESS。
 *
 * @author CodingOX
 * @since 2026-12-24
 */
@Tag("container")
@Timeout(60)
class MySqlW01R01RedisSequentialHandoffContainerTest {

    private static final short STATUS_PENDING = 0;
    private static final short STATUS_PROCESSING = 1;
    private static final short STATUS_SUCCESS = 2;
    private static final long ORDER_1 = 15101L;
    private static final long ORDER_2 = 15102L;
    private static final Duration WAIT = Duration.ofSeconds(15);
    private static final Duration REDIS_WAIT = Duration.ofSeconds(5);
    private static final String REDIS_PREFIX = "deferx:test:w01r01mysql";
    private static final String QUEUE_KEY = REDIS_PREFIX + ":queue";
    private static final String REDIS_IMAGE =
            "docker.io/library/redis:6.2@sha256:c1198c5ef10fbd0fefe26662bf27eec3fec17dbae77b025e1a45aeb6b9a4f231";

    private static MySQLContainer<?> container;
    private static GenericContainer<?> redis;
    private static LettuceConnectionFactory observerFactory;
    private static StringRedisTemplate observer;
    private static ConfigurableApplicationContext replica;
    private static DeferXScheduler scheduler;
    private static DeferXWorker worker;
    private static final W01R0xProbeSupport.LuaPopProbe LUA_POP_PROBE = new W01R0xProbeSupport.LuaPopProbe();
    private static final W01R0xProbeSupport.DiscoveryRecorder RECORDER = new W01R0xProbeSupport.DiscoveryRecorder();

    @BeforeAll
    @Timeout(240)
    static void startUp() throws Exception {
        container = BaselineDatabaseContainers.newMySqlContainer();
        container.start();

        redis = new GenericContainer<>(DockerImageName.parse(REDIS_IMAGE))
                .withExposedPorts(6379)
                .withStartupTimeout(Duration.ofSeconds(60));
        redis.start();
        var info = redis.execInContainer("redis-cli", "INFO", "server");
        System.out.println(info.getStdout());
        assertThat(info.getStdout()).as("验收 Redis 6.2.x").contains("redis_version:6.2");

        DriverManagerDataSource bootstrap = newReplicaDataSource();
        try (Connection conn = bootstrap.getConnection()) {
            BaselineDatabaseContainers.DatabaseMetadataSnapshot snap =
                    BaselineDatabaseContainers.inspect(container, conn, "SELECT VERSION()");
            System.out.println(snap.formatForLog(
                    "MySQL-W01R01RedisSequentialHandoff", AuthoritativeDdlLoader.MYSQL_DDL_RELATIVE_PATH));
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
        ReplicaDbHolder.dataSource = newReplicaDataSource();
        RedisHolder.host = redis.getHost();
        RedisHolder.port = redis.getMappedPort(6379);
        replica = startReplica();
        scheduler = replica.getBean(DeferXScheduler.class);
        worker = replica.getBean(DeferXWorker.class);
        worker.setDiagnosticObserver(new WorkerDiagnostics.WorkerDiagnosticObserver() {
            @Override
            public void onDiscovery(WorkerDiagnostics.DiscoveryEvent event) {
                RECORDER.onDiscovery(event);
            }

            @Override
            public void onBeforeHandoff(UUID taskId, UUID claimToken, String eventType) {
                if (!EventLog.events.contains("first-handoff")) {
                    EventLog.record("first-handoff");
                }
            }

            @Override
            public void onHandoff(WorkerDiagnostics.HandoffEvent event) {
                RECORDER.onHandoff(event);
            }
        });
    }

    @AfterAll
    static void tearDown() {
        SecondClaimGate.allow.countDown();
        ListenerGate.allowReturn.countDown();
        if (replica != null) {
            replica.close();
        }
        if (observerFactory != null) {
            observerFactory.destroy();
        }
        if (redis != null) {
            redis.stop();
        }
        if (container != null) {
            container.stop();
        }
    }

    @BeforeEach
    void cleanTables() throws SQLException {
        worker.stop();
        LUA_POP_PROBE.reset();
        RECORDER.reset();
        SecondClaimGate.reset();
        ListenerGate.reset();
        EventLog.reset();
        try (Connection conn = openIndependentConnection(); Statement stmt = conn.createStatement()) {
            stmt.execute("TRUNCATE TABLE deferx_task");
            stmt.execute("TRUNCATE TABLE demo_orders");
        }
        observer.delete(QUEUE_KEY);
    }

    @Test
    void shouldHandoffFirstClaimBeforeSecondDbLockOnMysql57Redis62()
            throws SQLException, InterruptedException {
        try (Connection arrange = openIndependentConnection();
             PreparedStatement insert = arrange.prepareStatement(
                     "INSERT INTO demo_orders (order_id, closed) VALUES (?, 0)")) {
            insert.setLong(1, ORDER_1);
            insert.executeUpdate();
            insert.setLong(1, ORDER_2);
            insert.executeUpdate();
        }

        ScheduleResult created1 = scheduler.schedule(
                new OrderTimeoutEvent(ORDER_1), Instant.parse("2020-01-01T00:00:00Z"));
        ScheduleResult created2 = scheduler.schedule(
                new OrderTimeoutEvent(ORDER_2), Instant.parse("2020-01-01T00:00:00Z"));
        assertThat(created1).isInstanceOf(ScheduleResult.Created.class);
        assertThat(created2).isInstanceOf(ScheduleResult.Created.class);
        Map<Long, UUID> orderToTask = new ConcurrentHashMap<>();
        orderToTask.put(ORDER_1, ((ScheduleResult.Created) created1).taskId());
        orderToTask.put(ORDER_2, ((ScheduleResult.Created) created2).taskId());
        awaitQueueCard(2, REDIS_WAIT);

        int popsBefore = worker.redisPopCount();
        LUA_POP_PROBE.armed.set(true);
        RECORDER.arm();
        SecondClaimGate.armed.set(true);
        worker.start();

        DualReplicaTestHarness.awaitLatch(
                SecondClaimGate.blocked, WAIT, "同批第二条 FOR UPDATE 必须被挡在执行前");
        DualReplicaTestHarness.awaitLatch(
                ListenerGate.firstEntered, WAIT, "挡住第二条领取时第一条必须已进入监听");
        assertThat(ListenerGate.secondEntered.getCount())
                .as("挡住第二条 DB 领取时第二条不得进入监听")
                .isEqualTo(1L);

        assertThat(LUA_POP_PROBE.calls)
                .as("被挡窗口内必须仅发起 1 次 Lua POP 且同批返回 >= 2")
                .hasSize(1);
        assertThat(LUA_POP_PROBE.calls.get(0).returnedCount())
                .as("单次 Lua POP 必须返回 >= 2 条候选")
                .isGreaterThanOrEqualTo(2);
        assertThat(worker.redisPopCount() - popsBefore)
                .as("本轮须经 Lua 弹出两条，不能靠 dbFallbackScanCount 反推")
                .isEqualTo(2);

        long firstOrder = ListenerGate.firstOrderId.get();
        long secondOrder = firstOrder == ORDER_1 ? ORDER_2 : ORDER_1;
        UUID firstTaskId = orderToTask.get(firstOrder);
        UUID secondTaskId = orderToTask.get(secondOrder);

        TaskRow row1;
        TaskRow row2;
        try (Connection dbObserver = openIndependentConnection()) {
            row1 = readTask(dbObserver, firstTaskId);
            row2 = readTask(dbObserver, secondTaskId);
        }
        assertThat(row1.status()).as("第一条必须已提交为 PROCESSING").isEqualTo(STATUS_PROCESSING);
        assertThat(row1.attempts()).as("第一条提交消耗一次领取").isEqualTo(1);
        assertThat(row2.status()).as("第二条仍应 PENDING").isEqualTo(STATUS_PENDING);
        assertThat(row2.attempts()).as("第二条不得预领消耗次数").isEqualTo(0);

        SecondClaimGate.armed.set(false);
        EventLog.record("second-gate-released");
        SecondClaimGate.allow.countDown();
        DualReplicaTestHarness.awaitLatch(
                ListenerGate.secondEntered, WAIT, "放行第二条领取后应进入监听");
        ListenerGate.allowReturn.countDown();

        awaitSuccess(firstTaskId, WAIT);
        awaitSuccess(secondTaskId, WAIT);

        List<String> events = EventLog.snapshot();
        System.out.println("[W01-R01-MySQL-Redis 事件] firstTaskId=" + firstTaskId
                + " secondTaskId=" + secondTaskId
                + " popsDelta=" + (worker.redisPopCount() - popsBefore)
                + " dbFallbackScanCount=" + worker.dbFallbackScanCount()
                + " luaCalls=" + LUA_POP_PROBE.calls
                + " events=" + events);
        assertThat(events).contains(
                "first-commit",
                "first-handoff",
                "listener-1-enter",
                "second-claim-blocked",
                "second-gate-released",
                "second-claim-entered",
                "listener-2-enter"
        );
        assertThat(events.indexOf("first-commit"))
                .isLessThan(events.indexOf("first-handoff"));
        assertThat(events.indexOf("first-handoff"))
                .isLessThan(events.indexOf("listener-1-enter"));
        assertThat(events.indexOf("second-claim-blocked"))
                .isLessThan(events.indexOf("second-gate-released"));
        assertThat(events.indexOf("second-gate-released"))
                .isLessThan(events.indexOf("second-claim-entered"));
        assertThat(events.indexOf("second-claim-entered"))
                .isLessThan(events.indexOf("listener-2-enter"));
    }

    private static void awaitSuccess(UUID taskId, Duration timeout) throws SQLException {
        long deadline = System.nanoTime() + timeout.toNanos();
        TaskRow last = null;
        while (System.nanoTime() < deadline) {
            try (Connection dbObserver = openIndependentConnection()) {
                last = readTask(dbObserver, taskId);
            }
            if (last.status() == STATUS_SUCCESS && last.attempts() == 1) {
                return;
            }
            CountDownLatch tick = new CountDownLatch(1);
            try {
                tick.await(25, TimeUnit.MILLISECONDS);
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                throw new AssertionError("等待任务收尾被中断", ex);
            }
        }
        throw new AssertionError("任务 " + taskId + " 未在窗口内收尾 SUCCESS，last=" + last);
    }

    private static TaskRow readTask(Connection conn, UUID taskId) throws SQLException {
        String sql = """
                SELECT status, attempts, claim_token
                FROM deferx_task WHERE id = ?
                """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setBytes(1, uuidToBytes(taskId));
            try (ResultSet rs = rsOrFail(ps, taskId)) {
                byte[] tokenBytes = rs.getBytes("claim_token");
                return new TaskRow(
                        rs.getShort("status"),
                        rs.getInt("attempts"),
                        tokenBytes == null ? null : bytesToUuid(tokenBytes));
            }
        }
    }

    private static ResultSet rsOrFail(PreparedStatement ps, UUID taskId) throws SQLException {
        ResultSet rs = ps.executeQuery();
        assertThat(rs.next()).as("独立连接应查到任务 %s", taskId).isTrue();
        return rs;
    }

    private static Connection openIndependentConnection() throws SQLException {
        return DriverManager.getConnection(container.getJdbcUrl(), container.getUsername(), container.getPassword());
    }

    private static ConfigurableApplicationContext startReplica() {
        SpringApplication app = new SpringApplication(ReplicaApp.class);
        app.setWebApplicationType(WebApplicationType.NONE);
        return app.run(
                "--deferx.redis.enabled=true",
                "--deferx.redis.prefix=" + REDIS_PREFIX,
                "--deferx.worker.concurrency=4",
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

    record TaskRow(short status, int attempts, UUID claimToken) {}

    private static void awaitQueueCard(long expected, Duration timeout) {
        long deadline = System.nanoTime() + timeout.toNanos();
        Long last = null;
        while (System.nanoTime() < deadline) {
            last = observer.opsForZSet().zCard(QUEUE_KEY);
            if (last != null && last == expected) {
                return;
            }
            CountDownLatch tick = new CountDownLatch(1);
            try {
                tick.await(50, TimeUnit.MILLISECONDS);
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                throw new AssertionError("等待 ZSET 成员被中断", ex);
            }
        }
        throw new AssertionError("独立 Redis 未观测到 " + expected + " 个 ZSET 成员 lastCard=" + last);
    }

    private static LettuceConnectionFactory newObserverFactory() {
        RedisStandaloneConfiguration cfg = new RedisStandaloneConfiguration(
                redis.getHost(), redis.getMappedPort(6379));
        LettuceConnectionFactory factory = new LettuceConnectionFactory(cfg);
        factory.afterPropertiesSet();
        return factory;
    }

    static final class ReplicaDbHolder {
        static DataSource dataSource;
    }

    static final class RedisHolder {
        static String host;
        static int port;
    }

    static final class EventLog {
        static final List<String> events = new CopyOnWriteArrayList<>();

        static void record(String name) {
            events.add(name);
        }

        static List<String> snapshot() {
            return new ArrayList<>(events);
        }

        static void reset() {
            events.clear();
        }
    }

    static final class SecondClaimGate {
        static final AtomicBoolean armed = new AtomicBoolean();
        static final AtomicInteger locks = new AtomicInteger();
        static volatile CountDownLatch blocked = new CountDownLatch(1);
        static volatile CountDownLatch allow = new CountDownLatch(1);

        static void reset() {
            armed.set(false);
            locks.set(0);
            blocked = new CountDownLatch(1);
            allow = new CountDownLatch(1);
        }
    }

    static final class ListenerGate {
        static final AtomicLong firstOrderId = new AtomicLong(-1L);
        static volatile CountDownLatch firstEntered = new CountDownLatch(1);
        static volatile CountDownLatch secondEntered = new CountDownLatch(1);
        static volatile CountDownLatch allowReturn = new CountDownLatch(1);

        static void reset() {
            firstOrderId.set(-1L);
            firstEntered = new CountDownLatch(1);
            secondEntered = new CountDownLatch(1);
            allowReturn = new CountDownLatch(1);
        }
    }

    static final class GatedTransactionManager extends DataSourceTransactionManager {
        GatedTransactionManager(DataSource dataSource) {
            super(dataSource);
        }

        @Override
        protected void doCommit(DefaultTransactionStatus status) {
            super.doCommit(status);
            if (W01R0xProbeSupport.isWorkerThread()
                    && SecondClaimGate.locks.get() == 1
                    && !EventLog.events.contains("first-commit")) {
                EventLog.record("first-commit");
            }
        }
    }

    static DataSource wrapGate(DataSource target) {
        return new org.springframework.jdbc.datasource.DelegatingDataSource(target) {
            @Override
            public Connection getConnection() throws SQLException {
                return gateConnection(super.getConnection());
            }

            @Override
            public Connection getConnection(String username, String password) throws SQLException {
                return gateConnection(super.getConnection(username, password));
            }
        };
    }

    private static Connection gateConnection(Connection conn) {
        return (Connection) Proxy.newProxyInstance(
                Connection.class.getClassLoader(),
                new Class<?>[]{Connection.class},
                (proxy, method, args) -> {
                    try {
                        if ("prepareStatement".equals(method.getName())
                                && args != null && args.length >= 1 && args[0] instanceof String sql
                                && sql.toUpperCase(Locale.ROOT).contains("FOR UPDATE")) {
                            PreparedStatement ps = (PreparedStatement) method.invoke(conn, args);
                            return gateLockStatement(ps);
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

    private static PreparedStatement gateLockStatement(PreparedStatement ps) {
        return (PreparedStatement) Proxy.newProxyInstance(
                PreparedStatement.class.getClassLoader(),
                new Class<?>[]{PreparedStatement.class},
                (proxy, method, args) -> {
                    try {
                        if ("executeQuery".equals(method.getName()) && W01R0xProbeSupport.isWorkerThread()) {
                            int n = SecondClaimGate.locks.incrementAndGet();
                            if (n == 2 && SecondClaimGate.armed.get()) {
                                EventLog.record("second-claim-blocked");
                                SecondClaimGate.blocked.countDown();
                                DualReplicaTestHarness.awaitLatch(
                                        SecondClaimGate.allow, WAIT, "放行同批第二条 FOR UPDATE");
                                EventLog.record("second-claim-entered");
                            }
                        }
                        return method.invoke(ps, args);
                    } catch (InvocationTargetException ex) {
                        throw ex.getCause();
                    }
                });
    }

    @DeferXType("ORDER_TIMEOUT")
    record OrderTimeoutEvent(@DeferXKey long orderId) {}

    public static class OrderCloseService {
        @DeferXListener
        @Transactional
        public void onTimeout(OrderTimeoutEvent event) {
            if (ListenerGate.firstOrderId.compareAndSet(-1L, event.orderId())) {
                EventLog.record("listener-1-enter");
                ListenerGate.firstEntered.countDown();
            } else {
                EventLog.record("listener-2-enter");
                ListenerGate.secondEntered.countDown();
            }
            DualReplicaTestHarness.awaitLatch(ListenerGate.allowReturn, WAIT, "放行监听返回");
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
            return wrapGate(ReplicaDbHolder.dataSource);
        }

        @Bean
        PlatformTransactionManager transactionManager(DataSource ds) {
            return new GatedTransactionManager(ds);
        }

        @Bean
        RedisConnectionFactory redisConnectionFactory() {
            RedisStandaloneConfiguration cfg = new RedisStandaloneConfiguration(
                    RedisHolder.host, RedisHolder.port);
            LettuceConnectionFactory raw = new LettuceConnectionFactory(cfg);
            raw.afterPropertiesSet();
            return LUA_POP_PROBE.wrap(raw);
        }

        @Bean
        OrderCloseService orderCloseService() {
            return new OrderCloseService();
        }
    }
}
