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
import org.springframework.data.redis.connection.RedisConnection;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.connection.RedisStandaloneConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.annotation.EnableTransactionManagement;
import org.springframework.transaction.annotation.Transactional;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * W-01 / R-02 第二案：PostgreSQL 15.20 + Redis 6.2.24。并发 33、预置 40 条到期任务；
 * 严格 2 次 Lua POP：首轮 batch=32 且实取 32，下一轮 batch=1 且实取 1，满载不发新弹出。
 *
 * @author CodingOX
 * @since 2026-12-24
 */
@Tag("container")
@Timeout(90)
class PostgresW01R02RedisInternalCapContainerTest {

    private static final short STATUS_PENDING = 0;
    private static final short STATUS_PROCESSING = 1;
    private static final short STATUS_SUCCESS = 2;
    private static final int CONCURRENCY = 33;
    private static final int INTERNAL_CAP = 32;
    private static final int TASK_COUNT = 40;
    private static final long ORDER_BASE = 15521L;
    private static final Duration WAIT = Duration.ofSeconds(20);
    private static final Duration REDIS_WAIT = Duration.ofSeconds(5);
    private static final Duration SCAN_INTERVAL = Duration.ofSeconds(30);
    private static final String REDIS_PREFIX = "deferx:test:w01r02c2pg";
    private static final String QUEUE_KEY = REDIS_PREFIX + ":queue";
    private static final String REDIS_IMAGE =
            "docker.io/library/redis:6.2@sha256:c1198c5ef10fbd0fefe26662bf27eec3fec17dbae77b025e1a45aeb6b9a4f231";

    private static PostgreSQLContainer<?> postgres;
    private static GenericContainer<?> redis;
    private static DriverManagerDataSource dataSource;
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
        postgres = BaselineDatabaseContainers.newPostgresContainer();
        postgres.start();

        redis = new GenericContainer<>(DockerImageName.parse(REDIS_IMAGE))
                .withExposedPorts(6379)
                .withStartupTimeout(Duration.ofSeconds(60));
        redis.start();

        var info = redis.execInContainer("redis-cli", "INFO", "server");
        System.out.println(info.getStdout());
        assertThat(info.getStdout()).contains("redis_version:6.2");

        dataSource = newReplicaDataSource();
        try (Connection conn = dataSource.getConnection()) {
            BaselineDatabaseContainers.DatabaseMetadataSnapshot snap =
                    BaselineDatabaseContainers.inspect(postgres, conn, "SELECT version()");
            System.out.println(snap.formatForLog(
                    "PG-W01R02RedisInternalCap", AuthoritativeDdlLoader.POSTGRES_DDL_RELATIVE_PATH));
            AuthoritativeDdlLoader.execute(conn, AuthoritativeDdlLoader.resolvePostgresDdlPath());
            try (Statement stmt = conn.createStatement()) {
                stmt.execute("""
                        CREATE TABLE demo_orders (
                            order_id BIGINT NOT NULL PRIMARY KEY,
                            closed SMALLINT NOT NULL
                        )
                        """);
            }
        }

        observerFactory = newObserverFactory();
        observer = new StringRedisTemplate(observerFactory);
        observer.afterPropertiesSet();
        try (RedisConnection connection = observerFactory.getConnection()) {
            Properties server = connection.serverCommands().info("server");
            System.out.println("observer INFO server: " + server);
            assertThat(String.valueOf(server.get("redis_version"))).startsWith("6.2");
        }

        ReplicaDbHolder.dataSource = dataSource;
        RedisHolder.host = redis.getHost();
        RedisHolder.port = redis.getMappedPort(6379);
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
        if (observerFactory != null) {
            observerFactory.destroy();
        }
        if (redis != null) {
            redis.stop();
        }
        if (postgres != null) {
            postgres.stop();
        }
    }

    @BeforeEach
    void cleanTables() throws SQLException {
        worker.stop();
        LUA_POP_PROBE.reset();
        RECORDER.reset();
        ListenerGate.reset();
        try (Connection conn = openIndependentConnection(); Statement stmt = conn.createStatement()) {
            stmt.execute("TRUNCATE TABLE deferx_task");
            stmt.execute("TRUNCATE TABLE demo_orders");
        }
        observer.delete(QUEUE_KEY);
    }

    @Test
    void shouldCapFirstLuaPopToInternalLimitThenRefillOneSlotOnPostgres15Redis62()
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
        awaitQueueCard(TASK_COUNT, REDIS_WAIT);

        int popsBefore = worker.redisPopCount();
        int skipsBefore = worker.fullLoadSkipCount();
        LUA_POP_PROBE.armed.set(true);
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
        try (Connection dbObserver = openIndependentConnection()) {
            second = snapshot(dbObserver);
        }
        assertThat(second.success()).isEqualTo(0);
        assertThat(second.processing()).isEqualTo(CONCURRENCY);
        assertThat(second.pending()).isEqualTo(TASK_COUNT - CONCURRENCY);
        assertThat(second.pendingWithAttempts()).isEqualTo(0);
        assertThat(observer.opsForZSet().zCard(QUEUE_KEY)).isEqualTo((long) (TASK_COUNT - CONCURRENCY));
        assertThat(worker.redisPopCount() - popsBefore).isEqualTo(CONCURRENCY);
        assertThat(LUA_POP_PROBE.calls)
                .as("内部上限 32 后补 1 即满载，总 Lua POP 必须严格为 2")
                .hasSize(2);
        assertThat(LUA_POP_PROBE.calls.get(0).limit()).isEqualTo(INTERNAL_CAP);
        assertThat(LUA_POP_PROBE.calls.get(0).returnedCount()).isEqualTo(INTERNAL_CAP);
        assertThat(LUA_POP_PROBE.calls.get(1).limit()).isEqualTo(1);
        assertThat(LUA_POP_PROBE.calls.get(1).returnedCount()).isEqualTo(1);
        for (WorkerDiagnostics.DiscoveryEvent event : RECORDER.snapshotDiscoveries()) {
            W01R0xProbeSupport.assertDiscoveryInvariant(event, CONCURRENCY);
        }
        System.out.println("[W01-R02-PG-Redis-Cap32] calls=" + LUA_POP_PROBE.calls
                + " popsDelta=" + (worker.redisPopCount() - popsBefore)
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
             ResultSet rs = stmt.executeQuery("SELECT status, attempts FROM deferx_task")) {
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

    private static ConfigurableApplicationContext startReplica() {
        SpringApplication app = new SpringApplication(ReplicaApp.class);
        app.setWebApplicationType(WebApplicationType.NONE);
        return app.run(
                "--deferx.redis.enabled=true",
                "--deferx.redis.prefix=" + REDIS_PREFIX,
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
        DriverManagerDataSource ds = new DriverManagerDataSource(
                postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
        ds.setDriverClassName(postgres.getDriverClassName());
        return ds;
    }

    private static LettuceConnectionFactory newObserverFactory() {
        RedisStandaloneConfiguration cfg = new RedisStandaloneConfiguration(
                redis.getHost(), redis.getMappedPort(6379));
        LettuceConnectionFactory factory = new LettuceConnectionFactory(cfg);
        factory.afterPropertiesSet();
        return factory;
    }

    private static Connection openIndependentConnection() throws SQLException {
        return DriverManager.getConnection(postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
    }

    record Snapshot(int pending, int processing, int success, int pendingWithAttempts) {}

    static final class ReplicaDbHolder {
        static DataSource dataSource;
    }

    static final class RedisHolder {
        static String host;
        static int port;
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
            return ReplicaDbHolder.dataSource;
        }

        @Bean
        PlatformTransactionManager transactionManager(DataSource ds) {
            return new DataSourceTransactionManager(ds);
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
