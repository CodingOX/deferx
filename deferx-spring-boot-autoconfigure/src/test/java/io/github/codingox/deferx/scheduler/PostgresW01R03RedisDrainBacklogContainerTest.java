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
import java.util.List;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * W-01 / R-03：PostgreSQL 15.20 + Redis 6.2.24。覆盖两案（并发 4 / 20 条、并发 33 / 40 条）；
 * 完成首轮快照后放行全部监听，校验每轮上限与相邻非空轮次间隔，积压须持续补位排空。
 *
 * @author CodingOX
 * @since 2026-12-24
 */
@Tag("container")
@Timeout(90)
class PostgresW01R03RedisDrainBacklogContainerTest {

    private static final short STATUS_PENDING = 0;
    private static final short STATUS_PROCESSING = 1;
    private static final short STATUS_SUCCESS = 2;
    private static final int INTERNAL_CAP = 32;
    private static final long ORDER_BASE = 15801L;
    private static final Duration WAIT = Duration.ofSeconds(20);
    private static final Duration REDIS_WAIT = Duration.ofSeconds(5);
    private static final Duration SCAN_INTERVAL = Duration.ofSeconds(30);
    private static final String REDIS_PREFIX = "deferx:test:w01r03pg";
    private static final String REDIS_IMAGE =
            "docker.io/library/redis:6.2@sha256:c1198c5ef10fbd0fefe26662bf27eec3fec17dbae77b025e1a45aeb6b9a4f231";

    private static PostgreSQLContainer<?> postgres;
    private static GenericContainer<?> redis;
    private static DriverManagerDataSource dataSource;
    private static LettuceConnectionFactory observerFactory;
    private static StringRedisTemplate observer;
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
                    "PG-W01R03RedisDrainBacklog", AuthoritativeDdlLoader.POSTGRES_DDL_RELATIVE_PATH));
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
    }

    @AfterAll
    static void tearDown() {
        ListenerGate.releaseAll.countDown();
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
    void resetState() throws SQLException {
        LUA_POP_PROBE.reset();
        RECORDER.reset();
        ListenerGate.reset(4);
        try (Connection conn = openIndependentConnection(); Statement stmt = conn.createStatement()) {
            stmt.execute("TRUNCATE TABLE deferx_task");
            stmt.execute("TRUNCATE TABLE demo_orders");
        }
    }

    @Test
    void shouldKeepRefillingUntilBacklogDrainsOnPostgres15Redis62() throws SQLException {
        runDrainCase(4, 20, ORDER_BASE, REDIS_PREFIX);
    }

    @Test
    void shouldKeepRefillingUntilBacklogDrainsForConcurrency33OnPostgres15Redis62() throws SQLException {
        runDrainCase(33, 40, ORDER_BASE + 100, REDIS_PREFIX + "c33");
    }

    private void runDrainCase(int concurrency, int taskCount, long orderBase, String prefix) throws SQLException {
        String queueKey = prefix + ":queue";
        observer.delete(queueKey);
        ListenerGate.reset(concurrency);
        try (ConfigurableApplicationContext replica = startReplica(concurrency, prefix)) {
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
            awaitQueueCard(queueKey, taskCount, REDIS_WAIT);

            int popsBefore = worker.redisPopCount();
            LUA_POP_PROBE.armed.set(true);
            RECORDER.arm();
            long startedAt = System.nanoTime();
            worker.start();

            DualReplicaTestHarness.awaitLatch(
                    ListenerGate.allSlotsEntered, WAIT, "首轮 " + concurrency + " 个监听必须进入");
            long filledAt = System.nanoTime();
            assertThat(ListenerGate.entered.get()).isEqualTo(concurrency);

            Snapshot first;
            try (Connection dbObserver = openIndependentConnection()) {
                first = snapshot(dbObserver);
            }
            assertThat(first.processing()).isEqualTo(concurrency);
            assertThat(first.pending()).isEqualTo(taskCount - concurrency);
            assertThat(first.success()).isEqualTo(0);
            assertThat(first.pendingWithAttempts()).isEqualTo(0);
            assertThat(observer.opsForZSet().zCard(queueKey)).isEqualTo((long) (taskCount - concurrency));
            assertThat(worker.redisPopCount() - popsBefore).isEqualTo(concurrency);
            assertThat(LUA_POP_PROBE.calls).isNotEmpty();
            assertThat(LUA_POP_PROBE.calls.get(0).limit()).isEqualTo(Math.min(concurrency, INTERNAL_CAP));
            assertThat(LUA_POP_PROBE.calls.get(0).returnedCount()).isEqualTo(Math.min(concurrency, INTERNAL_CAP));

            int callsAfterFirst = LUA_POP_PROBE.calls.size();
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
            assertThat(observer.opsForZSet().zCard(queueKey)).isEqualTo(0L);
            assertThat(LUA_POP_PROBE.calls.size()).isGreaterThan(callsAfterFirst);
            assertThat(worker.redisPopCount() - popsBefore).isEqualTo(taskCount);

            assertLimitsAndIntervals(concurrency, LUA_POP_PROBE.calls, RECORDER.snapshotDiscoveries());
            System.out.println("[W01-R03-PG-Redis c=" + concurrency + "] batches=" + LUA_POP_PROBE.batches
                    + " popsDelta=" + (worker.redisPopCount() - popsBefore)
                    + " first=" + first
                    + " drained=" + drained
                    + " drainMs=" + TimeUnit.NANOSECONDS.toMillis(drainedAt - filledAt));
            worker.stop();
        } finally {
            ListenerGate.releaseAll.countDown();
            observer.delete(queueKey);
        }
    }

    private static void assertLimitsAndIntervals(
            int concurrency,
            List<W01R0xProbeSupport.CandidateCall> calls,
            List<WorkerDiagnostics.DiscoveryEvent> discoveries) {
        int cap = Math.min(concurrency, INTERNAL_CAP);
        for (W01R0xProbeSupport.CandidateCall call : calls) {
            assertThat(call.limit())
                    .as("每轮 Lua 请求上限必须在 [1, %s] 内，实际=%s", cap, call)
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
            try (Connection dbObserver = openIndependentConnection()) {
                last = snapshot(dbObserver);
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

    private static void awaitQueueCard(String queueKey, long expected, Duration timeout) {
        long deadline = System.nanoTime() + timeout.toNanos();
        Long last = null;
        while (System.nanoTime() < deadline) {
            last = observer.opsForZSet().zCard(queueKey);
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

    private static ConfigurableApplicationContext startReplica(int concurrency, String prefix) {
        SpringApplication app = new SpringApplication(ReplicaApp.class);
        app.setWebApplicationType(WebApplicationType.NONE);
        return app.run(
                "--deferx.redis.enabled=true",
                "--deferx.redis.prefix=" + prefix,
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
