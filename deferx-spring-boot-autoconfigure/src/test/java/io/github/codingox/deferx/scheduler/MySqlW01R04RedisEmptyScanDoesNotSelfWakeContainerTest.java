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
import org.testcontainers.containers.MySQLContainer;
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
 * W-01 / R-04：MySQL 5.7.44 + Redis 6.2.24。覆盖两案（并发 4 / 20 条、并发 33 / 40 条）；
 * 同时监测 Lua POP 与 DB 兜底 listDue / dbFallbackScanCount，排空全槽归还后捕获真实空弹出并
 * 等待扫描到点终点，断言窗口内全部候选请求增量严格为 0 且唤醒原因为 SCAN_TIMEOUT。
 *
 * @author CodingOX
 * @since 2026-12-24
 */
@Tag("container")
@Timeout(90)
class MySqlW01R04RedisEmptyScanDoesNotSelfWakeContainerTest {

    private static final short STATUS_PENDING = 0;
    private static final short STATUS_PROCESSING = 1;
    private static final short STATUS_SUCCESS = 2;
    private static final int INTERNAL_CAP = 32;
    private static final long ORDER_BASE = 16101L;
    private static final Duration WAIT = Duration.ofSeconds(20);
    private static final Duration REDIS_WAIT = Duration.ofSeconds(5);
    private static final Duration SCAN_INTERVAL = Duration.ofSeconds(2);
    private static final String REDIS_PREFIX = "deferx:test:w01r04mysql";
    private static final String REDIS_IMAGE =
            "docker.io/library/redis:6.2@sha256:c1198c5ef10fbd0fefe26662bf27eec3fec17dbae77b025e1a45aeb6b9a4f231";

    private static MySQLContainer<?> mysql;
    private static GenericContainer<?> redis;
    private static DriverManagerDataSource dataSource;
    private static LettuceConnectionFactory observerFactory;
    private static StringRedisTemplate observer;
    private static final W01R0xProbeSupport.LuaPopProbe LUA_POP_PROBE = new W01R0xProbeSupport.LuaPopProbe();
    private static final W01R0xProbeSupport.ListDueProbe LIST_DUE_PROBE = new W01R0xProbeSupport.ListDueProbe();
    private static final W01R0xProbeSupport.DiscoveryRecorder RECORDER = new W01R0xProbeSupport.DiscoveryRecorder();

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
        assertThat(info.getStdout()).contains("redis_version:6.2");

        dataSource = newReplicaDataSource();
        try (Connection conn = dataSource.getConnection()) {
            BaselineDatabaseContainers.DatabaseMetadataSnapshot snap =
                    BaselineDatabaseContainers.inspect(mysql, conn, "SELECT VERSION()");
            System.out.println(snap.formatForLog(
                    "MySQL-W01R04RedisEmptyScan", AuthoritativeDdlLoader.MYSQL_DDL_RELATIVE_PATH));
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
        if (mysql != null) {
            mysql.stop();
        }
    }

    @BeforeEach
    void resetState() throws SQLException {
        LUA_POP_PROBE.reset();
        LIST_DUE_PROBE.reset();
        RECORDER.reset();
        ListenerGate.reset(4);
        try (Connection conn = openIndependentConnection(); Statement stmt = conn.createStatement()) {
            stmt.execute("TRUNCATE TABLE deferx_task");
            stmt.execute("TRUNCATE TABLE demo_orders");
        }
    }

    @Test
    void shouldNotPopAgainAfterEmptyScanOnMysql57Redis62() throws SQLException {
        runEmptyScanCase(4, 20, ORDER_BASE, REDIS_PREFIX);
    }

    @Test
    void shouldNotPopAgainAfterEmptyScanForConcurrency33OnMysql57Redis62() throws SQLException {
        runEmptyScanCase(33, 40, ORDER_BASE + 100, REDIS_PREFIX + "c33");
    }

    private void runEmptyScanCase(int concurrency, int taskCount, long orderBase, String prefix) throws SQLException {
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
            LIST_DUE_PROBE.armed.set(true);
            RECORDER.arm();
            worker.start();

            DualReplicaTestHarness.awaitLatch(
                    ListenerGate.allSlotsEntered, WAIT, "首轮 " + concurrency + " 个监听必须进入");
            long filledAt = System.nanoTime();
            Snapshot first;
            try (Connection dbObserver = openIndependentConnection()) {
                first = snapshot(dbObserver);
            }
            assertThat(first.processing()).isEqualTo(concurrency);
            assertThat(first.pending()).isEqualTo(taskCount - concurrency);
            assertThat(observer.opsForZSet().zCard(queueKey)).isEqualTo((long) (taskCount - concurrency));
            assertThat(worker.redisPopCount() - popsBefore).isEqualTo(concurrency);
            assertThat(LUA_POP_PROBE.calls.get(0).limit()).isEqualTo(Math.min(concurrency, INTERNAL_CAP));

            AtomicInteger luaAtEnter = new AtomicInteger(-1);
            AtomicInteger luaAtExit = new AtomicInteger(-1);
            AtomicInteger dbAtEnter = new AtomicInteger(-1);
            AtomicInteger dbAtExit = new AtomicInteger(-1);
            AtomicInteger fallbackAtEnter = new AtomicInteger(-1);
            AtomicInteger fallbackAtExit = new AtomicInteger(-1);
            AtomicInteger idleIdx = new AtomicInteger(-1);
            RECORDER.watchIdleWindow(
                    concurrency,
                    () -> !LUA_POP_PROBE.emptyBatches.isEmpty(),
                    () -> {
                        luaAtEnter.set(LUA_POP_PROBE.calls.size());
                        dbAtEnter.set(LIST_DUE_PROBE.calls.size());
                        fallbackAtEnter.set(worker.dbFallbackScanCount());
                        idleIdx.set(RECORDER.idleWaits.size());
                    },
                    () -> {
                        luaAtExit.set(LUA_POP_PROBE.calls.size());
                        dbAtExit.set(LIST_DUE_PROBE.calls.size());
                        fallbackAtExit.set(worker.dbFallbackScanCount());
                    }
            );

            ListenerGate.releaseAll.countDown();
            Snapshot drained = awaitSnapshot(taskCount, 0, 0, WAIT);
            long drainMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - filledAt);
            assertThat(drained.success()).isEqualTo(taskCount);
            assertThat(observer.opsForZSet().zCard(queueKey)).isEqualTo(0L);
            assertThat(worker.redisPopCount() - popsBefore).isEqualTo(taskCount);
            assertThat(drainMs).isLessThan(SCAN_INTERVAL.toMillis());

            DualReplicaTestHarness.awaitLatch(
                    RECORDER.idleEnteredLatch(), WAIT, "排空且全槽归还后必须捕获真实空 Lua 弹出并进入空闲等待");
            DualReplicaTestHarness.awaitLatch(
                    RECORDER.idleExitedLatch(), Duration.ofSeconds(10), "空闲等待必须由定时扫描到点唤醒");

            W01R0xProbeSupport.IdleWaitRecord record = RECORDER.idleWaits.get(idleIdx.get());
            long elapsedMs = TimeUnit.NANOSECONDS.toMillis(record.elapsedNanos());
            assertThat(record.availableSlots()).isEqualTo(concurrency);
            assertThat(LUA_POP_PROBE.emptyBatches).isNotEmpty();
            assertThat(record.wakeReason())
                    .as("空闲等待不得因还槽自唤醒，实际=%s", record)
                    .isEqualTo("SCAN_TIMEOUT");
            assertThat(elapsedMs).isGreaterThanOrEqualTo(record.waitMillis() - 150L);
            assertThat(luaAtExit.get() - luaAtEnter.get())
                    .as("空查窗口内不得发出额外 Lua POP")
                    .isZero();
            assertThat(dbAtExit.get() - dbAtEnter.get())
                    .as("空查窗口内不得发出额外 DB 兜底查询")
                    .isZero();
            assertThat(fallbackAtExit.get() - fallbackAtEnter.get())
                    .as("空查窗口内 dbFallbackScanCount 不得增长")
                    .isZero();

            // 终点合法扫描必须实际触发（周期兜底或 Lua 弹出）
            awaitNextDiscovery(luaAtExit.get(), dbAtExit.get(), Duration.ofSeconds(5));
            for (WorkerDiagnostics.DiscoveryEvent event : RECORDER.snapshotDiscoveries()) {
                W01R0xProbeSupport.assertDiscoveryInvariant(event, concurrency);
            }
            System.out.println("[W01-R04-MySQL-Redis c=" + concurrency + "] emptyBatches=" + LUA_POP_PROBE.emptyBatches
                    + " emptyDbLimits=" + LIST_DUE_PROBE.emptyLimits
                    + " idleRecord=" + record
                    + " luaWindowDelta=" + (luaAtExit.get() - luaAtEnter.get())
                    + " dbWindowDelta=" + (dbAtExit.get() - dbAtEnter.get())
                    + " fallbackWindowDelta=" + (fallbackAtExit.get() - fallbackAtEnter.get())
                    + " popsDelta=" + (worker.redisPopCount() - popsBefore)
                    + " drainMs=" + drainMs);
            worker.stop();
        } finally {
            ListenerGate.releaseAll.countDown();
            observer.delete(queueKey);
        }
    }

    private static void awaitNextDiscovery(int luaBaseline, int dbBaseline, Duration timeout) {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            if (LUA_POP_PROBE.calls.size() > luaBaseline || LIST_DUE_PROBE.calls.size() > dbBaseline) {
                return;
            }
            CountDownLatch tick = new CountDownLatch(1);
            try {
                tick.await(20, TimeUnit.MILLISECONDS);
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                throw new AssertionError("等待终点合法扫描被中断", ex);
            }
        }
        throw new AssertionError("扫描到点唤醒后未观测到下一轮合法发现");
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
                "--deferx.worker.scan-interval=2s",
                "--deferx.worker.recovery-interval=1h",
                "--deferx.worker.shutdown-timeout=8s",
                "--deferx.execution.lease-duration=30s",
                "--deferx.execution.renew-interval=1h",
                "--deferx.execution.max-duration=60s"
        );
    }

    private static DriverManagerDataSource newReplicaDataSource() {
        DriverManagerDataSource ds = new DriverManagerDataSource(
                mysql.getJdbcUrl(), mysql.getUsername(), mysql.getPassword());
        ds.setDriverClassName(mysql.getDriverClassName());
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
        return DriverManager.getConnection(mysql.getJdbcUrl(), mysql.getUsername(), mysql.getPassword());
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
            return LIST_DUE_PROBE.wrap(ReplicaDbHolder.dataSource);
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
