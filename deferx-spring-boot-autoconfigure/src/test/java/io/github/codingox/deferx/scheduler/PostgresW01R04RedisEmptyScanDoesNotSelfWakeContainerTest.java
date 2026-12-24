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
import org.springframework.data.redis.connection.RedisConnection;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.connection.RedisScriptingCommands;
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
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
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
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * W-01 / R-04：PostgreSQL 15.20 + Redis 6.2.24。并发 4、预置 20 条到期任务排空后，
 * 空查不得因还槽自唤醒；安静窗不得再发 Lua POP。
 *
 * @author CodingOX
 * @since 2026-12-24
 */
@Tag("container")
@Timeout(60)
class PostgresW01R04RedisEmptyScanDoesNotSelfWakeContainerTest {

    private static final short STATUS_PENDING = 0;
    private static final short STATUS_PROCESSING = 1;
    private static final short STATUS_SUCCESS = 2;
    private static final int CONCURRENCY = 4;
    private static final int TASK_COUNT = 20;
    private static final long ORDER_BASE = 16151L;
    private static final Duration WAIT = Duration.ofSeconds(15);
    private static final Duration REDIS_WAIT = Duration.ofSeconds(5);
    private static final Duration SCAN_INTERVAL = Duration.ofSeconds(30);
    private static final String REDIS_PREFIX = "deferx:test:w01r04pg";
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
        assertThat(info.getStdout())
                .as("验收 Redis 6.2.x")
                .contains("redis_version:6.2");

        dataSource = newReplicaDataSource();
        try (Connection conn = dataSource.getConnection()) {
            BaselineDatabaseContainers.DatabaseMetadataSnapshot snap =
                    BaselineDatabaseContainers.inspect(postgres, conn, "SELECT version()");
            System.out.println(snap.formatForLog(
                    "PG-W01R04RedisEmptyScan", AuthoritativeDdlLoader.POSTGRES_DDL_RELATIVE_PATH));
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
            assertThat(String.valueOf(server.get("redis_version")))
                    .as("独立观测连接 redis_version")
                    .startsWith("6.2");
        }

        ReplicaDbHolder.dataSource = dataSource;
        RedisHolder.host = redis.getHost();
        RedisHolder.port = redis.getMappedPort(6379);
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
        LuaPopProbe.reset();
        ListenerGate.reset();
        try (Connection conn = openIndependentConnection(); Statement stmt = conn.createStatement()) {
            stmt.execute("TRUNCATE TABLE deferx_task");
            stmt.execute("TRUNCATE TABLE demo_orders");
        }
        observer.delete(QUEUE_KEY);
    }

    @Test
    void shouldNotPopAgainAfterEmptyScanOnPostgres15Redis62()
            throws SQLException, InterruptedException {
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
        LuaPopProbe.armed.set(true);
        long startedAt = System.nanoTime();
        worker.start();

        DualReplicaTestHarness.awaitLatch(ListenerGate.fourEntered, WAIT, "首轮四个监听必须进入");
        long fourEnteredAt = System.nanoTime();
        assertThat(ListenerGate.entered.get())
                .as("挡住首轮四条时不得再交接更多监听")
                .isEqualTo(CONCURRENCY);

        Snapshot first;
        try (Connection dbObserver = openIndependentConnection()) {
            first = snapshot(dbObserver);
        }
        assertThat(first.processing()).as("首轮独立连接 PROCESSING").isEqualTo(CONCURRENCY);
        assertThat(first.pending()).as("首轮独立连接 PENDING").isEqualTo(TASK_COUNT - CONCURRENCY);
        assertThat(first.success()).as("首轮尚无成功").isEqualTo(0);
        assertThat(first.pendingWithAttempts()).as("未领取行 attempts 必须为 0").isEqualTo(0);
        assertThat(observer.opsForZSet().zCard(QUEUE_KEY))
                .as("首轮弹出后 Redis 组剩余 16 个成员")
                .isEqualTo((long) (TASK_COUNT - CONCURRENCY));
        int firstPops = worker.redisPopCount() - popsBefore;
        assertThat(firstPops)
                .as("须有实际 Lua 弹出证据；不能把启动空扫的 DB 兜底当成 Redis 路径")
                .isEqualTo(CONCURRENCY);
        assertThat(LuaPopProbe.batches)
                .as("首轮必须发出 Lua 弹出，且 batch 绑定空槽")
                .isNotEmpty();
        int firstBatch = LuaPopProbe.batches.get(0);
        assertThat(firstBatch)
                .as("首轮 Lua 请求上限不得超过并发 4；超限即使终态正确也失败")
                .isEqualTo(CONCURRENCY);
        assertThat(firstPops)
                .as("返回数 ≤ 请求上限 ≤ 实际预留 ≤ min(空槽, 32)")
                .isLessThanOrEqualTo(firstBatch);

        int batchesAfterFirst = LuaPopProbe.batches.size();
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
        assertThat(observer.opsForZSet().zCard(QUEUE_KEY))
                .as("排空后 Redis 组不得残留成员")
                .isEqualTo(0L);
        assertThat(LuaPopProbe.batches.size())
                .as("放行后只要还有积压就必须继续 Lua 弹出，不得停在首轮")
                .isGreaterThan(batchesAfterFirst);
        assertThat(worker.redisPopCount() - popsBefore)
                .as("20 条到期任务都必须经 Lua 弹出")
                .isEqualTo(TASK_COUNT);
        int batchesAtDrain = LuaPopProbe.batches.size();
        int popsAtDrain = worker.redisPopCount();
        CountDownLatch quiet = new CountDownLatch(1);
        quiet.await(4, TimeUnit.SECONDS);
        assertThat(worker.redisPopCount())
                .as("排空后安静窗不得再弹出成员")
                .isEqualTo(popsAtDrain);
        assertThat(LuaPopProbe.batches.size() - batchesAtDrain)
                .as("排空后最多再发一次空 Lua POP；多次空 POP 说明还槽把循环从 awaitIdle 提前唤醒")
                .isBetween(0, 1);
        System.out.println("[W01-R04-PG-Redis] batches=" + LuaPopProbe.batches
                + " popsDelta=" + (worker.redisPopCount() - popsBefore)
                + " first=" + first
                + " drained=" + drained
                + " drainMs=" + TimeUnit.NANOSECONDS.toMillis(drainedAt - fourEnteredAt)
                + " batchesAtDrain=" + batchesAtDrain
                + " extraBatchesAfterDrain=" + (LuaPopProbe.batches.size() - batchesAtDrain));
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
        throw new AssertionError("独立 Redis 未观测到 " + expected + " 个 ZSET 成员 key="
                + QUEUE_KEY + " lastCard=" + last);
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

    static final class LuaPopProbe {
        static final AtomicBoolean armed = new AtomicBoolean();
        static final List<Integer> batches = new CopyOnWriteArrayList<>();

        static void reset() {
            armed.set(false);
            batches.clear();
        }

        static void recordIfPop(Object[] args) {
            // DefaultScriptExecutor 先 evalSha(String sha, ...)；脚本已缓存时不会落到 eval(byte[]).
            // POP Lua：1 个 KEY + cutoff + batch，用参数个数识别，不依赖脚本正文。
            if (!armed.get() || args == null || args.length < 4) {
                return;
            }
            if (!(args[2] instanceof Integer numKeys) || numKeys != 1) {
                return;
            }
            if (!(args[3] instanceof byte[][] keysAndArgs) || keysAndArgs.length != 3) {
                return;
            }
            batches.add(Integer.parseInt(new String(keysAndArgs[2], StandardCharsets.UTF_8)));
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

    static RedisConnection probeConnection(RedisConnection conn) {
        return (RedisConnection) Proxy.newProxyInstance(
                RedisConnection.class.getClassLoader(),
                new Class<?>[] {RedisConnection.class},
                (proxy, method, args) -> {
                    try {
                        if ("eval".equals(method.getName()) || "evalSha".equals(method.getName())) {
                            LuaPopProbe.recordIfPop(args);
                        }
                        Object result = method.invoke(conn, args);
                        if ("scriptingCommands".equals(method.getName()) && result != null) {
                            return probeScripting(result);
                        }
                        return result;
                    } catch (InvocationTargetException ex) {
                        throw ex.getCause();
                    }
                });
    }

    static RedisScriptingCommands probeScripting(Object commands) {
        return (RedisScriptingCommands) Proxy.newProxyInstance(
                RedisScriptingCommands.class.getClassLoader(),
                new Class<?>[] {RedisScriptingCommands.class},
                (proxy, method, args) -> {
                    try {
                        if ("eval".equals(method.getName()) || "evalSha".equals(method.getName())) {
                            LuaPopProbe.recordIfPop(args);
                        }
                        return method.invoke(commands, args);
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
            return (RedisConnectionFactory) Proxy.newProxyInstance(
                    RedisConnectionFactory.class.getClassLoader(),
                    new Class<?>[] {RedisConnectionFactory.class},
                    (proxy, method, args) -> {
                        try {
                            if ("getConnection".equals(method.getName())
                                    && (args == null || args.length == 0)) {
                                return probeConnection(raw.getConnection());
                            }
                            return method.invoke(raw, args);
                        } catch (InvocationTargetException ex) {
                            throw ex.getCause();
                        }
                    });
        }

        @Bean
        OrderCloseService orderCloseService() {
            return new OrderCloseService();
        }
    }
}
