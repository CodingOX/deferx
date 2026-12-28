package io.github.codingox.deferx.scheduler;

import io.github.codingox.deferx.DeferXKey;
import io.github.codingox.deferx.DeferXListener;
import io.github.codingox.deferx.DeferXScheduler;
import io.github.codingox.deferx.DeferXType;
import io.github.codingox.deferx.ScheduleResult;
import io.github.codingox.deferx.internal.redis.DeferXRedisWakeSubscription;
import io.github.codingox.deferx.internal.redis.DeferXWakeSubscription;
import io.github.codingox.deferx.internal.redis.RedissonDeferXWakeSubscription;
import io.github.codingox.deferx.internal.worker.DeferXWorker;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.DiscoverySource;
import io.github.codingox.deferx.probe.AuthoritativeDdlLoader;
import io.github.codingox.deferx.probe.BaselineDatabaseContainers;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.redisson.Redisson;
import org.redisson.api.RedissonClient;
import org.redisson.config.Config;
import org.redisson.spring.data.connection.RedissonConnectionFactory;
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
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.annotation.EnableTransactionManagement;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.JdbcDatabaseContainer;
import org.testcontainers.utility.DockerImageName;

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
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.BooleanSupplier;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * RedissonConnectionFactory 唯一工厂约束下的全链路 L2 验收测试基类：
 * 覆盖自动装配原生 RTopic、更早任务低延迟唤醒（REDIS_WAKE_OR_RECHECK），
 * 以及 Redis docker pause 期间 DB_FALLBACK 零丢任务与 unpause 后 onSubscribe 恢复加速路径。
 */
@Tag("container")
@Timeout(240)
abstract class AbstractRedissonEndToEndContainerTest {

    protected static final String REDIS_IMAGE =
            "docker.io/library/redis:6.2@sha256:c1198c5ef10fbd0fefe26662bf27eec3fec17dbae77b025e1a45aeb6b9a4f231";

    private static DataSource activeDataSource;
    private static String activeRedisAddress;

    private ConfigurableApplicationContext activeContext;

    protected abstract JdbcDatabaseContainer<?> databaseContainer();

    protected abstract GenericContainer<?> redisContainer();

    protected abstract boolean isMySql();

    protected abstract String dbLabel();

    protected static GenericContainer<?> newRedis62Container() {
        return new GenericContainer<>(DockerImageName.parse(REDIS_IMAGE)).withExposedPorts(6379);
    }

    @AfterEach
    void tearDownApp() throws SQLException {
        if (activeContext != null) {
            activeContext.close();
            activeContext = null;
        }
        activeDataSource = null;
        activeRedisAddress = null;
        try (Connection conn = openIndependentConnection(); Statement stmt = conn.createStatement()) {
            stmt.execute("TRUNCATE TABLE deferx_task");
        }
    }

    @Test
    void earlierTaskWakesIdleWorkerViaNativeRTopicBeforeLongDbScanInterval() throws Exception {
        String prefix = "deferx:redisson-wake:" + dbLabel() + ":" + UUID.randomUUID();
        startRedissonApp(prefix, Duration.ofSeconds(30));

        // 1. 验证容器内唯一 RedisConnectionFactory 为 RedissonConnectionFactory 且自动装配原生 RTopic 订阅
        assertThat(activeContext.getBeansOfType(RedisConnectionFactory.class).values())
                .hasSize(1)
                .allSatisfy(factory -> assertThat(factory).isInstanceOf(RedissonConnectionFactory.class));
        assertThat(activeContext.getBean(DeferXWakeSubscription.class))
                .isInstanceOf(RedissonDeferXWakeSubscription.class);
        assertThat(activeContext.getBeansOfType(DeferXRedisWakeSubscription.class)).isEmpty();

        DeferXScheduler scheduler = activeContext.getBean(DeferXScheduler.class);
        DeferXWorker worker = activeContext.getBean(DeferXWorker.class);
        RedissonListeners listeners = activeContext.getBean(RedissonListeners.class);

        awaitCondition(() -> worker.redisSubscriptionAckCount() >= 1, Duration.ofSeconds(8),
                "等待 Redisson 原生 RTopic 首次订阅确认");

        // 2. 先安排远期任务，让 Worker 观测到非空队头并进入长等待（30s scan-interval）
        Instant lateDue = Instant.ofEpochMilli(System.currentTimeMillis()).plusSeconds(90);
        UUID lateId = schedule(scheduler, 1001L, lateDue);
        awaitCondition(() -> {
            var wait = worker.lastRedisHeadWait();
            return wait != null && wait.score() == lateDue.toEpochMilli();
        }, Duration.ofSeconds(8), "等待 Worker 记录远期队头并进入空闲等待");

        int wakeBefore = worker.redisWakeSignalCount();
        long wakeOrRecheckBefore = worker.observabilitySnapshot()
                .discoveryCounts()
                .getOrDefault(DiscoverySource.REDIS_WAKE_OR_RECHECK, 0L);

        // 3. 插入更早到期任务，验证 Lua PUBLISH -> 原生 RTopic 立即唤醒并在远短于 30s 内完成执行
        UUID earlyId = schedule(scheduler, 1002L, Instant.now().plusMillis(800));
        awaitCondition(() -> readStatus(earlyId) == 2, Duration.ofSeconds(8),
                "更早任务应通过原生 RTopic 唤醒并在 30s DB 扫描之前完成");

        assertThat(worker.redisWakeSignalCount())
                .as("更早任务入队必须触发原生 RTopic 唤醒信号")
                .isGreaterThan(wakeBefore);
        assertThat(worker.redisPopCount())
                .as("必须由 Redis Lua 弹出而非退化为 DB 兜底")
                .isGreaterThanOrEqualTo(1);
        assertThat(worker.observabilitySnapshot().discoveryCounts()
                .getOrDefault(DiscoverySource.REDIS_WAKE_OR_RECHECK, 0L))
                .as("观测快照必须记录 REDIS_WAKE_OR_RECHECK 发现来源")
                .isGreaterThan(wakeOrRecheckBefore);
        assertThat(listeners.received).containsExactly(1002L);
        assertThat(readStatus(lateId)).isEqualTo((short) 0);
    }

    @Test
    void pauseFallsBackToDbWithZeroLossAndUnpauseRestoresOnSubscribeAndRedisWake() throws Exception {
        String prefix = "deferx:redisson-fault:" + dbLabel() + ":" + UUID.randomUUID();
        // 省略 scan-interval：Redis 正常时默认 10s，离线/暂停自动切至 1s offlineScanInterval
        startRedissonApp(prefix, null);

        DeferXScheduler scheduler = activeContext.getBean(DeferXScheduler.class);
        DeferXWorker worker = activeContext.getBean(DeferXWorker.class);
        RedissonListeners listeners = activeContext.getBean(RedissonListeners.class);

        awaitCondition(() -> worker.redisSubscriptionAckCount() >= 1, Duration.ofSeconds(8),
                "等待 Redisson 原生 RTopic 首次订阅确认");

        int acksBeforePause = worker.redisSubscriptionAckCount();
        long fallbackBeforePause = worker.observabilitySnapshot()
                .discoveryCounts()
                .getOrDefault(DiscoverySource.DB_FALLBACK, 0L);

        var docker = redisContainer().getDockerClient();
        var publisher = Executors.newSingleThreadExecutor();
        boolean paused = false;
        try {
            // 1. 暂停 Redis 容器，模拟网络黑洞 / 节点假死
            docker.pauseContainerCmd(redisContainer().getContainerId()).exec();
            paused = true;

            // 在暂停期间提交任务：必须在 DB 提交后及时返回，不得被黑洞 Redis 永久卡住
            UUID pausedTaskId;
            try {
                pausedTaskId = publisher.submit(() -> schedule(scheduler, 2001L, Instant.now()))
                        .get(4, TimeUnit.SECONDS);
            } catch (TimeoutException ex) {
                throw new AssertionError("Redis pause 期间 schedule 提交 DB 后必须按预算返回", ex);
            }

            // 暂停期间由 DB_FALLBACK 拾回执行，零丢任务
            awaitCondition(() -> readStatus(pausedTaskId) == 2, Duration.ofSeconds(12),
                    "Redis pause 期间任务必须由 DB_FALLBACK 兜底完成");
            assertThat(worker.observabilitySnapshot().discoveryCounts()
                    .getOrDefault(DiscoverySource.DB_FALLBACK, 0L))
                    .as("Redis pause 期间必须观测到 DB_FALLBACK 发现")
                    .isGreaterThan(fallbackBeforePause);
            assertThat(listeners.received).contains(2001L);

            // 确保暂停持续超过 pingConnectionInterval(1s) + timeout(1s)，迫使 Redisson 感知 Pub/Sub 断链
            Thread.sleep(2_600);

            // 2. 解除暂停，等待 Redisson 自动重连并通过 StatusListener.onSubscribe 回调恢复订阅确认
            docker.unpauseContainerCmd(redisContainer().getContainerId()).exec();
            paused = false;

            awaitCondition(() -> worker.redisSubscriptionAckCount() > acksBeforePause, Duration.ofSeconds(15),
                    "Redis unpause 后 Redisson StatusListener.onSubscribe 必须触发重连确认");

            // 3. 恢复后放一个远期任务建立队头等待，再放更早任务，验证 REDIS_WAKE_OR_RECHECK 加速路径已恢复
            Instant lateDue = Instant.ofEpochMilli(System.currentTimeMillis()).plusSeconds(90);
            schedule(scheduler, 2002L, lateDue);
            awaitCondition(() -> {
                var wait = worker.lastRedisHeadWait();
                return wait != null && wait.score() == lateDue.toEpochMilli();
            }, Duration.ofSeconds(10), "unpause 后 Worker 应重新观测到 Redis 队头");

            int popsBeforeRecoveredWake = worker.redisPopCount();
            int wakeSignalsBeforeRecovered = worker.redisWakeSignalCount();
            long wakeOrRecheckBeforeRecovered = worker.observabilitySnapshot()
                    .discoveryCounts()
                    .getOrDefault(DiscoverySource.REDIS_WAKE_OR_RECHECK, 0L);

            UUID recoveredTaskId = schedule(scheduler, 2003L, Instant.now().plusMillis(500));
            awaitCondition(() -> readStatus(recoveredTaskId) == 2, Duration.ofSeconds(5),
                    "unpause 后更早任务应通过恢复的原生 RTopic 加速路径在远短于 10s 内完成");

            assertThat(worker.redisWakeSignalCount()).isGreaterThan(wakeSignalsBeforeRecovered);
            assertThat(worker.redisPopCount()).isGreaterThan(popsBeforeRecoveredWake);
            assertThat(worker.observabilitySnapshot().discoveryCounts()
                    .getOrDefault(DiscoverySource.REDIS_WAKE_OR_RECHECK, 0L))
                    .isGreaterThan(wakeOrRecheckBeforeRecovered);
            assertThat(listeners.received).contains(2001L, 2003L);
        } finally {
            if (paused) {
                docker.unpauseContainerCmd(redisContainer().getContainerId()).exec();
            }
            publisher.shutdownNow();
        }
    }

    protected static void initializeSchema(JdbcDatabaseContainer<?> container, boolean mysql) throws SQLException {
        DriverManagerDataSource ds = new DriverManagerDataSource(
                container.getJdbcUrl(), container.getUsername(), container.getPassword());
        ds.setDriverClassName(container.getDriverClassName());
        try (Connection conn = ds.getConnection()) {
            String versionSql = mysql ? "SELECT VERSION()" : "SELECT version()";
            String label = mysql ? "MySQL-Redisson" : "Postgres-Redisson";
            String ddlRelative = mysql
                    ? AuthoritativeDdlLoader.MYSQL_DDL_RELATIVE_PATH
                    : AuthoritativeDdlLoader.POSTGRES_DDL_RELATIVE_PATH;
            var snap = BaselineDatabaseContainers.inspect(container, conn, versionSql);
            System.out.println(snap.formatForLog(label, ddlRelative));
            AuthoritativeDdlLoader.execute(
                    conn,
                    mysql
                            ? AuthoritativeDdlLoader.resolveMySqlDdlPath()
                            : AuthoritativeDdlLoader.resolvePostgresDdlPath()
            );
        }
    }

    private void startRedissonApp(String prefix, Duration scanInterval) {
        DriverManagerDataSource ds = new DriverManagerDataSource(
                databaseContainer().getJdbcUrl(),
                databaseContainer().getUsername(),
                databaseContainer().getPassword());
        ds.setDriverClassName(databaseContainer().getDriverClassName());
        activeDataSource = ds;
        activeRedisAddress = "redis://" + redisContainer().getHost() + ":" + redisContainer().getMappedPort(6379);

        SpringApplication app = new SpringApplication(RedissonOnlyApp.class);
        app.setWebApplicationType(WebApplicationType.NONE);
        List<String> args = scanInterval == null
                ? List.of(
                        "--deferx.redis.enabled=true",
                        "--deferx.redis.prefix=" + prefix,
                        "--deferx.worker.enabled=true",
                        "--deferx.cleanup.enabled=false")
                : List.of(
                        "--deferx.redis.enabled=true",
                        "--deferx.redis.prefix=" + prefix,
                        "--deferx.worker.enabled=true",
                        "--deferx.worker.scan-interval=" + scanInterval,
                        "--deferx.cleanup.enabled=false");
        activeContext = app.run(args.toArray(String[]::new));
    }

    private UUID schedule(DeferXScheduler scheduler, long orderId, Instant executeAt) {
        ScheduleResult result = scheduler.schedule(new RedissonOrderEvent(orderId), executeAt, "redisson-e2e");
        assertThat(result).isInstanceOf(ScheduleResult.Created.class);
        return ((ScheduleResult.Created) result).taskId();
    }

    private short readStatus(UUID taskId) {
        try (Connection conn = openIndependentConnection()) {
            String sql = isMySql()
                    ? "SELECT `status` FROM deferx_task WHERE id = ?"
                    : "SELECT status FROM deferx_task WHERE id = ?";
            try (PreparedStatement ps = conn.prepareStatement(sql)) {
                if (isMySql()) {
                    ByteBuffer buf = ByteBuffer.allocate(16);
                    buf.putLong(taskId.getMostSignificantBits());
                    buf.putLong(taskId.getLeastSignificantBits());
                    ps.setBytes(1, buf.array());
                } else {
                    ps.setObject(1, taskId);
                }
                try (ResultSet rs = ps.executeQuery()) {
                    assertThat(rs.next()).as("任务行应存在: %s", taskId).isTrue();
                    return rs.getShort(1);
                }
            }
        } catch (SQLException ex) {
            throw new IllegalStateException("查询任务状态失败", ex);
        }
    }

    private Connection openIndependentConnection() throws SQLException {
        return DriverManager.getConnection(
                databaseContainer().getJdbcUrl(),
                databaseContainer().getUsername(),
                databaseContainer().getPassword());
    }

    private static void awaitCondition(BooleanSupplier condition, Duration timeout, String description)
            throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (!condition.getAsBoolean() && System.nanoTime() < deadline) {
            Thread.sleep(25);
        }
        assertThat(condition.getAsBoolean()).as(description).isTrue();
    }

    @DeferXType("REDISSON_E2E_ORDER_TIMEOUT")
    public record RedissonOrderEvent(@DeferXKey long orderId) {
    }

    public static class RedissonListeners {
        private final ConcurrentLinkedQueue<Long> received = new ConcurrentLinkedQueue<>();

        @DeferXListener
        public void onTimeout(RedissonOrderEvent event) {
            received.add(event.orderId());
        }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableTransactionManagement
    @EnableAutoConfiguration(exclude = {
            DataSourceAutoConfiguration.class,
            DataSourceTransactionManagerAutoConfiguration.class,
            JdbcTemplateAutoConfiguration.class,
            RedisAutoConfiguration.class,
            RedisRepositoriesAutoConfiguration.class,
            SqlInitializationAutoConfiguration.class
    })
    static class RedissonOnlyApp {

        @Bean
        DataSource dataSource() {
            return activeDataSource;
        }

        @Bean
        PlatformTransactionManager transactionManager(DataSource dataSource) {
            return new DataSourceTransactionManager(dataSource);
        }

        @Bean(destroyMethod = "shutdown")
        RedissonClient redissonClient() {
            Config config = new Config();
            config.useSingleServer()
                    .setAddress(activeRedisAddress)
                    .setConnectionMinimumIdleSize(1)
                    .setConnectionPoolSize(8)
                    .setSubscriptionConnectionMinimumIdleSize(1)
                    .setSubscriptionConnectionPoolSize(4)
                    .setConnectTimeout(1000)
                    .setTimeout(1000)
                    .setRetryAttempts(1)
                    .setRetryInterval(200)
                    .setPingConnectionInterval(1000);
            return Redisson.create(config);
        }

        @Bean
        RedisConnectionFactory redisConnectionFactory(RedissonClient redissonClient) {
            return new RedissonConnectionFactory(redissonClient);
        }

        @Bean
        RedissonListeners redissonListeners() {
            return new RedissonListeners();
        }
    }
}
