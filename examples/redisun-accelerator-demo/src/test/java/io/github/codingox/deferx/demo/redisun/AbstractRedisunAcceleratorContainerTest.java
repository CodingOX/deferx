package io.github.codingox.deferx.demo.redisun;

import io.github.codingox.deferx.DeferXScheduler;
import io.github.codingox.deferx.ScheduleResult;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.TestMethodOrder;
import org.junit.jupiter.api.Timeout;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.WebApplicationType;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.core.io.FileSystemResource;
import org.springframework.core.io.support.EncodedResource;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.jdbc.datasource.init.ScriptUtils;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.JdbcDatabaseContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.utility.DockerImageName;

import java.net.ServerSocket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import java.util.function.BooleanSupplier;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * redisun Tier 1 容器场景：到期唤醒、启动离线兜底、运行中暂停兜底、CLIENT KILL 后恢复加速。
 *
 * @author CodingOX
 * @since 2026-12-29
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
abstract class AbstractRedisunAcceleratorContainerTest {

    private static final String REPO_ROOT_PROPERTY = "deferx.repo.root";
    static final String REDIS_IMAGE =
            "docker.io/library/redis:6.2@sha256:c1198c5ef10fbd0fefe26662bf27eec3fec17dbae77b025e1a45aeb6b9a4f231";

    protected abstract JdbcDatabaseContainer<?> database();

    protected abstract String label();

    protected abstract String ddlRelativePath();

    protected GenericContainer<?> redis;
    protected Network network;

    @org.junit.jupiter.api.BeforeAll
    @Timeout(240)
    void startRedis() {
        network = Network.newNetwork();
        redis = new GenericContainer<>(DockerImageName.parse(REDIS_IMAGE))
                .withExposedPorts(6379)
                .withNetwork(network)
                .withNetworkAliases("redis")
                .withStartupTimeout(Duration.ofSeconds(60));
        redis.start();
    }

    @org.junit.jupiter.api.AfterAll
    void stopRedis() {
        if (redis != null) {
            redis.stop();
        }
        if (network != null) {
            network.close();
        }
    }

    @Test
    @Order(1)
    @Timeout(90)
    void dueNowCompletesViaRedisWakeFasterThanScan() throws Exception {
        try (ConfigurableApplicationContext ctx = startApp(
                redisAddress(),
                "--deferx.worker.scan-interval=10s")) {
            awaitWakeSubscription();
            DeferXScheduler scheduler = ctx.getBean(DeferXScheduler.class);
            WakeListener listener = ctx.getBean(WakeListener.class);
            listener.reset();
            String key = "wake-" + UUID.randomUUID();
            Instant started = Instant.now();
            ScheduleResult created = scheduler.schedule(new WakeEvent(key), Duration.ZERO);
            assertThat(created).isInstanceOf(ScheduleResult.Created.class);
            UUID taskId = ((ScheduleResult.Created) created).taskId();
            try {
                awaitUntil(() -> taskStatus(taskId) == 2, 8_000, "等待 Redis 唤醒路径完成");
            } catch (AssertionError error) {
                dumpWakeDiagnostics(taskId);
                throw error;
            }
            Duration elapsed = Duration.between(started, Instant.now());
            assertThat(elapsed.toMillis())
                    .as("scan-interval=10s 时若走 DB 扫描不会在 8s 内完成")
                    .isLessThan(8_000);
            assertThat(listener.invocationsFor(key)).isNotEmpty();
            System.out.printf("[%s 场景1] Redis 唤醒到期执行 通过 elapsed=%dms taskId=%s%n",
                    label(), elapsed.toMillis(), taskId);
        }
    }

    @Test
    @Order(2)
    @Timeout(90)
    void redisOfflineAtStartupStillExecutesViaDb() throws Exception {
        int closedPort = freePort();
        try (ConfigurableApplicationContext ctx = startApp(
                "redis://127.0.0.1:" + closedPort,
                "--deferx.worker.scan-interval=150ms")) {
            DeferXScheduler scheduler = ctx.getBean(DeferXScheduler.class);
            WakeListener listener = ctx.getBean(WakeListener.class);
            listener.reset();
            String key = "offline-" + UUID.randomUUID();
            ScheduleResult created = scheduler.schedule(new WakeEvent(key), Duration.ofMillis(50));
            UUID taskId = ((ScheduleResult.Created) created).taskId();
            awaitUntil(() -> taskStatus(taskId) == 2, 15_000, "等待启动离线 DB 兜底完成");
            assertThat(listener.invocationsFor(key)).isNotEmpty();
            System.out.printf("[%s 场景2] 启动时 Redis 离线 DB 兜底 通过 taskId=%s%n", label(), taskId);
        }
    }

    @Test
    @Order(3)
    @Timeout(90)
    void redisPausedMidFlightStillExecutesViaDb() throws Exception {
        try (ConfigurableApplicationContext ctx = startApp(
                redisAddress(),
                "--deferx.worker.scan-interval=150ms")) {
            DeferXScheduler scheduler = ctx.getBean(DeferXScheduler.class);
            WakeListener listener = ctx.getBean(WakeListener.class);
            listener.reset();
            String key = "pause-" + UUID.randomUUID();
            ScheduleResult created = scheduler.schedule(new WakeEvent(key), Duration.ofSeconds(2));
            UUID taskId = ((ScheduleResult.Created) created).taskId();
            redis.getDockerClient().pauseContainerCmd(redis.getContainerId()).exec();
            try {
                awaitUntil(() -> taskStatus(taskId) == 2, 20_000, "等待 Redis 暂停后 DB 兜底完成");
                assertThat(listener.invocationsFor(key)).isNotEmpty();
                System.out.printf("[%s 场景3] Redis 运行中暂停 DB 兜底 通过 taskId=%s%n", label(), taskId);
            } finally {
                redis.getDockerClient().unpauseContainerCmd(redis.getContainerId()).exec();
            }
        }
    }

    @Test
    @Order(4)
    @Timeout(90)
    void redisClientKillRestoresWakeFasterThanScan() throws Exception {
        try (ConfigurableApplicationContext ctx = startApp(
                redisAddress(),
                "--deferx.worker.scan-interval=10s")) {
            awaitWakeSubscription();
            killPubsubClients();
            awaitNoWakeSubscription();
            awaitWakeSubscription();
            DeferXScheduler scheduler = ctx.getBean(DeferXScheduler.class);
            WakeListener listener = ctx.getBean(WakeListener.class);
            listener.reset();
            String key = "kill-" + UUID.randomUUID();
            Instant started = Instant.now();
            ScheduleResult created = scheduler.schedule(new WakeEvent(key), Duration.ZERO);
            assertThat(created).isInstanceOf(ScheduleResult.Created.class);
            UUID taskId = ((ScheduleResult.Created) created).taskId();
            try {
                awaitUntil(() -> taskStatus(taskId) == 2, 8_000, "等待 CLIENT KILL 后 Redis 唤醒路径完成");
            } catch (AssertionError error) {
                dumpWakeDiagnostics(taskId);
                throw error;
            }
            Duration elapsed = Duration.between(started, Instant.now());
            assertThat(elapsed.toMillis())
                    .as("scan-interval=10s 时若 Redis 加速未恢复，不会在 8s 内完成")
                    .isLessThan(8_000);
            assertThat(listener.invocationsFor(key)).isNotEmpty();
            System.out.printf("[%s 场景4] CLIENT KILL TYPE pubsub 后恢复加速 通过 elapsed=%dms taskId=%s%n",
                    label(), elapsed.toMillis(), taskId);
        }
    }

    @Test
    @Order(5)
    @Timeout(90)
    void futureMemberStaysInRedisIndex() throws Exception {
        try (ConfigurableApplicationContext ctx = startApp(
                redisAddress(),
                "--deferx.worker.scan-interval=10s")) {
            awaitWakeSubscription();
            DeferXScheduler scheduler = ctx.getBean(DeferXScheduler.class);
            String key = "future-" + UUID.randomUUID();
            ScheduleResult created = scheduler.schedule(new WakeEvent(key), Duration.ofSeconds(30));
            UUID taskId = ((ScheduleResult.Created) created).taskId();
            Instant started = Instant.now();
            awaitUntil(() -> Duration.between(started, Instant.now()).toMillis() >= 1_500
                            && zsetContains(taskId)
                            && taskStatus(taskId) == 0,
                    4_000,
                    "等待未到期成员仍留在 ZSET 且任务仍为 PENDING");
            System.out.printf("[%s 场景5] 未到期成员未被 popDue 剥出索引 通过 taskId=%s%n",
                    label(), taskId);
            scheduler.cancel(taskId);
        }
    }

    private ConfigurableApplicationContext startApp(String redisAddress, String... extra) {
        SpringApplication app = new SpringApplication(RedisunAcceleratorDemoApplication.class);
        app.setWebApplicationType(WebApplicationType.NONE);
        JdbcDatabaseContainer<?> db = database();
        java.util.ArrayList<String> args = new java.util.ArrayList<>();
        args.add("--spring.datasource.url=" + db.getJdbcUrl());
        args.add("--spring.datasource.username=" + db.getUsername());
        args.add("--spring.datasource.password=" + db.getPassword());
        args.add("--spring.datasource.driver-class-name=" + db.getDriverClassName());
        args.add("--demo.redis.address=" + redisAddress);
        args.add("--deferx.redis.enabled=true");
        args.add("--deferx.redis.prefix=deferx:test:redisun-demo");
        args.add("--deferx.worker.enabled=true");
        args.add("--deferx.worker.concurrency=2");
        args.add("--deferx.worker.recovery-interval=250ms");
        args.add("--deferx.worker.shutdown-timeout=5s");
        args.add("--deferx.execution.lease-duration=10s");
        args.add("--deferx.execution.renew-interval=2s");
        args.add("--deferx.execution.max-duration=30s");
        args.add("--deferx.cleanup.enabled=false");
        args.addAll(java.util.List.of(extra));
        return app.run(args.toArray(String[]::new));
    }

    private String redisAddress() {
        return "redis://" + redis.getHost() + ":" + redis.getMappedPort(6379);
    }

    private boolean zsetContains(UUID taskId) {
        try {
            org.testcontainers.containers.Container.ExecResult result =
                    redis.execInContainer("redis-cli", "ZRANGE", "deferx:test:redisun-demo:queue", "0", "-1");
            String stdout = result.getStdout() == null ? "" : result.getStdout();
            return result.getExitCode() == 0 && stdout.contains(taskId.toString());
        } catch (Exception ex) {
            return false;
        }
    }

    private void dumpWakeDiagnostics(UUID taskId) {
        String queue = "deferx:test:redisun-demo:queue";
        String channel = "deferx:test:redisun-demo:wake";
        System.out.printf("[%s 诊断] status=%s zrange=%s numsub=%s%n",
                label(), taskStatus(taskId), redisCli("ZRANGE", queue, "0", "-1", "WITHSCORES"),
                redisCli("PUBSUB", "NUMSUB", channel));
    }

    private String redisCli(String... args) {
        try {
            java.util.ArrayList<String> cmd = new java.util.ArrayList<>();
            cmd.add("redis-cli");
            cmd.addAll(java.util.List.of(args));
            org.testcontainers.containers.Container.ExecResult result =
                    redis.execInContainer(cmd.toArray(String[]::new));
            return "exit=" + result.getExitCode() + " stdout=" + String.valueOf(result.getStdout()).trim();
        } catch (Exception ex) {
            return "exec-failed:" + ex.getMessage();
        }
    }

    private void killPubsubClients() {
        try {
            org.testcontainers.containers.Container.ExecResult result =
                    redis.execInContainer("redis-cli", "CLIENT", "KILL", "TYPE", "pubsub");
            if (result.getExitCode() != 0) {
                throw new IllegalStateException("CLIENT KILL TYPE pubsub 失败: "
                        + String.valueOf(result.getStderr()).trim());
            }
        } catch (RuntimeException ex) {
            throw ex;
        } catch (Exception ex) {
            throw new IllegalStateException("CLIENT KILL TYPE pubsub 失败", ex);
        }
    }

    private void awaitNoWakeSubscription() throws Exception {
        String channel = "deferx:test:redisun-demo:wake";
        awaitUntil(() -> numsub(channel) == 0, 10_000, "等待 Redis 唤醒订阅断开");
    }

    private void awaitWakeSubscription() throws Exception {
        String channel = "deferx:test:redisun-demo:wake";
        awaitUntil(() -> numsub(channel) > 0, 10_000, "等待 Redis 唤醒订阅就绪");
    }

    private int numsub(String channel) {
        try {
            org.testcontainers.containers.Container.ExecResult result =
                    redis.execInContainer("redis-cli", "PUBSUB", "NUMSUB", channel);
            if (result.getExitCode() != 0) {
                return -1;
            }
            String stdout = result.getStdout() == null ? "" : result.getStdout().trim();
            String[] lines = stdout.split("\\R");
            if (lines.length == 0) {
                return -1;
            }
            return Integer.parseInt(lines[lines.length - 1].trim());
        } catch (Exception ex) {
            return -1;
        }
    }

    protected void initSchema() {
        DriverManagerDataSource ds = dataSource();
        try (Connection conn = ds.getConnection()) {
            EncodedResource ddl = new EncodedResource(
                    new FileSystemResource(resolveDdlPath()), StandardCharsets.UTF_8);
            ScriptUtils.executeSqlScript(conn, ddl);
        } catch (SQLException ex) {
            throw new IllegalStateException("加载权威 DDL 失败", ex);
        }
    }

    private Path resolveDdlPath() {
        String configuredRoot = System.getProperty(REPO_ROOT_PROPERTY);
        if (configuredRoot != null && !configuredRoot.isBlank()) {
            Path candidate = Path.of(configuredRoot).toAbsolutePath().normalize().resolve(ddlRelativePath());
            if (Files.isRegularFile(candidate)) {
                return candidate;
            }
        }
        Path current = Path.of("").toAbsolutePath().normalize();
        while (current != null) {
            Path candidate = current.resolve(ddlRelativePath());
            if (Files.isRegularFile(candidate)) {
                return candidate;
            }
            current = current.getParent();
        }
        throw new IllegalStateException("未找到权威 DDL: " + ddlRelativePath());
    }

    private DriverManagerDataSource dataSource() {
        JdbcDatabaseContainer<?> db = database();
        DriverManagerDataSource ds = new DriverManagerDataSource(db.getJdbcUrl(), db.getUsername(), db.getPassword());
        ds.setDriverClassName(db.getDriverClassName());
        return ds;
    }

    private short taskStatus(UUID taskId) {
        try (Connection conn = dataSource().getConnection();
             PreparedStatement ps = conn.prepareStatement(
                     "SELECT status FROM deferx_task WHERE id = ?")) {
            if (isMySql()) {
                ps.setBytes(1, uuidToBytes(taskId));
            } else {
                ps.setObject(1, taskId);
            }
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return -1;
                }
                return rs.getShort(1);
            }
        } catch (SQLException ex) {
            return -1;
        }
    }

    private boolean isMySql() {
        return database().getJdbcUrl().startsWith("jdbc:mysql:");
    }

    private static byte[] uuidToBytes(UUID uuid) {
        ByteBuffer buffer = ByteBuffer.allocate(16);
        buffer.putLong(uuid.getMostSignificantBits());
        buffer.putLong(uuid.getLeastSignificantBits());
        return buffer.array();
    }

    private static void waitQuietly(long timeoutMs) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            Thread.sleep(50L);
        }
    }

    private static void awaitUntil(BooleanSupplier condition, long timeoutMs, String message)
            throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(50L);
        }
        throw new AssertionError(message + " 超时 " + timeoutMs + "ms");
    }

    private static int freePort() {
        try (ServerSocket socket = new ServerSocket(0)) {
            socket.setReuseAddress(true);
            return socket.getLocalPort();
        } catch (Exception ex) {
            throw new IllegalStateException("无法分配空闲端口", ex);
        }
    }
}
