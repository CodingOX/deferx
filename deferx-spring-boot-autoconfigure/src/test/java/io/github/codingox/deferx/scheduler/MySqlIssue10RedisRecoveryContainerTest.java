package io.github.codingox.deferx.scheduler;

import io.github.codingox.deferx.probe.BaselineDatabaseContainers;
import io.github.codingox.deferx.scheduler.support.Issue8ContainerHarness;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.IntSupplier;

import static org.assertj.core.api.Assertions.assertThat;

@Tag("container")
@Timeout(240)
class MySqlIssue10RedisRecoveryContainerTest {

    private static final String PREFIX = "deferx:issue10:test";
    private static final String IMAGE =
            "docker.io/library/redis:6.2@sha256:c1198c5ef10fbd0fefe26662bf27eec3fec17dbae77b025e1a45aeb6b9a4f231";

    @Test
    void earlierRedisHeadWakesWorkerBeforeDbScan() throws Exception {
        try (var mysql = BaselineDatabaseContainers.newMySqlContainer();
             var redis = new GenericContainer<>(DockerImageName.parse(IMAGE)).withExposedPorts(6379)) {
            mysql.start();
            redis.start();
            assertThat(redis.execInContainer("redis-cli", "INFO", "server").getStdout())
                    .contains("redis_version:6.2.");
            try (var producer = Issue8ContainerHarness.startWithRedis(mysql,
                    Issue8ContainerHarness.Dialect.MYSQL, redis, PREFIX);
             var app = producer.startReplicaWithWorker(redis, PREFIX, Duration.ofSeconds(30))) {
                 awaitCount(app.worker()::redisSubscriptionAckCount, 1, "Worker 已订阅频道");
                 Instant lateDue = Instant.ofEpochMilli(System.currentTimeMillis()).plusSeconds(90);
                 var late = producer.scheduleOrder(101, lateDue, "late head");
                 assertThat(producer.redisScore(late.toString())).isEqualTo((double) lateDue.toEpochMilli());
                 awaitHeadWait(app, lateDue.toEpochMilli(), 1);
                assertThat(app.worker().redisPopCount()).isZero();
                var early = producer.scheduleOrder(102, Instant.now().plusSeconds(2), "earlier head");
                assertThat(producer.redisScore(early.toString())).isNotNull();

                long deadline = System.nanoTime() + Duration.ofSeconds(8).toNanos();
                var row = app.readRawTask(early);
                while (row.status() != 2 && System.nanoTime() < deadline) {
                    Thread.sleep(25);
                    row = app.readRawTask(early);
                }
                assertThat(row.status()).as("earlier Redis head must run before the 30s DB scan")
                        .isEqualTo((short) 2);
                assertThat(row.attempts()).isEqualTo(1);
                assertThat(row.finishedAt()).isAfterOrEqualTo(row.executeAt());
                assertThat(app.redisScore(early.toString())).isNull();
                assertThat(app.worker().redisPopCount()).as("真实 Lua 弹出，而不是 DB 兜底").isEqualTo(1);
                assertThat(app.observedOrders()).containsExactly(102L);
                assertThat(producer.observedOrders()).isEmpty();
                assertThat(app.readRawTask(late).attempts()).isZero();
            }
        }
    }

    @Test
    void redisCanBeOfflineAtStartupAndDuringDispatch() throws Exception {
        try (var mysql = BaselineDatabaseContainers.newMySqlContainer(); var redis = redisWithSwitchableEndpoint()) {
            mysql.start();
            redis.start();
            command(redis, "SHUTDOWN", "SAVE");
            try (var app = Issue8ContainerHarness.startWithRedisWorker(mysql,
                    Issue8ContainerHarness.Dialect.MYSQL, redis, 6380, PREFIX, Duration.ofMillis(500))) {
                UUID offline = app.scheduleOrder(201, Instant.now(), "offline at startup");
                assertSucceeded(app, offline, Duration.ofSeconds(7));
                assertThat(app.worker().redisPopCount()).isZero();

                restartRedis(redis);
                awaitSubscriber(redis);
                var future = app.scheduleOrder(202, Instant.now().plusSeconds(5), "runtime disconnect");
                assertThat(app.redisScore(future.toString())).isNotNull();
                command(redis, "SHUTDOWN", "SAVE");
                assertSucceeded(app, future, Duration.ofSeconds(10));
                assertThat(app.worker().redisPopCount()).as("Redis 离线时必须由 DB 发现").isZero();
            }
        }
    }

    @Test
    void unresponsiveRedisDoesNotHoldTheDbWorker() throws Exception {
        try (var mysql = BaselineDatabaseContainers.newMySqlContainer();
             var redis = new GenericContainer<>(DockerImageName.parse(IMAGE)).withExposedPorts(6379)) {
            mysql.start();
            redis.start();
            try (var app = Issue8ContainerHarness.startWithRedisWorker(mysql,
                    Issue8ContainerHarness.Dialect.MYSQL, redis, PREFIX, Duration.ofMillis(200))) {
                var task = app.scheduleOrder(401, Instant.now().plusSeconds(2), "blackhole redis");
                assertThat(app.redisScore(task.toString())).isNotNull();
                var docker = redis.getDockerClient();
                docker.pauseContainerCmd(redis.getContainerId()).exec();
                var publisher = Executors.newSingleThreadExecutor();
                try {
                    assertSucceeded(app, task, Duration.ofSeconds(7));
                    assertThat(app.worker().redisPopCount()).isZero();
                    var result = publisher.submit(() -> app.scheduleOrder(402, Instant.now(), "commit while paused"));
                    UUID published;
                    try {
                        published = result.get(3, TimeUnit.SECONDS);
                    } catch (TimeoutException ex) {
                        throw new AssertionError("schedule must return after DB commit even while Redis is paused", ex);
                    }
                    assertSucceeded(app, published, Duration.ofSeconds(5));
                    assertThat(app.observedOrders()).containsExactly(401L, 402L);
                } finally {
                    docker.unpauseContainerCmd(redis.getContainerId()).exec();
                    publisher.shutdownNow();
                }
            }
        }
    }

    @Test
    void reconnectRechecksHeadWithoutNewPublication() throws Exception {
        try (var mysql = BaselineDatabaseContainers.newMySqlContainer(); var redis = redisWithSwitchableEndpoint()) {
            mysql.start();
            redis.start();
            try (var app = Issue8ContainerHarness.startWithRedisWorker(mysql,
                    Issue8ContainerHarness.Dialect.MYSQL, redis, 6380, PREFIX, Duration.ofSeconds(30))) {
                awaitSubscriber(redis);
                app.worker().stop();
                 Instant due = Instant.ofEpochMilli(System.currentTimeMillis()).plusSeconds(12);
                var task = app.scheduleOrder(301, due, "persisted head");
                command(redis, "ZADD", PREFIX + ":queue", Long.toString(due.plusSeconds(60).toEpochMilli()),
                        task.toString());
                 int acks = app.worker().redisSubscriptionAckCount();
                 app.worker().start();
                 awaitHeadWait(app, due.plusSeconds(60).toEpochMilli(), acks);
                // Change the retained queue head without publishing a wake-up.
                command(redis, "ZADD", PREFIX + ":queue", Long.toString(due.toEpochMilli()), task.toString());
                 int signalsBeforeReconnect = app.worker().redisWakeSignalCount();
                command(redis, "SHUTDOWN", "SAVE");
                restartRedis(redis);
                awaitSubscriber(redis);
                 awaitHeadWait(app, due.toEpochMilli(), acks + 1);
                 assertThat(app.worker().redisWakeSignalCount()).as("恢复期间没有新的频道消息")
                         .isEqualTo(signalsBeforeReconnect);
                 assertSucceeded(app, task, Duration.ofSeconds(15));
                assertThat(app.worker().redisPopCount()).as("恢复后应实际从 Redis 发现队头").isEqualTo(1);
            }
        }
    }

    private static GenericContainer<?> redisWithSwitchableEndpoint() {
        return new GenericContainer<>(DockerImageName.parse(IMAGE)).withExposedPorts(6379, 6380)
                .withCommand("sh", "-c", "redis-server --port 6380 --daemonize yes --dbfilename issue10.rdb"
                        + " && exec redis-server --port 6379")
                .waitingFor(Wait.forListeningPort());
    }

    private static void restartRedis(GenericContainer<?> redis) throws Exception {
        var result = redis.execInContainer("redis-server", "--port", "6380", "--daemonize", "yes",
                "--dbfilename", "issue10.rdb");
        assertThat(result.getExitCode()).as(result.getStderr()).isZero();
    }

    private static String command(GenericContainer<?> redis, String... arguments) throws Exception {
        String[] command = new String[4 + arguments.length];
        command[0] = "redis-cli";
        command[1] = "--raw";
        command[2] = "-p";
        command[3] = "6380";
        System.arraycopy(arguments, 0, command, 4, arguments.length);
        var result = redis.execInContainer(command);
        assertThat(result.getExitCode()).as(result.getStderr()).isZero();
        return result.getStdout().trim();
    }

    private static void awaitSubscriber(GenericContainer<?> redis) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(8).toNanos();
        String expected = PREFIX + ":wake\n1";
        String actual = command(redis, "PUBSUB", "NUMSUB", PREFIX + ":wake");
        while (!expected.equals(actual) && System.nanoTime() < deadline) {
            Thread.sleep(50);
            actual = command(redis, "PUBSUB", "NUMSUB", PREFIX + ":wake");
        }
        assertThat(actual).as("Redis PUBSUB NUMSUB").isEqualTo(expected);
    }

    private static void awaitCount(IntSupplier value, int minimum, String description) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(8).toNanos();
        while (value.getAsInt() < minimum && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }
        assertThat(value.getAsInt()).as(description).isGreaterThanOrEqualTo(minimum);
    }

    private static void awaitHeadWait(Issue8ContainerHarness app, long score, int acks) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(8).toNanos();
        var observed = app.worker().lastRedisHeadWait();
        while ((observed == null || observed.score() != score || observed.subscriptionAcks() < acks)
                && System.nanoTime() < deadline) {
            Thread.sleep(10);
            observed = app.worker().lastRedisHeadWait();
        }
        assertThat(observed).as("Worker 读到指定分值后进入等待（该轮扫描开始时 ACK >= %s）", acks)
                .isNotNull();
        assertThat(observed.score()).isEqualTo(score);
        assertThat(observed.subscriptionAcks()).isGreaterThanOrEqualTo(acks);
    }

    private static void assertSucceeded(Issue8ContainerHarness app, UUID task, Duration timeout) throws Exception {
        long deadline = System.nanoTime() + timeout.toNanos();
        var row = app.readRawTask(task);
        while (row.status() != 2 && System.nanoTime() < deadline) {
            Thread.sleep(25);
            row = app.readRawTask(task);
        }
        assertThat(row.status()).as("task must execute without waiting for Redis availability").isEqualTo((short) 2);
        assertThat(row.attempts()).isEqualTo(1);
        assertThat(row.finishedAt()).isAfterOrEqualTo(row.executeAt());
    }
}
