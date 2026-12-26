package io.github.codingox.deferx.scheduler;

import io.github.codingox.deferx.CancelResult;
import io.github.codingox.deferx.RescheduleResult;
import io.github.codingox.deferx.ScheduleResult;
import io.github.codingox.deferx.probe.BaselineDatabaseContainers;
import io.github.codingox.deferx.scheduler.support.Issue8ContainerHarness;
import io.github.codingox.deferx.scheduler.support.Issue8ContainerHarness.OrderTimeoutEvent;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.UUID;
import java.util.function.IntSupplier;

import static io.github.codingox.deferx.scheduler.support.Issue8ContainerHarness.Dialect.POSTGRES;
import static org.assertj.core.api.Assertions.assertThat;

@Tag("container")
@Timeout(240)
class PostgresIssue10RedisIsolationContainerTest {

    private static final String IMAGE =
            "docker.io/library/redis:6.2@sha256:c1198c5ef10fbd0fefe26662bf27eec3fec17dbae77b025e1a45aeb6b9a4f231";
    private static final String PREFIX = "deferx:test:issue10-pg";

    @Test
    void separateApplicationsAndEnvironmentsUseSeparateQueuesAndChannels() throws Exception {
        try (var ordersProd = BaselineDatabaseContainers.newPostgresContainer();
             var billingProd = BaselineDatabaseContainers.newPostgresContainer();
             var ordersStaging = BaselineDatabaseContainers.newPostgresContainer();
             var redis = redis()) {
            ordersProd.start();
            billingProd.start();
            ordersStaging.start();
            redis.start();
            try (var a = Issue8ContainerHarness.startWithRedisIdentity(ordersProd, POSTGRES, redis, "orders", "prod");
                 var b = Issue8ContainerHarness.startWithRedisIdentity(billingProd, POSTGRES, redis, "billing", "prod");
                 var c = Issue8ContainerHarness.startWithRedisIdentity(ordersStaging, POSTGRES, redis, "orders", "staging")) {
                String[] channels = {"deferx:prod:orders:wake", "deferx:prod:billing:wake", "deferx:staging:orders:wake"};
                String actual;
                long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
                do {
                    actual = command(redis, "PUBSUB", "NUMSUB", channels[0], channels[1], channels[2]);
                    if (actual.equals(String.join("\n1\n", channels) + "\n1")) {
                        break;
                    }
                    Thread.sleep(30);
                } while (System.nanoTime() < deadline);
                assertThat(actual).isEqualTo(String.join("\n1\n", channels) + "\n1");

                Instant due = Instant.now().plusSeconds(60);
                var aTask = a.scheduleOrder(801, due, "prod orders");
                var bTask = b.scheduleOrder(802, due, "prod billing");
                var cTask = c.scheduleOrder(803, due, "staging orders");
                assertThat(command(redis, "ZRANGE", "deferx:prod:orders:queue", "0", "-1")).isEqualTo(aTask.toString());
                assertThat(command(redis, "ZRANGE", "deferx:prod:billing:queue", "0", "-1")).isEqualTo(bTask.toString());
                assertThat(command(redis, "ZRANGE", "deferx:staging:orders:queue", "0", "-1")).isEqualTo(cTask.toString());

                awaitCount(a.worker()::redisWakeSignalCount, 1, "A 已收到本组初始发布");
                awaitCount(b.worker()::redisWakeSignalCount, 1, "B 已收到本组初始发布");
                awaitCount(c.worker()::redisWakeSignalCount, 1, "C 已收到本组初始发布");
                int aWakeSignals = a.worker().redisWakeSignalCount();
                int bWakeSignals = b.worker().redisWakeSignalCount();
                int cWakeSignals = c.worker().redisWakeSignalCount();
                assertThat(a.scheduler().reschedule(aTask, Instant.now())).isEqualTo(RescheduleResult.RESCHEDULED);
                awaitSuccess(a, aTask);
                assertThat(a.observedOrders()).containsExactly(801L);
                assertThat(a.worker().redisPopCount()).isEqualTo(1);
                assertThat(a.worker().redisWakeSignalCount()).isGreaterThan(aWakeSignals);
                // 每个连接上的后续标记必须到达；不把收不到消息误当隔离成立。
                assertThat(command(redis, "PUBLISH", channels[1], "barrier")).isEqualTo("1");
                assertThat(command(redis, "PUBLISH", channels[2], "barrier")).isEqualTo("1");
                awaitCount(b.worker()::redisWakeSignalCount, bWakeSignals + 1, "B 已收到本组标记");
                awaitCount(c.worker()::redisWakeSignalCount, cWakeSignals + 1, "C 已收到本组标记");
                assertThat(b.worker().redisWakeSignalCount()).as("B 只可收到自己的标记").isEqualTo(bWakeSignals + 1);
                assertThat(c.worker().redisWakeSignalCount()).as("C 只可收到自己的标记").isEqualTo(cWakeSignals + 1);
                assertThat(b.observedOrders()).isEmpty();
                assertThat(c.observedOrders()).isEmpty();
                assertThat(b.readRawTask(bTask).attempts()).isZero();
                assertThat(c.readRawTask(cTask).attempts()).isZero();
                assertThat(b.redisScore(bTask.toString())).isNotNull();
                assertThat(c.redisScore(cTask.toString())).isNotNull();
            }
        }
    }

    @Test
    void txCommitAloneCanChangeExistingRedisMembers() throws Exception {
        try (var pg = BaselineDatabaseContainers.newPostgresContainer(); var redis = redis()) {
            pg.start();
            redis.start();
            try (var app = Issue8ContainerHarness.startWithRedis(pg, POSTGRES, redis, PREFIX)) {
                Instant first = Instant.now().plusSeconds(60).truncatedTo(ChronoUnit.MILLIS);
                UUID rolledBack = app.transactions().execute(tx -> {
                    var id = app.scheduleOrder(901, first, "rollback create");
                    assertThat(app.redisScore(id.toString())).isNull();
                    tx.setRollbackOnly();
                    return id;
                });
                assertThat(app.scheduler().find(rolledBack)).isEmpty();
                assertThat(app.redisScore(rolledBack.toString())).isNull();

                UUID created = app.transactions().execute(tx -> {
                    var id = app.scheduleOrder(901, first, "commit create");
                    assertThat(app.redisScore(id.toString())).isNull();
                    return id;
                });
                assertThat(app.redisScore(created.toString())).isEqualTo((double) first.toEpochMilli());
                // Use a different retained score as a canary: a duplicate must not refresh the index.
                command(redis, "ZADD", PREFIX + ":queue", "1234", created.toString());
                assertThat(app.scheduler().schedule(new OrderTimeoutEvent(901), first.plusSeconds(3)))
                        .isInstanceOf(ScheduleResult.AlreadyExists.class);
                assertThat(app.redisScore(created.toString())).isEqualTo(1234d);

                Instant later = first.plusSeconds(10);
                app.transactions().executeWithoutResult(tx -> {
                    assertThat(app.scheduler().reschedule(created, later)).isEqualTo(RescheduleResult.RESCHEDULED);
                    assertThat(app.redisScore(created.toString())).isEqualTo(1234d);
                });
                // 外层事务内改期在 Spring 6 连接释放后走有界异步对账，有限轮询验证最终一致收敛
                Double convergedScore = awaitRedisScore(app, created.toString(), (double) later.toEpochMilli(), 3_000L);
                assertThat(convergedScore).isEqualTo((double) later.toEpochMilli());
                app.transactions().executeWithoutResult(tx -> {
                    assertThat(app.scheduler().cancel(created)).isEqualTo(CancelResult.CANCELLED);
                    assertThat(app.redisScore(created.toString())).isEqualTo((double) later.toEpochMilli());
                    tx.setRollbackOnly();
                });
                assertThat(app.redisScore(created.toString())).isEqualTo((double) later.toEpochMilli());
                assertThat(app.scheduler().cancel(created)).isEqualTo(CancelResult.CANCELLED);
                assertThat(app.redisScore(created.toString())).isNull();
            }
        }
    }

    private static Double awaitRedisScore(
            Issue8ContainerHarness app, String member, double expected, long timeoutMs) throws InterruptedException {
        long deadline = System.nanoTime() + java.util.concurrent.TimeUnit.MILLISECONDS.toNanos(timeoutMs);
        Double last = app.redisScore(member);
        while ((last == null || Double.compare(last, expected) != 0) && System.nanoTime() < deadline) {
            Thread.sleep(20L);
            last = app.redisScore(member);
        }
        return last;
    }

    @Test
    void staleCluesCannotGrantExecutionAndLostSignalsAreRecovered() throws Exception {
        try (var pg = BaselineDatabaseContainers.newPostgresContainer(); var redis = redis()) {
            pg.start();
            redis.start();
            try (var app = Issue8ContainerHarness.startWithRedisWorker(pg, POSTGRES, redis, PREFIX, Duration.ofMillis(300))) {
                app.worker().stop();
                Instant due = Instant.now().plusSeconds(4);
                var delayed = app.scheduleOrder(911, due.plusSeconds(60), "to reschedule");
                assertThat(app.scheduler().reschedule(delayed, due)).isEqualTo(RescheduleResult.RESCHEDULED);
                var cancelled = app.scheduleOrder(912, due, "to cancel");
                assertThat(app.scheduler().cancel(cancelled)).isEqualTo(CancelResult.CANCELLED);
                var silentHead = app.scheduleOrder(913, due.plusSeconds(1), "missed publish");
                String queue = PREFIX + ":queue";
                command(redis, "ZADD", queue, "1", delayed.toString(), "1", cancelled.toString());
                command(redis, "ZREM", queue, silentHead.toString());
                app.worker().start();
                awaitCount(app.worker()::redisPopsAtLastIdle, 2, "完成两个陈旧候选的 DB claim 后进入等待");
                assertThat(app.worker().redisPopCount()).as("实际弹出两个陈旧线索").isEqualTo(2);
                assertThat(app.readRawTask(delayed).attempts()).as("旧分值不能授权提前执行").isZero();
                assertThat(app.readRawTask(cancelled).attempts()).isZero();
                assertThat(app.observedOrders()).isEmpty();
                assertThat(app.redisScore(delayed.toString())).as("DB 补偿前此任务没有 Redis 成员").isNull();
                command(redis, "ZADD", queue, Long.toString(due.plusSeconds(1).toEpochMilli()), silentHead.toString());
                // ZADD alone emitted no wake message. A bounded recheck / DB scan must still find both tasks.
                awaitSuccess(app, delayed);
                awaitSuccess(app, silentHead);
                assertThat(app.observedOrders()).containsExactlyInAnyOrder(911L, 913L);
                assertThat(app.readRawTask(cancelled).status()).isEqualTo((short) 3);
                assertThat(app.worker().dbFallbackScanCount()).isPositive();
            }
        }
    }

    private static GenericContainer<?> redis() {
        return new GenericContainer<>(DockerImageName.parse(IMAGE)).withExposedPorts(6379);
    }

    private static String command(GenericContainer<?> redis, String... args) throws Exception {
        String[] command = new String[2 + args.length];
        command[0] = "redis-cli";
        command[1] = "--raw";
        System.arraycopy(args, 0, command, 2, args.length);
        var result = redis.execInContainer(command);
        assertThat(result.getExitCode()).as(result.getStderr()).isZero();
        return result.getStdout().trim();
    }

    private static void awaitSuccess(Issue8ContainerHarness app, UUID task) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(8).toNanos();
        while (app.readRawTask(task).status() != 2 && System.nanoTime() < deadline) {
            Thread.sleep(25);
        }
        var row = app.readRawTask(task);
        assertThat(row.status()).isEqualTo((short) 2);
        assertThat(row.attempts()).isEqualTo(1);
        assertThat(row.finishedAt()).isAfterOrEqualTo(row.executeAt());
    }

    private static void awaitCount(IntSupplier value, int minimum, String description) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(8).toNanos();
        while (value.getAsInt() < minimum && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }
        assertThat(value.getAsInt()).as(description).isGreaterThanOrEqualTo(minimum);
    }
}
