package io.github.codingox.deferx.scheduler;

import io.github.codingox.deferx.DeferXKey;
import io.github.codingox.deferx.DeferXListener;
import io.github.codingox.deferx.DeferXScheduler;
import io.github.codingox.deferx.DeferXType;
import io.github.codingox.deferx.NonRetryableDeferXException;
import io.github.codingox.deferx.ScheduleResult;
import io.github.codingox.deferx.internal.worker.DeferXWorker;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.DiscoveryEvent;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.DiscoverySource;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.WorkerDiagnosticObserver;
import io.github.codingox.deferx.probe.DualReplicaTestHarness;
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
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.annotation.EnableTransactionManagement;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.DefaultTransactionStatus;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * W-02 过期恢复、C2 普通失败重试/最终失败与 C1 事件兼容发布在 Redis 6.2 加速路径下的双库容器抽象测试基类。
 *
 * <p>显式设置超长 {@code scan-interval=20s} 作为反证防线，并逐条核验命中目标 {@code taskId} 的
 * {@link DiscoveryEvent} 来源均为 Redis 加速路径（{@code REDIS_WAKE_OR_RECHECK} / {@code REDIS_HEAD_DUE}），
 * 严禁由 {@code DB_FALLBACK} 蒙混过关。</p>
 *
 * @author CodingOX
 * @since 2026-12-28
 */
@Tag("container")
@Timeout(90)
abstract class AbstractRedisPathW02C2C1ContainerTest {

    protected static final String REDIS_62_IMAGE =
            "docker.io/library/redis:6.2@sha256:c1198c5ef10fbd0fefe26662bf27eec3fec17dbae77b025e1a45aeb6b9a4f231";
    protected static final String REDIS_PREFIX = "deferx:test:redis-path-w02-c2-c1";
    protected static final String REDIS_QUEUE_KEY = REDIS_PREFIX + ":queue";

    protected static final short STATUS_PENDING = 0;
    protected static final short STATUS_PROCESSING = 1;
    protected static final short STATUS_SUCCESS = 2;
    protected static final short STATUS_FAILED = 4;

    private static final Duration POLL_TICK = Duration.ofMillis(40);
    private static final Duration READY_WAIT = Duration.ofSeconds(10);
    /** 远小于 20s 的 scan-interval，证明重试/恢复再领均走 Redis 加速而非等周期 DB 兜底。 */
    private static final Duration FAST_REDIS_WAIT = Duration.ofSeconds(8);

    private static final Object BOOTSTRAP_LOCK = new Object();
    private static ReplicaBootstrap activeBootstrap;

    protected abstract String label();

    protected abstract Connection openIndependentConnection() throws SQLException;

    protected abstract DriverManagerDataSource newReplicaDataSource();

    protected abstract String redisHost();

    protected abstract int redisPort();

    protected abstract StringRedisTemplate redisObserver();

    protected abstract TaskRow readTask(Connection conn, UUID taskId) throws SQLException;

    @BeforeEach
    void cleanState() throws SQLException {
        try (Connection conn = openIndependentConnection(); Statement stmt = conn.createStatement()) {
            stmt.execute("TRUNCATE TABLE deferx_task");
            stmt.execute("TRUNCATE TABLE demo_orders");
        }
        redisObserver().delete(REDIS_QUEUE_KEY);
    }

    /**
     * 场景 1（C2 Redis 路径）：普通失败回写 PENDING 后正确回灌 Redis ZSET，远早于 20s DB 兜底即经 Redis 再领成功；
     * 不可重试最终失败落 FAILED，ZSET 无残留成员且不再被弹出。
     */
    @Test
    void shouldRequeueRetryToRedisAndDeliverByRedisAndLeaveNoZsetResidueOnTerminalFailure() throws Exception {
        long retryOrderId = 60001L;
        long fatalOrderId = 60002L;
        insertOrders(retryOrderId, fatalOrderId);

        OrderListenerControl control = new OrderListenerControl();
        control.failFirstAttemptOnly = true;
        DiscoveryRecorder discoveries = new DiscoveryRecorder();

        ConfigurableApplicationContext replica = null;
        try {
            replica = startOrderReplica(
                    control,
                    discoveries,
                    "--deferx.worker.enabled=true",
                    "--deferx.worker.concurrency=1",
                    "--deferx.worker.scan-interval=20s",
                    "--deferx.worker.recovery-interval=30s",
                    "--deferx.worker.shutdown-timeout=3s",
                    "--deferx.execution.lease-duration=10s",
                    "--deferx.execution.renew-interval=4s",
                    "--deferx.execution.max-duration=30s",
                    "--deferx.retry.max-attempts=3",
                    "--deferx.retry.initial-backoff=700ms",
                    "--deferx.retry.max-backoff=5s"
            );
            DeferXScheduler scheduler = replica.getBean(DeferXScheduler.class);
            DeferXWorker worker = replica.getBean(DeferXWorker.class);
            awaitRedisSubscribed(worker, READY_WAIT);

            // 1) 普通失败重试：首次失败 → 写回 PENDING + 回灌 ZSET → 退避到期后由 Redis 再领并完成 SUCCESS
            UUID retryTaskId = scheduleOrder(scheduler, retryOrderId);
            TaskRow retryFinished = awaitTaskStatus(retryTaskId, STATUS_SUCCESS, FAST_REDIS_WAIT);
            assertThat(retryFinished.attempts()).isEqualTo(2);
            assertThat(retryFinished.finishedAt()).isNotNull();
            assertThat(retryFinished.claimToken()).isNull();
            assertThat(retryFinished.lastError()).isEqualTo("LISTENER:RuntimeException");
            assertThat(readOrderClosed(retryOrderId)).isEqualTo(1);
            assertThat(redisScore(retryTaskId))
                    .as("SUCCESS 终态后 ZSET 不得残留该任务成员")
                    .isNull();

            List<DiscoveryEvent> retryHits = discoveries.eventsContaining(retryTaskId);
            assertThat(retryHits)
                    .as("首次与重试后二次发现均必须由 Redis 路径命中，不得靠 20s DB 兜底救场")
                    .hasSizeGreaterThanOrEqualTo(2)
                    .allSatisfy(event -> {
                        assertThat(event.source()).isEqualTo("redis");
                        assertThat(event.discoverySource()).isIn(
                                DiscoverySource.REDIS_WAKE_OR_RECHECK, DiscoverySource.REDIS_HEAD_DUE);
                    });
            assertThat(worker.redisPopCount()).isGreaterThanOrEqualTo(2);

            // 2) 不可重试最终失败：首次即落 FAILED，脱敏 last_error，ZSET 无残留
            control.failFirstAttemptOnly = false;
            control.alwaysThrowNonRetryable = true;
            UUID fatalTaskId = scheduleOrder(scheduler, fatalOrderId);
            TaskRow fatalFinished = awaitTaskStatus(fatalTaskId, STATUS_FAILED, FAST_REDIS_WAIT);
            assertThat(fatalFinished.attempts()).isEqualTo(1);
            assertThat(fatalFinished.finishedAt()).isNotNull();
            assertThat(fatalFinished.claimToken()).isNull();
            assertThat(fatalFinished.lastError()).isEqualTo("LISTENER:NonRetryableDeferXException");
            assertThat(redisScore(fatalTaskId))
                    .as("FAILED 终态后 ZSET 不得残留成员")
                    .isNull();

            List<DiscoveryEvent> fatalHits = discoveries.eventsContaining(fatalTaskId);
            assertThat(fatalHits)
                    .hasSize(1)
                    .allSatisfy(event -> assertThat(event.source()).isEqualTo("redis"));

            System.out.println("[" + label() + " C2-Redis] retryHits="
                    + retryHits.stream().map(DiscoveryEvent::discoverySource).toList()
                    + " retryFinished=" + retryFinished
                    + " fatalFinished=" + fatalFinished);
        } finally {
            control.allowReturn.countDown();
            if (replica != null) {
                replica.close();
            }
        }
    }

    /**
     * 场景 2（W-02 Redis 路径）：副本 A 经 Redis 弹出领取后卡死不续租；租约过期后副本 B 恢复并回灌 Redis ZSET，
     * 远早于 20s DB 兜底即经 Redis 路径再领完成 SUCCESS；旧 A 迟到退出不污染终态。
     */
    @Test
    void shouldRequeueExpiredLeaseRecoveryToRedisAndReclaimViaRedisOnReplicaB() throws Exception {
        long orderId = 60011L;
        insertOrders(orderId);

        OrderListenerControl controlA = new OrderListenerControl();
        controlA.blockUntilAllowed = true;
        OrderListenerControl controlB = new OrderListenerControl();
        DiscoveryRecorder discoveriesA = new DiscoveryRecorder();
        DiscoveryRecorder discoveriesB = new DiscoveryRecorder();

        ConfigurableApplicationContext replicaA = null;
        ConfigurableApplicationContext replicaB = null;
        try {
            // 副本 A：renew-interval=60s > lease-duration=1800ms，模拟进程卡死不续租
            replicaA = startOrderReplica(
                    controlA,
                    discoveriesA,
                    "--deferx.worker.enabled=true",
                    "--deferx.worker.concurrency=1",
                    "--deferx.worker.scan-interval=20s",
                    "--deferx.worker.recovery-interval=60s",
                    "--deferx.worker.shutdown-timeout=1s",
                    "--deferx.execution.lease-duration=1800ms",
                    "--deferx.execution.renew-interval=60s",
                    "--deferx.execution.max-duration=30s",
                    "--deferx.retry.max-attempts=3",
                    "--deferx.retry.initial-backoff=700ms",
                    "--deferx.retry.max-backoff=5s"
            );
            DeferXScheduler schedulerA = replicaA.getBean(DeferXScheduler.class);
            DeferXWorker workerA = replicaA.getBean(DeferXWorker.class);
            awaitRedisSubscribed(workerA, READY_WAIT);

            UUID taskId = scheduleOrder(schedulerA, orderId);
            DualReplicaTestHarness.awaitLatch(controlA.entered, FAST_REDIS_WAIT, "副本 A 经 Redis 领取并进入阻塞监听");

            TaskRow heldByA = readTaskIndependent(taskId);
            assertThat(heldByA.status()).isEqualTo(STATUS_PROCESSING);
            assertThat(heldByA.attempts()).isEqualTo(1);
            assertThat(heldByA.claimToken()).isNotNull();
            assertThat(redisScore(taskId))
                    .as("A 弹出领取后成员应已离开 ZSET")
                    .isNull();
            assertThat(discoveriesA.eventsContaining(taskId))
                    .isNotEmpty()
                    .allSatisfy(event -> assertThat(event.source()).isEqualTo("redis"));

            // 启动独立副本 B（同 Redis 前缀、20s DB 兜底、高频过期恢复 200ms）
            replicaB = startOrderReplica(
                    controlB,
                    discoveriesB,
                    "--deferx.worker.enabled=true",
                    "--deferx.worker.concurrency=1",
                    "--deferx.worker.scan-interval=20s",
                    "--deferx.worker.recovery-interval=200ms",
                    "--deferx.worker.shutdown-timeout=3s",
                    "--deferx.execution.lease-duration=5s",
                    "--deferx.execution.renew-interval=2s",
                    "--deferx.execution.max-duration=30s",
                    "--deferx.retry.max-attempts=3",
                    "--deferx.retry.initial-backoff=700ms",
                    "--deferx.retry.max-backoff=5s"
            );
            DeferXWorker workerB = replicaB.getBean(DeferXWorker.class);
            awaitRedisSubscribed(workerB, READY_WAIT);

            // 租约过期 → B 恢复回 PENDING 并回灌 ZSET → B 经 Redis 弹出再领完成 SUCCESS
            TaskRow finishedByB = awaitTaskStatus(taskId, STATUS_SUCCESS, Duration.ofSeconds(10));
            assertThat(finishedByB.attempts()).isEqualTo(2);
            assertThat(finishedByB.claimToken()).isNull();
            assertThat(finishedByB.finishedAt()).isNotNull();
            assertThat(finishedByB.lastError()).isEqualTo("LEASE:expired");
            assertThat(readOrderClosed(orderId)).isEqualTo(1);
            assertThat(redisScore(taskId)).isNull();

            List<DiscoveryEvent> bHits = discoveriesB.eventsContaining(taskId);
            assertThat(bHits)
                    .as("B 恢复回灌 ZSET 后，再领必须由 Redis 路径命中（绝非 20s DB 兜底）")
                    .isNotEmpty()
                    .allSatisfy(event -> {
                        assertThat(event.source()).isEqualTo("redis");
                        assertThat(event.discoverySource()).isIn(
                                DiscoverySource.REDIS_WAKE_OR_RECHECK, DiscoverySource.REDIS_HEAD_DUE);
                    });
            assertThat(workerB.redisPopCount()).isGreaterThanOrEqualTo(1);

            // 放行旧 A 迟到退出，验证旧 A 迟到回写被拒绝且终态不被破坏
            Instant finishedAtByB = finishedByB.finishedAt();
            controlA.allowReturn.countDown();
            DualReplicaTestHarness.awaitLatch(controlA.exited, READY_WAIT, "旧 A 迟到退出");
            tick(Duration.ofMillis(250));
            TaskRow afterLateA = readTaskIndependent(taskId);
            assertThat(afterLateA.status()).isEqualTo(STATUS_SUCCESS);
            assertThat(afterLateA.attempts()).isEqualTo(2);
            assertThat(afterLateA.finishedAt()).isEqualTo(finishedAtByB);

            System.out.println("[" + label() + " W02-Redis] bHits="
                    + bHits.stream().map(DiscoveryEvent::discoverySource).toList()
                    + " finishedByB=" + finishedByB);
        } finally {
            controlA.allowReturn.countDown();
            controlB.allowReturn.countDown();
            if (replicaB != null) {
                replicaB.close();
            }
            if (replicaA != null) {
                replicaA.close();
            }
        }
    }

    /**
     * 场景 4（W-03 Redis 路径）：副本 A 经 Redis 弹出后在领取提交前暂停并触发关停闸门关闭；
     * 迟到提交消耗一次领取、不进入 A 监听、ZSET 无残留；租约到期后副本 B 恢复并经 Redis 回灌再领完成 SUCCESS。
     */
    @Test
    void shouldSkipLateClaimHandoffOnShutdownAndRecoverViaRedisWithoutZsetResidue() throws Exception {
        long orderId = 60021L;
        insertOrders(orderId);

        OrderListenerControl controlA = new OrderListenerControl();
        OrderListenerControl controlB = new OrderListenerControl();
        DiscoveryRecorder discoveriesA = new DiscoveryRecorder();
        DiscoveryRecorder discoveriesB = new DiscoveryRecorder();
        ClaimCommitGate claimGateA = new ClaimCommitGate();

        ConfigurableApplicationContext replicaA = null;
        ConfigurableApplicationContext replicaB = null;
        Thread stopping = null;
        try {
            replicaA = startOrderReplica(
                    controlA,
                    discoveriesA,
                    claimGateA,
                    "--deferx.worker.enabled=true",
                    "--deferx.worker.concurrency=1",
                    "--deferx.worker.scan-interval=20s",
                    "--deferx.worker.recovery-interval=60s",
                    "--deferx.worker.shutdown-timeout=3s",
                    "--deferx.execution.lease-duration=1800ms",
                    "--deferx.execution.renew-interval=60s",
                    "--deferx.execution.max-duration=30s",
                    "--deferx.retry.max-attempts=3",
                    "--deferx.retry.initial-backoff=700ms",
                    "--deferx.retry.max-backoff=5s"
            );
            DeferXScheduler schedulerA = replicaA.getBean(DeferXScheduler.class);
            DeferXWorker workerA = replicaA.getBean(DeferXWorker.class);
            awaitRedisSubscribed(workerA, READY_WAIT);

            claimGateA.armed.set(true);
            UUID taskId = scheduleOrder(schedulerA, orderId);
            DualReplicaTestHarness.awaitLatch(
                    claimGateA.ready, READY_WAIT, "副本 A 经 Redis 发现并进入领取提交前屏障");

            assertThat(controlA.entries.get())
                    .as("关停闸门关闭前不得进入监听")
                    .isZero();
            assertThat(readTaskIndependent(taskId).status())
                    .as("领取提交前独立连接仍应看到 PENDING")
                    .isEqualTo(STATUS_PENDING);

            // 先关闭 A 的关停闸门，再放行迟到领取提交
            stopping = new Thread(workerA::stop, "w03-redis-stop-a");
            stopping.start();
            long stopDeadline = System.nanoTime() + READY_WAIT.toNanos();
            while (workerA.isRunning() && System.nanoTime() < stopDeadline) {
                tick(POLL_TICK);
            }
            assertThat(workerA.isRunning()).as("放行领取提交前 A 的关停闸门必须已关闭").isFalse();

            claimGateA.armed.set(false);
            claimGateA.allow.countDown();
            stopping.join(TimeUnit.SECONDS.toMillis(8));

            TaskRow afterLateCommit = readTaskIndependent(taskId);
            assertThat(controlA.entries.get())
                    .as("关停闸门关闭后的迟到提交不得在 A 进入监听")
                    .isZero();
            assertThat(afterLateCommit.status()).isEqualTo(STATUS_PROCESSING);
            assertThat(afterLateCommit.attempts()).isEqualTo(1);
            assertThat(afterLateCommit.claimToken()).isNotNull();
            assertThat(afterLateCommit.leaseUntil()).isNotNull();
            assertThat(redisScore(taskId))
                    .as("Redis 弹出领取并迟到提交后 ZSET 不得残留成员")
                    .isNull();
            assertThat(discoveriesA.eventsContaining(taskId))
                    .as("副本 A 首次发现必须来自 Redis 加速路径")
                    .isNotEmpty()
                    .allSatisfy(event -> {
                        assertThat(event.source()).isEqualTo("redis");
                        assertThat(event.discoverySource()).isIn(
                                DiscoverySource.REDIS_WAKE_OR_RECHECK, DiscoverySource.REDIS_HEAD_DUE);
                    });
            UUID lateTokenA = afterLateCommit.claimToken();

            // 启动独立副本 B（同 Redis 前缀、20s DB 兜底、高频恢复 200ms）
            replicaB = startOrderReplica(
                    controlB,
                    discoveriesB,
                    "--deferx.worker.enabled=true",
                    "--deferx.worker.concurrency=1",
                    "--deferx.worker.scan-interval=20s",
                    "--deferx.worker.recovery-interval=200ms",
                    "--deferx.worker.shutdown-timeout=3s",
                    "--deferx.execution.lease-duration=5s",
                    "--deferx.execution.renew-interval=2s",
                    "--deferx.execution.max-duration=30s",
                    "--deferx.retry.max-attempts=3",
                    "--deferx.retry.initial-backoff=700ms",
                    "--deferx.retry.max-backoff=5s"
            );
            DeferXWorker workerB = replicaB.getBean(DeferXWorker.class);
            awaitRedisSubscribed(workerB, READY_WAIT);

            // 租约到期 → B 恢复回 PENDING 并回灌 ZSET → B 经 Redis 弹出再领完成 SUCCESS
            TaskRow finishedByB = awaitTaskStatus(taskId, STATUS_SUCCESS, Duration.ofSeconds(10));
            assertThat(finishedByB.attempts()).isEqualTo(2);
            assertThat(finishedByB.claimToken()).isNull();
            assertThat(finishedByB.finishedAt()).isNotNull();
            assertThat(finishedByB.lastError()).isEqualTo("LEASE:expired");
            assertThat(readOrderClosed(orderId)).isEqualTo(1);
            assertThat(controlB.entries.get()).isEqualTo(1);
            assertThat(redisScore(taskId)).isNull();

            List<DiscoveryEvent> bHits = discoveriesB.eventsContaining(taskId);
            assertThat(bHits)
                    .as("B 恢复回灌 ZSET 后，再领必须由 Redis 路径命中（绝非 20s DB 兜底）")
                    .isNotEmpty()
                    .allSatisfy(event -> {
                        assertThat(event.source()).isEqualTo("redis");
                        assertThat(event.discoverySource()).isIn(
                                DiscoverySource.REDIS_WAKE_OR_RECHECK, DiscoverySource.REDIS_HEAD_DUE);
                    });
            assertThat(workerB.redisPopCount()).isGreaterThanOrEqualTo(1);

            System.out.println("[" + label() + " W03-Redis] lateTokenA=" + lateTokenA
                    + " bHits=" + bHits.stream().map(DiscoveryEvent::discoverySource).toList()
                    + " finishedByB=" + finishedByB);
        } finally {
            claimGateA.armed.set(false);
            claimGateA.allow.countDown();
            if (stopping != null) {
                stopping.join(TimeUnit.SECONDS.toMillis(2));
            }
            if (replicaB != null) {
                replicaB.close();
            }
            if (replicaA != null) {
                replicaA.close();
            }
        }
    }

    /**
     * 场景 3（C1 Redis 路径）：同一 {@code @DeferXType} 新增可选字段后，V1 投递 / V2 消费与 V2 投递 / V1 消费
     * 均在 Redis 加速路径下双向兼容通过，且活跃唯一去重与 ZSET 一致。
     */
    @Test
    void shouldDeliverCompatibleV1AndV2EventsThroughRedisPath() throws Exception {
        long orderV1ToV2 = 60021L;
        long orderV2ToV1 = 60022L;

        AtomicReference<CompatOrderEventV2> receivedByV2 = new AtomicReference<>();
        CountDownLatch v2Consumed = new CountDownLatch(1);
        AtomicReference<CompatOrderEventV1> receivedByV1 = new AtomicReference<>();
        CountDownLatch v1Consumed = new CountDownLatch(1);
        DiscoveryRecorder discoveriesV2 = new DiscoveryRecorder();
        DiscoveryRecorder discoveriesV1 = new DiscoveryRecorder();

        ConfigurableApplicationContext v1Producer = null;
        ConfigurableApplicationContext v2Consumer = null;
        ConfigurableApplicationContext v1Consumer = null;
        try {
            // 1) V1 生产者仅投递（关闭 Worker），验证写入 ZSET 与同键去重 AlreadyExists
            v1Producer = startCompatReplica(
                    CompatV1App.class,
                    null,
                    receivedByV1,
                    v1Consumed,
                    receivedByV2,
                    v2Consumed,
                    "--deferx.worker.enabled=false"
            );
            DeferXScheduler schedulerV1 = v1Producer.getBean(DeferXScheduler.class);
            Instant pastDue = Instant.parse("2020-01-01T00:00:00Z");
            ScheduleResult r1 = schedulerV1.schedule(new CompatOrderEventV1(orderV1ToV2), pastDue);
            assertThat(r1).isInstanceOf(ScheduleResult.Created.class);
            UUID taskV1ToV2 = ((ScheduleResult.Created) r1).taskId();
            assertThat(redisScore(taskV1ToV2)).isEqualTo((double) pastDue.toEpochMilli());

            ScheduleResult dup = schedulerV1.schedule(new CompatOrderEventV1(orderV1ToV2), pastDue.plusSeconds(60));
            assertThat(dup).isInstanceOf(ScheduleResult.AlreadyExists.class);
            assertThat(schedulerV1.find(CompatOrderEventV1.class, orderV1ToV2))
                    .isPresent()
                    .get()
                    .extracting(s -> s.taskId())
                    .isEqualTo(taskV1ToV2);
            assertThat(redisScore(taskV1ToV2))
                    .as("活跃唯一冲突不得覆盖原 ZSET 分值")
                    .isEqualTo((double) pastDue.toEpochMilli());

            // 2) V2 消费者开启 Worker + Redis（20s DB 兜底），经 Redis 消费 V1 投递任务
            v2Consumer = startCompatReplica(
                    CompatV2App.class,
                    discoveriesV2,
                    receivedByV1,
                    v1Consumed,
                    receivedByV2,
                    v2Consumed,
                    "--deferx.worker.enabled=true",
                    "--deferx.worker.concurrency=1",
                    "--deferx.worker.scan-interval=20s"
            );
            DeferXWorker workerV2 = v2Consumer.getBean(DeferXWorker.class);

            DualReplicaTestHarness.awaitLatch(v2Consumed, FAST_REDIS_WAIT, "V2 消费者经 Redis 消费 V1 事件");
            TaskRow rowV1ToV2 = awaitTaskStatus(taskV1ToV2, STATUS_SUCCESS, FAST_REDIS_WAIT);
            assertThat(rowV1ToV2.attempts()).isEqualTo(1);
            assertThat(receivedByV2.get()).isEqualTo(new CompatOrderEventV2(orderV1ToV2, null));
            assertThat(discoveriesV2.eventsContaining(taskV1ToV2))
                    .isNotEmpty()
                    .allSatisfy(event -> assertThat(event.source()).isEqualTo("redis"));
            assertThat(redisScore(taskV1ToV2)).isNull();

            // 停掉 V2 Worker，仅用 V2 Scheduler 投递带新可选字段的 V2 事件
            workerV2.stop();
            DeferXScheduler schedulerV2 = v2Consumer.getBean(DeferXScheduler.class);
            ScheduleResult r2 = schedulerV2.schedule(
                    new CompatOrderEventV2(orderV2ToV1, "cn-hangzhou"), pastDue);
            assertThat(r2).isInstanceOf(ScheduleResult.Created.class);
            UUID taskV2ToV1 = ((ScheduleResult.Created) r2).taskId();
            assertThat(redisScore(taskV2ToV1)).isEqualTo((double) pastDue.toEpochMilli());

            // 3) V1 消费者开启 Worker + Redis（20s DB 兜底），经 Redis 忽略新增可选字段并复核 business_key 消费成功
            v1Consumer = startCompatReplica(
                    CompatV1App.class,
                    discoveriesV1,
                    receivedByV1,
                    v1Consumed,
                    receivedByV2,
                    v2Consumed,
                    "--deferx.worker.enabled=true",
                    "--deferx.worker.concurrency=1",
                    "--deferx.worker.scan-interval=20s"
            );

            DualReplicaTestHarness.awaitLatch(v1Consumed, FAST_REDIS_WAIT, "V1 消费者经 Redis 消费 V2 事件");
            TaskRow rowV2ToV1 = awaitTaskStatus(taskV2ToV1, STATUS_SUCCESS, FAST_REDIS_WAIT);
            assertThat(rowV2ToV1.attempts()).isEqualTo(1);
            assertThat(receivedByV1.get()).isEqualTo(new CompatOrderEventV1(orderV2ToV1));
            assertThat(discoveriesV1.eventsContaining(taskV2ToV1))
                    .isNotEmpty()
                    .allSatisfy(event -> assertThat(event.source()).isEqualTo("redis"));
            assertThat(redisScore(taskV2ToV1)).isNull();

            System.out.println("[" + label() + " C1-Redis] v1ToV2=" + receivedByV2.get()
                    + " v2ToV1=" + receivedByV1.get());
        } finally {
            if (v1Consumer != null) {
                v1Consumer.close();
            }
            if (v2Consumer != null) {
                v2Consumer.close();
            }
            if (v1Producer != null) {
                v1Producer.close();
            }
        }
    }

    private void insertOrders(long... orderIds) throws SQLException {
        try (Connection conn = openIndependentConnection();
             PreparedStatement ps = conn.prepareStatement(
                     "INSERT INTO demo_orders (order_id, closed) VALUES (?, 0)")) {
            for (long orderId : orderIds) {
                ps.setLong(1, orderId);
                ps.executeUpdate();
            }
        }
    }

    private int readOrderClosed(long orderId) throws SQLException {
        try (Connection conn = openIndependentConnection();
             PreparedStatement ps = conn.prepareStatement(
                     "SELECT closed FROM demo_orders WHERE order_id = ?")) {
            ps.setLong(1, orderId);
            try (ResultSet rs = ps.executeQuery()) {
                assertThat(rs.next()).isTrue();
                return rs.getInt(1);
            }
        }
    }

    private UUID scheduleOrder(DeferXScheduler scheduler, long orderId) {
        ScheduleResult created = scheduler.schedule(
                new OrderTimeoutEvent(orderId), Instant.parse("2020-01-01T00:00:00Z"));
        assertThat(created).isInstanceOf(ScheduleResult.Created.class);
        return ((ScheduleResult.Created) created).taskId();
    }

    private Double redisScore(UUID taskId) {
        return redisObserver().opsForZSet().score(REDIS_QUEUE_KEY, taskId.toString());
    }

    private TaskRow readTaskIndependent(UUID taskId) throws SQLException {
        try (Connection conn = openIndependentConnection()) {
            return readTask(conn, taskId);
        }
    }

    private TaskRow awaitTaskStatus(UUID taskId, short expectedStatus, Duration timeout) throws SQLException {
        long deadline = System.nanoTime() + timeout.toNanos();
        TaskRow last = null;
        while (System.nanoTime() < deadline) {
            last = readTaskIndependent(taskId);
            if (last.status() == expectedStatus) {
                return last;
            }
            tick(POLL_TICK);
        }
        throw new AssertionError("等待任务状态变为 " + expectedStatus + " 超时（" + timeout + "） last=" + last);
    }

    private static void awaitRedisSubscribed(DeferXWorker worker, Duration timeout) {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (worker.redisSubscriptionAckCount() < 1 && System.nanoTime() < deadline) {
            tick(POLL_TICK);
        }
        assertThat(worker.redisSubscriptionAckCount())
                .as("Worker 应先完成 Redis 唤醒频道订阅")
                .isGreaterThanOrEqualTo(1);
    }

    private static void tick(Duration wait) {
        CountDownLatch latch = new CountDownLatch(1);
        try {
            latch.await(wait.toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new AssertionError("轮询等待被中断", ex);
        }
    }

    private ConfigurableApplicationContext startOrderReplica(
            OrderListenerControl control,
            DiscoveryRecorder recorder,
            String... extraArgs) {
        return startOrderReplica(control, recorder, null, extraArgs);
    }

    private ConfigurableApplicationContext startOrderReplica(
            OrderListenerControl control,
            DiscoveryRecorder recorder,
            ClaimCommitGate claimCommitGate,
            String... extraArgs) {
        return runSpringApp(OrderRedisApp.class, new ReplicaBootstrap(
                newReplicaDataSource(), redisHost(), redisPort(), recorder, control, claimCommitGate,
                null, null, null, null), extraArgs);
    }

    private ConfigurableApplicationContext startCompatReplica(
            Class<?> appClass,
            DiscoveryRecorder recorder,
            AtomicReference<CompatOrderEventV1> v1Ref,
            CountDownLatch v1Latch,
            AtomicReference<CompatOrderEventV2> v2Ref,
            CountDownLatch v2Latch,
            String... extraArgs) {
        return runSpringApp(appClass, new ReplicaBootstrap(
                newReplicaDataSource(), redisHost(), redisPort(), recorder, null, null,
                v1Ref, v1Latch, v2Ref, v2Latch), extraArgs);
    }

    private ConfigurableApplicationContext runSpringApp(
            Class<?> appClass,
            ReplicaBootstrap bootstrap,
            String... extraArgs) {
        String[] args = new String[extraArgs.length + 3];
        args[0] = "--deferx.redis.enabled=true";
        args[1] = "--deferx.redis.prefix=" + REDIS_PREFIX;
        args[2] = "--deferx.cleanup.enabled=false";
        System.arraycopy(extraArgs, 0, args, 3, extraArgs.length);
        synchronized (BOOTSTRAP_LOCK) {
            activeBootstrap = bootstrap;
            try {
                SpringApplication app = new SpringApplication(appClass);
                app.setWebApplicationType(WebApplicationType.NONE);
                return app.run(args);
            } finally {
                activeBootstrap = null;
            }
        }
    }

    protected record TaskRow(
            short status,
            int attempts,
            UUID claimToken,
            Instant executeAt,
            Instant leaseUntil,
            Instant finishedAt,
            String lastError) {
    }

    private record ReplicaBootstrap(
            DataSource dataSource,
            String redisHost,
            int redisPort,
            DiscoveryRecorder discoveryRecorder,
            OrderListenerControl orderControl,
            ClaimCommitGate claimCommitGate,
            AtomicReference<CompatOrderEventV1> v1Ref,
            CountDownLatch v1Latch,
            AtomicReference<CompatOrderEventV2> v2Ref,
            CountDownLatch v2Latch) {
    }

    static final class ClaimCommitGate {
        final AtomicBoolean armed = new AtomicBoolean(false);
        final CountDownLatch ready = new CountDownLatch(1);
        final CountDownLatch allow = new CountDownLatch(1);
    }

    static final class GatedTransactionManager extends DataSourceTransactionManager {
        private final ClaimCommitGate gate;

        GatedTransactionManager(DataSource dataSource, ClaimCommitGate gate) {
            super(dataSource);
            this.gate = gate;
        }

        @Override
        protected void doCommit(DefaultTransactionStatus status) {
            if (gate != null && gate.armed.get()
                    && "deferx-worker".equals(Thread.currentThread().getName())) {
                gate.ready.countDown();
                DualReplicaTestHarness.awaitLatch(
                        gate.allow, Duration.ofSeconds(20), "关停闸门关闭后放行领取提交");
            }
            super.doCommit(status);
        }
    }

    /** 在 DeferXWorker 启动（SmartLifecycle.start）前挂载诊断观察者，确保首轮 Redis 发现零漏记。 */
    private static org.springframework.beans.factory.config.BeanPostProcessor workerObserverBinder(
            DiscoveryRecorder recorder) {
        return new org.springframework.beans.factory.config.BeanPostProcessor() {
            @Override
            public Object postProcessAfterInitialization(Object bean, String beanName) {
                if (recorder != null && bean instanceof DeferXWorker worker) {
                    worker.setDiagnosticObserver(recorder);
                }
                return bean;
            }
        };
    }

    static final class DiscoveryRecorder implements WorkerDiagnosticObserver {
        private final List<DiscoveryEvent> events = new CopyOnWriteArrayList<>();

        @Override
        public void onDiscovery(DiscoveryEvent event) {
            events.add(event);
        }

        List<DiscoveryEvent> eventsContaining(UUID taskId) {
            return events.stream()
                    .filter(e -> e.candidateIds() != null && e.candidateIds().contains(taskId))
                    .toList();
        }
    }

    static final class OrderListenerControl {
        volatile boolean failFirstAttemptOnly;
        volatile boolean alwaysThrowNonRetryable;
        volatile boolean blockUntilAllowed;
        final AtomicInteger entries = new AtomicInteger();
        final CountDownLatch entered = new CountDownLatch(1);
        final CountDownLatch allowReturn = new CountDownLatch(1);
        final CountDownLatch exited = new CountDownLatch(1);
    }

    @DeferXType("ORDER_TIMEOUT")
    record OrderTimeoutEvent(@DeferXKey long orderId) {
    }

    @DeferXType("ORDER_COMPAT")
    record CompatOrderEventV1(@DeferXKey long orderId) {
    }

    @DeferXType("ORDER_COMPAT")
    record CompatOrderEventV2(@DeferXKey long orderId, String optionalRegion) {
    }

    public static class OrderCloseService {
        private final JdbcTemplate jdbcTemplate;
        private final OrderListenerControl control;

        public OrderCloseService(DataSource dataSource, OrderListenerControl control) {
            this.jdbcTemplate = new JdbcTemplate(dataSource);
            this.control = control;
        }

        @DeferXListener
        @Transactional
        public void onTimeout(OrderTimeoutEvent event) {
            int call = control.entries.incrementAndGet();
            control.entered.countDown();
            try {
                if (control.alwaysThrowNonRetryable) {
                    throw new NonRetryableDeferXException("redis-fatal-secret-token");
                }
                if (control.failFirstAttemptOnly && call == 1) {
                    throw new RuntimeException("redis-transient-secret-token");
                }
                if (control.blockUntilAllowed) {
                    DualReplicaTestHarness.awaitLatch(control.allowReturn, Duration.ofSeconds(30), "放行监听退出");
                }
                jdbcTemplate.update(
                        "UPDATE demo_orders SET closed = 1 WHERE order_id = ? AND closed = 0",
                        event.orderId());
            } finally {
                control.exited.countDown();
            }
        }
    }

    public static class CompatV1Listener {
        private final AtomicReference<CompatOrderEventV1> ref;
        private final CountDownLatch latch;

        public CompatV1Listener(AtomicReference<CompatOrderEventV1> ref, CountDownLatch latch) {
            this.ref = ref;
            this.latch = latch;
        }

        @DeferXListener
        public void onEvent(CompatOrderEventV1 event) {
            ref.set(event);
            latch.countDown();
        }
    }

    public static class CompatV2Listener {
        private final AtomicReference<CompatOrderEventV2> ref;
        private final CountDownLatch latch;

        public CompatV2Listener(AtomicReference<CompatOrderEventV2> ref, CountDownLatch latch) {
            this.ref = ref;
            this.latch = latch;
        }

        @DeferXListener
        public void onEvent(CompatOrderEventV2 event) {
            ref.set(event);
            latch.countDown();
        }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableTransactionManagement
    @EnableAutoConfiguration(exclude = {
            DataSourceAutoConfiguration.class, DataSourceTransactionManagerAutoConfiguration.class,
            JdbcTemplateAutoConfiguration.class, RedisAutoConfiguration.class,
            RedisRepositoriesAutoConfiguration.class, SqlInitializationAutoConfiguration.class
    })
    static class OrderRedisApp {
        private final ReplicaBootstrap bootstrap = activeBootstrap;

        @Bean
        DataSource dataSource() {
            return bootstrap.dataSource();
        }

        @Bean
        PlatformTransactionManager transactionManager(DataSource ds) {
            return new GatedTransactionManager(ds, bootstrap.claimCommitGate());
        }

        @Bean(destroyMethod = "destroy")
        RedisConnectionFactory redisConnectionFactory() {
            LettuceConnectionFactory factory = new LettuceConnectionFactory(
                    new RedisStandaloneConfiguration(bootstrap.redisHost(), bootstrap.redisPort()));
            factory.afterPropertiesSet();
            return factory;
        }

        @Bean
        OrderCloseService orderCloseService(DataSource ds) {
            return new OrderCloseService(ds, bootstrap.orderControl());
        }

        @Bean
        org.springframework.beans.factory.config.BeanPostProcessor discoveryObserverBinder() {
            return workerObserverBinder(bootstrap.discoveryRecorder());
        }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableTransactionManagement
    @EnableAutoConfiguration(exclude = {
            DataSourceAutoConfiguration.class, DataSourceTransactionManagerAutoConfiguration.class,
            JdbcTemplateAutoConfiguration.class, RedisAutoConfiguration.class,
            RedisRepositoriesAutoConfiguration.class, SqlInitializationAutoConfiguration.class
    })
    static class CompatV1App {
        private final ReplicaBootstrap bootstrap = activeBootstrap;

        @Bean
        DataSource dataSource() {
            return bootstrap.dataSource();
        }

        @Bean
        PlatformTransactionManager transactionManager(DataSource ds) {
            return new GatedTransactionManager(ds, bootstrap.claimCommitGate());
        }

        @Bean(destroyMethod = "destroy")
        RedisConnectionFactory redisConnectionFactory() {
            LettuceConnectionFactory factory = new LettuceConnectionFactory(
                    new RedisStandaloneConfiguration(bootstrap.redisHost(), bootstrap.redisPort()));
            factory.afterPropertiesSet();
            return factory;
        }

        @Bean
        CompatV1Listener compatV1Listener() {
            return new CompatV1Listener(bootstrap.v1Ref(), bootstrap.v1Latch());
        }

        @Bean
        org.springframework.beans.factory.config.BeanPostProcessor discoveryObserverBinder() {
            return workerObserverBinder(bootstrap.discoveryRecorder());
        }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableTransactionManagement
    @EnableAutoConfiguration(exclude = {
            DataSourceAutoConfiguration.class, DataSourceTransactionManagerAutoConfiguration.class,
            JdbcTemplateAutoConfiguration.class, RedisAutoConfiguration.class,
            RedisRepositoriesAutoConfiguration.class, SqlInitializationAutoConfiguration.class
    })
    static class CompatV2App {
        private final ReplicaBootstrap bootstrap = activeBootstrap;

        @Bean
        DataSource dataSource() {
            return bootstrap.dataSource();
        }

        @Bean
        PlatformTransactionManager transactionManager(DataSource ds) {
            return new GatedTransactionManager(ds, bootstrap.claimCommitGate());
        }

        @Bean(destroyMethod = "destroy")
        RedisConnectionFactory redisConnectionFactory() {
            LettuceConnectionFactory factory = new LettuceConnectionFactory(
                    new RedisStandaloneConfiguration(bootstrap.redisHost(), bootstrap.redisPort()));
            factory.afterPropertiesSet();
            return factory;
        }

        @Bean
        CompatV2Listener compatV2Listener() {
            return new CompatV2Listener(bootstrap.v2Ref(), bootstrap.v2Latch());
        }

        @Bean
        org.springframework.beans.factory.config.BeanPostProcessor discoveryObserverBinder() {
            return workerObserverBinder(bootstrap.discoveryRecorder());
        }
    }
}
