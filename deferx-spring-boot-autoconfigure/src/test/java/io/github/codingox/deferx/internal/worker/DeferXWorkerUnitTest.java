package io.github.codingox.deferx.internal.worker;

import io.github.codingox.deferx.DeferXKey;
import io.github.codingox.deferx.DeferXListener;
import io.github.codingox.deferx.DeferXType;
import io.github.codingox.deferx.autoconfigure.DeferXProperties;
import io.github.codingox.deferx.internal.event.DeferXEventCodec;
import io.github.codingox.deferx.internal.event.DeferXEventMetadata;
import io.github.codingox.deferx.internal.event.DeferXEventRegistry;
import io.github.codingox.deferx.internal.event.DeferXKeyDescriptor;
import io.github.codingox.deferx.internal.event.DeferXKeyType;
import io.github.codingox.deferx.internal.jdbc.DeferXDatabaseDialect;
import io.github.codingox.deferx.internal.jdbc.DeferXJdbcResources;
import io.github.codingox.deferx.internal.redis.DeferXRedisIndex;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationContext;
import com.fasterxml.jackson.databind.JsonDeserializer;
import com.fasterxml.jackson.databind.annotation.JsonDeserialize;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;

import javax.sql.DataSource;
import java.io.IOException;
import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link DeferXWorker} L1 单元测试：覆盖全失败不空转、Redis 持续流量下独立 DB 兜底与关停有界等待。
 *
 * @author CodingOX
 * @since 2026-12-23
 */
class DeferXWorkerUnitTest {

    private static final String NOW_LITERAL = "2026-12-23T00:00:00.000000";
    private static final String PAST_LITERAL = "2020-01-01T00:00:00.000000";
    private static final String FUTURE_LITERAL = "2026-12-23T00:00:30.000000";

    /** 退避先指数倍增再封顶，最后才向上对齐到双库共同支持的毫秒刻度。 */
    @Test
    void shouldDoubleBeforeRoundingBackoffToDatabaseMillis() throws ReflectiveOperationException {
        Method compute = DeferXWorker.class.getDeclaredMethod(
                "computeBackoff", int.class, Duration.class, Duration.class);
        compute.setAccessible(true);
        Duration half = Duration.ofNanos(500_000);
        Duration minute = Duration.ofMinutes(1);
        assertThat(compute.invoke(null, 2, half, minute)).as("0.5ms × 2 不得截断为零").isEqualTo(Duration.ofMillis(1));
        assertThat(compute.invoke(null, 1, half, minute)).isEqualTo(Duration.ofMillis(1));
        assertThat(compute.invoke(null, 3, half, minute)).isEqualTo(Duration.ofMillis(2));
        assertThat(compute.invoke(null, 3, Duration.ofNanos(750_000), Duration.ofNanos(1_500_000)))
                .as("先封顶 1.5ms，再向上对齐").isEqualTo(Duration.ofMillis(2));
        assertThat(compute.invoke(null, 5, Duration.ofSeconds(10), minute)).isEqualTo(minute);
        assertThat(compute.invoke(null, Integer.MAX_VALUE, half, minute)).isEqualTo(minute);
    }

    @Test
    void shouldNotBusySpinWhenAllCandidatesFailToClaim() throws InterruptedException {
        UUID candidateId = UUID.randomUUID();
        AtomicInteger listDueCalls = new AtomicInteger();
        AtomicInteger lockCalls = new AtomicInteger();
        DataSource ds = newStubMySqlDataSource(
                () -> {
                    listDueCalls.incrementAndGet();
                    return List.of(candidateId);
                },
                () -> {
                    lockCalls.incrementAndGet();
                    throw new SQLException("simulated lock wait timeout");
                },
                () -> false
        );

        DeferXProperties props = newProperties(1, Duration.ofMillis(100), Duration.ofSeconds(1));
        DeferXWorker worker = new DeferXWorker(
                newResources(ds), new DeferXEventRegistry(), props, new DeferXEventCodec(), null);
        worker.start();
        try {
            new CountDownLatch(1).await(320, TimeUnit.MILLISECONDS);
        } finally {
            worker.stop();
        }

        assertThat(lockCalls.get())
                .as("领取失败不应 0ms 热空转，320ms / 100ms 扫描周期下调用次数应有界")
                .isBetween(1, 8);
        assertThat(listDueCalls.get()).isBetween(1, 8);
    }

    @Test
    void shouldRunIndependentDbFallbackEvenWhenRedisContinuouslyReturnsCandidates() throws InterruptedException {
        UUID redisCandidate = UUID.randomUUID();
        AtomicInteger dbDueCalls = new AtomicInteger();
        DataSource ds = newStubMySqlDataSource(
                () -> {
                    dbDueCalls.incrementAndGet();
                    return List.of();
                },
                () -> null,
                () -> false
        );
        DeferXRedisIndex alwaysDueRedis = new DeferXRedisIndex() {
            @Override
            public void enqueue(UUID taskId, long executeAtEpochMillis) {
            }

            @Override
            public List<UUID> popDue(long cutoffEpochMillis, int batch) {
                return List.of(redisCandidate);
            }

            @Override
            public void remove(UUID taskId) {
            }
        };

        DeferXProperties props = newProperties(1, Duration.ofMillis(50), Duration.ofSeconds(1));
        DeferXWorker worker = new DeferXWorker(
                newResources(ds), new DeferXEventRegistry(), props, new DeferXEventCodec(), alwaysDueRedis);
        worker.start();
        try {
            long deadline = System.nanoTime() + Duration.ofSeconds(2).toNanos();
            while (System.nanoTime() < deadline && worker.dbFallbackScanCount() < 1) {
                new CountDownLatch(1).await(20, TimeUnit.MILLISECONDS);
            }
        } finally {
            worker.stop();
        }

        assertThat(worker.redisPopCount())
                .as("Redis 路径应持续弹出候选")
                .isGreaterThanOrEqualTo(1);
        assertThat(worker.dbFallbackScanCount())
                .as("持续 Redis 流量不得饿死独立 DB 兜底扫描")
                .isGreaterThanOrEqualTo(1);
        assertThat(dbDueCalls.get()).isGreaterThanOrEqualTo(1);
    }

    @Test
    void shouldBackOffRedisDiscoveryAndRetryAfterFailureWindow() throws Exception {
        UUID redisCandidate = UUID.randomUUID();
        AtomicInteger redisPopCalls = new AtomicInteger();
        AtomicInteger dbDueCalls = new AtomicInteger();
        DataSource ds = newStubMySqlDataSource(
                () -> {
                    dbDueCalls.incrementAndGet();
                    return List.of();
                },
                () -> null,
                () -> false
        );
        DeferXRedisIndex recoveringRedis = new DeferXRedisIndex() {
            @Override
            public void enqueue(UUID taskId, long executeAtEpochMillis) {
            }

            @Override
            public List<UUID> popDue(long cutoffEpochMillis, int batch) {
                if (redisPopCalls.incrementAndGet() == 1) {
                    throw new IllegalStateException("simulated Redis blackout");
                }
                return List.of(redisCandidate);
            }

            @Override
            public void remove(UUID taskId) {
            }
        };

        DeferXProperties props = newProperties(1, null, Duration.ZERO);
        DeferXWorker worker = new DeferXWorker(
                newResources(ds), new DeferXEventRegistry(), props, new DeferXEventCodec(), recoveringRedis);
        Field nextFallback = DeferXWorker.class.getDeclaredField("nextDbFallbackNanos");
        nextFallback.setAccessible(true);
        nextFallback.setLong(worker, System.nanoTime() + Duration.ofSeconds(10).toNanos());
        Method discoverDue = DeferXWorker.class.getDeclaredMethod("discoverDue", int.class);
        discoverDue.setAccessible(true);

        assertThat(discoverDue.invoke(worker, 1)).isEqualTo(List.of());
        assertThat(discoverDue.invoke(worker, 1))
                .as("DB discovery should continue while Redis is inside its failure window")
                .isEqualTo(List.of());
        assertThat(redisPopCalls.get())
                .as("Redis discovery should stay off the hot path during its failure window")
                .isEqualTo(1);

        Thread.sleep(1_100);
        assertThat(discoverDue.invoke(worker, 1)).isEqualTo(List.of(redisCandidate));
        assertThat(redisPopCalls.get())
                .as("Redis discovery must receive a timed half-open retry")
                .isEqualTo(2);
        assertThat(dbDueCalls.get()).isGreaterThanOrEqualTo(3);
    }

    @Test
    void shouldWaitForInFlightExecutionWithinShutdownTimeoutOnStop() throws Exception {
        UUID taskId = UUID.randomUUID();
        AtomicBoolean claimedOnce = new AtomicBoolean(false);
        AtomicBoolean listenerCompleted = new AtomicBoolean(false);
        CountDownLatch listenerEntered = new CountDownLatch(1);
        DeferXEventCodec codec = new DeferXEventCodec();
        String payload = codec.encode(new TestEvent("ok"), null);

        DataSource ds = newStubMySqlDataSource(
                () -> claimedOnce.get() ? List.of() : List.of(taskId),
                () -> new StubTaskRow(taskId, "TEST_UNIT", payload,
                        claimedOnce.get() ? (short) 1 : (short) 0,
                        PAST_LITERAL, 0, 5, null, FUTURE_LITERAL),
                () -> {
                    claimedOnce.set(true);
                    return true;
                }
        );

        SlowListener listener = new SlowListener(listenerEntered, listenerCompleted);
        Method method = SlowListener.class.getMethod("onEvent", TestEvent.class);
        DeferXEventRegistry registry = new DeferXEventRegistry();
        registry.register(new DeferXEventMetadata(
                "TEST_UNIT", TestEvent.class, null, listener, "slowListener", method, false,
                5, Duration.ofSeconds(10), Duration.ofMinutes(1)));

        DeferXProperties props = newProperties(1, Duration.ofSeconds(1), Duration.ofSeconds(2));
        DeferXWorker worker = new DeferXWorker(newResources(ds), registry, props, codec, null);
        worker.start();

        assertThat(listenerEntered.await(3, TimeUnit.SECONDS))
                .as("等待测试监听进入")
                .isTrue();
        worker.stop();

        assertThat(listenerCompleted.get())
                .as("stop() 必须在 shutdownTimeout 内等待在途执行线程完成")
                .isTrue();
    }

    @Test
    void shouldNotEnterListenerWhenDecodedKeyDoesNotMatchPersistedBusinessKey() throws Exception {
        UUID taskId = UUID.randomUUID();
        AtomicBoolean claimedOnce = new AtomicBoolean(false);
        CountDownLatch listenerEntered = new CountDownLatch(1);
        DeferXEventCodec codec = new DeferXEventCodec();
        DeferXKeyDescriptor key = DeferXKeyDescriptor.forRecordComponent(
                KeyedEvent.class.getRecordComponents()[0], DeferXKeyType.LONG);
        String payload = codec.encode(new KeyedEvent(10001L), key);

        DataSource ds = newStubMySqlDataSource(
                () -> claimedOnce.get() ? List.of() : List.of(taskId),
                () -> new StubTaskRow(taskId, "C1_KEYED", payload,
                        claimedOnce.get() ? (short) 1 : (short) 0,
                        PAST_LITERAL, 0, 5, null, FUTURE_LITERAL, "10002"),
                () -> {
                    claimedOnce.set(true);
                    return true;
                }
        );

        KeyedListener listener = new KeyedListener(listenerEntered);
        DeferXEventRegistry registry = new DeferXEventRegistry();
        registry.register(new DeferXEventMetadata(
                "C1_KEYED", KeyedEvent.class, key, listener, "keyedListener",
                KeyedListener.class.getMethod("onEvent", KeyedEvent.class), false,
                5, Duration.ofSeconds(10), Duration.ofMinutes(1)));

        DeferXProperties props = newProperties(1, Duration.ofMillis(50), Duration.ofSeconds(1));
        DeferXWorker worker = new DeferXWorker(newResources(ds), registry, props, codec, null);
        worker.start();
        try {
            boolean entered = listenerEntered.await(400, TimeUnit.MILLISECONDS);
            assertThat(entered)
                    .as("JSON 键 10001 与任务行 business_key 不一致时不得进入监听")
                    .isFalse();
            assertThat(claimedOnce.get())
                    .as("任务应已被领取，失败发生在交接而非发现")
                    .isTrue();
        } finally {
            worker.stop();
        }
    }

    @Test
    void shouldNotHandoffLateClaimAfterZeroBudgetStopThenStart() throws Exception {
        UUID taskId = UUID.randomUUID();
        CountDownLatch claimEntered = new CountDownLatch(1);
        CountDownLatch releaseClaim = new CountDownLatch(1);
        CountDownLatch listenerEntered = new CountDownLatch(1);
        AtomicBoolean listed = new AtomicBoolean();
        DeferXEventCodec codec = new DeferXEventCodec();
        String payload = codec.encode(new TestEvent("ok"), null);

        DataSource ds = newPerConnectionStubDataSource(
                () -> listed.compareAndSet(false, true) ? List.of(taskId) : List.of(),
                (id) -> {
                    claimEntered.countDown();
                    if (!releaseClaim.await(5, TimeUnit.SECONDS)) {
                        throw new SQLException("领取行锁闸门超时");
                    }
                    return new StubTaskRow(taskId, "TEST_UNIT", payload, (short) 0,
                            PAST_LITERAL, 0, 5, null, FUTURE_LITERAL);
                },
                (sql, id) -> true
        );

        HoldListener listener = new HoldListener(listenerEntered, new CountDownLatch(0));
        DeferXEventRegistry registry = new DeferXEventRegistry();
        registry.register(new DeferXEventMetadata(
                "TEST_UNIT", TestEvent.class, null, listener, "holdListener",
                HoldListener.class.getMethod("onTest", TestEvent.class), false,
                5, Duration.ofSeconds(10), Duration.ofMinutes(1)));

        DeferXProperties props = newProperties(1, Duration.ofMillis(50), Duration.ZERO);
        props.getWorker().setRecoveryInterval(Duration.ofHours(1));
        DeferXWorker worker = new DeferXWorker(newResources(ds), registry, props, codec, null);
        worker.start();
        try {
            assertThat(claimEntered.await(3, TimeUnit.SECONDS))
                    .as("旧领取必须停在提交前的行锁")
                    .isTrue();
            worker.stop();
            assertThat(worker.isRunning()).as("零预算 stop 必须先关闸门").isFalse();
            worker.start();
            assertThat(worker.isRunning()).as("同实例必须能再次 start").isTrue();
            releaseClaim.countDown();
            boolean handedOff = listenerEntered.await(400, TimeUnit.MILLISECONDS);
            assertThat(handedOff)
                    .as("零预算 stop 后再 start，旧领取不得跨世代交进新执行池")
                    .isFalse();
        } finally {
            releaseClaim.countDown();
            worker.stop();
        }
    }

    @Test
    void shouldWakeClaimLoopAfterDiscardingStaleGenerationSlot() throws Exception {
        UUID taskA = UUID.randomUUID();
        UUID taskB = UUID.randomUUID();
        CountDownLatch claimAEntered = new CountDownLatch(1);
        CountDownLatch releaseClaimA = new CountDownLatch(1);
        CountDownLatch listenerA = new CountDownLatch(1);
        CountDownLatch listenerB = new CountDownLatch(1);
        AtomicBoolean listedA = new AtomicBoolean();
        AtomicBoolean listedB = new AtomicBoolean();
        DeferXEventCodec codec = new DeferXEventCodec();
        String payloadA = codec.encode(new TestEvent("a"), null);
        String payloadB = codec.encode(new TestEvent("b"), null);

        DataSource ds = newPerConnectionStubDataSource(
                () -> {
                    if (listedA.compareAndSet(false, true)) {
                        return List.of(taskA);
                    }
                    if (listedB.compareAndSet(false, true)) {
                        return List.of(taskB);
                    }
                    return List.of();
                },
                (id) -> {
                    if (taskA.equals(id)) {
                        claimAEntered.countDown();
                        if (!releaseClaimA.await(5, TimeUnit.SECONDS)) {
                            throw new SQLException("领取行锁闸门超时");
                        }
                    }
                    String payload = taskA.equals(id) ? payloadA : payloadB;
                    return new StubTaskRow(id, "TEST_UNIT", payload, (short) 0,
                            PAST_LITERAL, 0, 5, null, FUTURE_LITERAL);
                },
                (sql, id) -> true
        );

        ValueListener listener = new ValueListener(listenerA, listenerB);
        DeferXEventRegistry registry = new DeferXEventRegistry();
        registry.register(new DeferXEventMetadata(
                "TEST_UNIT", TestEvent.class, null, listener, "valueListener",
                ValueListener.class.getMethod("onTest", TestEvent.class), false,
                5, Duration.ofSeconds(10), Duration.ofMinutes(1)));

        DeferXProperties props = newProperties(1, Duration.ofMillis(50), Duration.ZERO);
        props.getWorker().setRecoveryInterval(Duration.ofHours(1));
        DeferXWorker worker = new DeferXWorker(newResources(ds), registry, props, codec, null);
        worker.start();
        try {
            assertThat(claimAEntered.await(3, TimeUnit.SECONDS))
                    .as("旧领取必须停在提交前的行锁")
                    .isTrue();
            worker.stop();
            worker.start();
            assertThat(awaitClaimLoopParkedOnSignal(Duration.ofSeconds(2)))
                    .as("新循环必须先停在 awaitSignal，再放行旧领取还槽")
                    .isTrue();
            releaseClaimA.countDown();
            assertThat(listenerA.await(400, TimeUnit.MILLISECONDS))
                    .as("旧领取仍不得跨世代交接")
                    .isFalse();
            assertThat(listenerB.await(2, TimeUnit.SECONDS))
                    .as("失配还槽后必须唤醒新循环，使其能领取另一条到期任务")
                    .isTrue();
        } finally {
            releaseClaimA.countDown();
            worker.stop();
        }
    }

    @Test
    void shouldKeepNewerClaimInFlightWhenOlderDecodeFinishesLate() throws Exception {
        UUID taskId = UUID.randomUUID();
        UUID tokenA = UUID.randomUUID();
        UUID tokenB = UUID.randomUUID();
        CountDownLatch hold = new CountDownLatch(1);
        CountDownLatch aListenerEntered = new CountDownLatch(1);
        CountDownLatch bListenerEntered = new CountDownLatch(1);
        BlockingDeserializer.entered = new CountDownLatch(1);
        BlockingDeserializer.release = new CountDownLatch(1);

        DeferXEventCodec codec = new DeferXEventCodec();
        String payloadA = codec.encode(new BlockedEvent("a"), null);
        String payloadB = codec.encode(new TestEvent("b"), null);
        DataSource ds = newStubMySqlDataSource(List::of, () -> null, () -> true);

        HoldListener blockedListener = new HoldListener(aListenerEntered, hold);
        HoldListener fastListener = new HoldListener(bListenerEntered, hold);
        DeferXEventRegistry registry = new DeferXEventRegistry();
        registry.register(new DeferXEventMetadata(
                "TEST_BLOCKED", BlockedEvent.class, null, blockedListener, "blockedListener",
                HoldListener.class.getMethod("onBlocked", BlockedEvent.class), false,
                5, Duration.ofSeconds(10), Duration.ofMinutes(1)));
        registry.register(new DeferXEventMetadata(
                "TEST_UNIT", TestEvent.class, null, fastListener, "fastListener",
                HoldListener.class.getMethod("onTest", TestEvent.class), false,
                5, Duration.ofSeconds(10), Duration.ofMinutes(1)));

        DeferXProperties props = newProperties(2, Duration.ofSeconds(1), Duration.ofSeconds(2));
        DeferXWorker worker = new DeferXWorker(newResources(ds), registry, props, codec, null);

        Class<?> claimedType = claimedTaskType();
        Method executeClaimed = DeferXWorker.class.getDeclaredMethod("executeClaimed", claimedType);
        executeClaimed.setAccessible(true);
        Object claimedA = newClaimedTask(claimedType, taskId, tokenA, "TEST_BLOCKED", payloadA);
        Object claimedB = newClaimedTask(claimedType, taskId, tokenB, "TEST_UNIT", payloadB);

        Thread threadA = new Thread(() -> {
            try {
                executeClaimed.invoke(worker, claimedA);
            } catch (Exception ex) {
                throw new IllegalStateException(ex);
            }
        }, "w02-old-claim");
        Thread threadB = new Thread(() -> {
            try {
                executeClaimed.invoke(worker, claimedB);
            } catch (Exception ex) {
                throw new IllegalStateException(ex);
            }
        }, "w02-new-claim");
        threadA.setDaemon(true);
        threadB.setDaemon(true);
        threadA.start();

        assertThat(BlockingDeserializer.entered.await(3, TimeUnit.SECONDS))
                .as("旧领取必须停在解码")
                .isTrue();
        threadB.start();
        assertThat(bListenerEntered.await(3, TimeUnit.SECONDS))
                .as("新领取必须完成解码并进入监听")
                .isTrue();
        assertThat(inFlightClaimToken(worker, taskId))
                .as("新领取登记后，续租表必须是新 token")
                .isEqualTo(tokenB);

        BlockingDeserializer.release.countDown();
        assertThat(aListenerEntered.await(3, TimeUnit.SECONDS))
                .as("旧领取解码结束后进入监听")
                .isTrue();
        assertThat(inFlightClaimToken(worker, taskId))
                .as("旧领取迟到登记不得覆盖新领取的续租表项")
                .isEqualTo(tokenB);

        hold.countDown();
        threadA.join(TimeUnit.SECONDS.toMillis(2));
        threadB.join(TimeUnit.SECONDS.toMillis(2));
    }

    @Test
    void shouldRenewUnblockedTaskWhileSiblingRenewWaitsOnRowLock() throws Exception {
        UUID taskA = UUID.randomUUID();
        UUID taskB = UUID.randomUUID();
        CountDownLatch listenersEntered = new CountDownLatch(2);
        CountDownLatch holdListeners = new CountDownLatch(1);
        CountDownLatch aRenewBlocked = new CountDownLatch(1);
        CountDownLatch releaseALock = new CountDownLatch(1);
        AtomicInteger bRenewLocks = new AtomicInteger();
        AtomicBoolean listed = new AtomicBoolean();
        Map<UUID, StubTaskRow> rows = new ConcurrentHashMap<>();
        DeferXEventCodec codec = new DeferXEventCodec();
        String payload = codec.encode(new TestEvent("ok"), null);
        rows.put(taskA, new StubTaskRow(taskA, "TEST_UNIT", payload, (short) 0,
                PAST_LITERAL, 0, 5, null, FUTURE_LITERAL));
        rows.put(taskB, new StubTaskRow(taskB, "TEST_UNIT", payload, (short) 0,
                PAST_LITERAL, 0, 5, null, FUTURE_LITERAL));

        DataSource ds = newPerConnectionStubDataSource(
                () -> listed.compareAndSet(false, true) ? List.of(taskA, taskB) : List.of(),
                (id) -> {
                    StubTaskRow row = rows.get(id);
                    if (row != null && row.status() == 1 && id.equals(taskA) && listenersEntered.getCount() == 0) {
                        aRenewBlocked.countDown();
                        if (!releaseALock.await(5, TimeUnit.SECONDS)) {
                            throw new SQLException("A 行锁闸门超时");
                        }
                    }
                    if (row != null && row.status() == 1 && id.equals(taskB) && aRenewBlocked.getCount() == 0) {
                        bRenewLocks.incrementAndGet();
                    }
                    return row;
                },
                (sql, id) -> {
                    if (sql.contains("ATTEMPTS") && id != null) {
                        StubTaskRow prev = rows.get(id);
                        if (prev != null) {
                            rows.put(id, new StubTaskRow(prev.id(), prev.eventType(), prev.payload(), (short) 1,
                                    prev.executeAt(), prev.attempts() + 1, prev.maxAttempts(),
                                    UUID.randomUUID(), FUTURE_LITERAL));
                        }
                        return true;
                    }
                    return true;
                }
        );

        HoldListener listener = new HoldListener(listenersEntered, holdListeners);
        DeferXEventRegistry registry = new DeferXEventRegistry();
        registry.register(new DeferXEventMetadata(
                "TEST_UNIT", TestEvent.class, null, listener, "holdListener",
                HoldListener.class.getMethod("onTest", TestEvent.class), false,
                5, Duration.ofSeconds(10), Duration.ofMinutes(1)));

        DeferXProperties props = newProperties(2, Duration.ofSeconds(1), Duration.ofSeconds(2));
        props.getWorker().setRecoveryInterval(Duration.ofHours(1));
        props.getExecution().setRenewInterval(Duration.ofMillis(40));
        props.getExecution().setLeaseDuration(Duration.ofSeconds(30));
        DeferXWorker worker = new DeferXWorker(newResources(ds), registry, props, codec, null);
        worker.start();
        try {
            assertThat(listenersEntered.await(3, TimeUnit.SECONDS))
                    .as("两个任务都必须进入监听")
                    .isTrue();
            assertThat(aRenewBlocked.await(3, TimeUnit.SECONDS))
                    .as("任务 A 的续租必须撞上被阻塞的行锁")
                    .isTrue();
            long deadline = System.nanoTime() + Duration.ofMillis(400).toNanos();
            while (System.nanoTime() < deadline && bRenewLocks.get() < 1) {
                new CountDownLatch(1).await(20, TimeUnit.MILLISECONDS);
            }
            assertThat(bRenewLocks.get())
                    .as("A 的续租阻塞不得阻止 B 取得续租行锁")
                    .isGreaterThanOrEqualTo(1);
        } finally {
            releaseALock.countDown();
            holdListeners.countDown();
            worker.stop();
        }
    }

    /**
     * 轮询直到领取循环线程栈停在 {@code awaitSignal}，锁住「新世代已满载等槽」再放行旧领取。
     */
    private static boolean awaitClaimLoopParkedOnSignal(Duration timeout) throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            for (Map.Entry<Thread, StackTraceElement[]> entry : Thread.getAllStackTraces().entrySet()) {
                if (!"deferx-worker".equals(entry.getKey().getName())) {
                    continue;
                }
                for (StackTraceElement frame : entry.getValue()) {
                    if (DeferXWorker.class.getName().equals(frame.getClassName())
                            && "awaitSignal".equals(frame.getMethodName())) {
                        return true;
                    }
                }
            }
            TimeUnit.MILLISECONDS.sleep(10);
        }
        return false;
    }

    private static DeferXProperties newProperties(int concurrency, Duration scanInterval, Duration shutdownTimeout) {
        DeferXProperties props = new DeferXProperties();
        props.getWorker().setEnabled(true);
        props.getWorker().setConcurrency(concurrency);
        props.getWorker().setScanInterval(scanInterval);
        props.getWorker().setShutdownTimeout(shutdownTimeout);
        return props;
    }

    private static DeferXJdbcResources newResources(DataSource ds) {
        return new DeferXJdbcResources(
                "stubDs", ds, ds, "stubTm", new DataSourceTransactionManager(ds), DeferXDatabaseDialect.MYSQL);
    }

    @FunctionalInterface
    interface SqlSupplier<T> {
        T get() throws SQLException;
    }

    record StubTaskRow(
            UUID id,
            String eventType,
            String payload,
            short status,
            String executeAt,
            int attempts,
            int maxAttempts,
            UUID claimToken,
            String leaseUntil,
            String businessKey
    ) {
        StubTaskRow(
                UUID id,
                String eventType,
                String payload,
                short status,
                String executeAt,
                int attempts,
                int maxAttempts,
                UUID claimToken,
                String leaseUntil) {
            this(id, eventType, payload, status, executeAt, attempts, maxAttempts, claimToken, leaseUntil, null);
        }
    }

    @DeferXType("TEST_UNIT")
    record TestEvent(String value) {
    }

    @DeferXType("C1_KEYED")
    private record KeyedEvent(@DeferXKey long orderId) {
    }

    private static final class KeyedListener {
        private final CountDownLatch entered;

        private KeyedListener(CountDownLatch entered) {
            this.entered = entered;
        }

        public void onEvent(KeyedEvent event) {
            entered.countDown();
        }
    }

    public static class SlowListener {
        private final CountDownLatch entered;
        private final AtomicBoolean completed;

        SlowListener(CountDownLatch entered, AtomicBoolean completed) {
            this.entered = entered;
            this.completed = completed;
        }

        @DeferXListener
        public void onEvent(TestEvent event) {
            entered.countDown();
            try {
                new CountDownLatch(1).await(200, TimeUnit.MILLISECONDS);
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
            }
            completed.set(true);
        }
    }

    /** 双向 cause 合法；首条任务必须完成回写并释放唯一执行槽，不能依赖过期恢复。 */
    @Test
    void shouldWriteRetryAndReleaseOnlySlotAfterCyclicCause() throws Exception {
        UUID first = UUID.randomUUID();
        UUID second = UUID.randomUUID();
        AtomicInteger scans = new AtomicInteger();
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch retryWritten = new CountDownLatch(1);
        CountDownLatch next = new CountDownLatch(1);
        DeferXEventCodec codec = new DeferXEventCodec();
        CyclicFailureListener listener = new CyclicFailureListener(entered, next);
        DataSource ds = newPerConnectionStubDataSource(
                () -> switch (scans.getAndIncrement()) {
                    case 0 -> List.of(first);
                    case 1 -> List.of(second);
                    default -> List.of();
                },
                id -> {
                    // 监听进入后，行锁读取必须返回本轮真实 token，否则会被租约栅栏拒绝。
                    boolean processing = first.equals(id) && entered.getCount() == 0;
                    UUID token = null;
                    if (processing) {
                        try {
                            token = inFlightClaimToken(listener.worker, id);
                        } catch (Exception ex) {
                            throw new SQLException("读取测试领取标识失败", ex);
                        }
                    }
                    String payload = codec.encode(new TestEvent(first.equals(id) ? "a" : "b"), null);
                    return new StubTaskRow(id, "TEST_UNIT", payload, (short) (processing ? 1 : 0),
                            PAST_LITERAL, processing ? 1 : 0, 5, token, FUTURE_LITERAL);
                },
                (sql, id) -> {
                    if (first.equals(id) && sql.contains("LAST_ERROR = ?") && sql.contains("EXECUTE_AT = ?")
                            && sql.contains("`STATUS` = 0")) {
                        retryWritten.countDown();
                    }
                    return true;
                });
        DeferXEventRegistry registry = new DeferXEventRegistry();
        registry.register(new DeferXEventMetadata(
                "TEST_UNIT", TestEvent.class, null, listener, "cyclicFailureListener",
                CyclicFailureListener.class.getMethod("onTest", TestEvent.class), false,
                5, Duration.ofSeconds(10), Duration.ofMinutes(1)));
        DeferXProperties props = newProperties(1, Duration.ofMillis(50), Duration.ZERO);
        props.getWorker().setRecoveryInterval(Duration.ofHours(1));
        DeferXWorker worker = new DeferXWorker(newResources(ds), registry, props, codec, null);
        listener.worker = worker;
        worker.start();
        try {
            assertThat(entered.await(3, TimeUnit.SECONDS)).as("首条任务进入异常监听").isTrue();
            assertThat(retryWritten.await(2, TimeUnit.SECONDS)).as("环形 cause 应按普通失败写回 PENDING").isTrue();
            assertThat(next.await(2, TimeUnit.SECONDS)).as("单槽 Worker 应继续执行下一条任务").isTrue();
        } finally {
            worker.stop();
        }
    }

    public static class CyclicFailureListener {
        private final CountDownLatch entered;
        private final CountDownLatch next;
        private DeferXWorker worker;

        CyclicFailureListener(CountDownLatch entered, CountDownLatch next) {
            this.entered = entered;
            this.next = next;
        }

        @DeferXListener
        public void onTest(TestEvent event) {
            if ("a".equals(event.value())) {
                RuntimeException first = new RuntimeException("first");
                first.initCause(new RuntimeException("second", first));
                entered.countDown();
                throw first;
            }
            next.countDown();
        }
    }

    public static class ValueListener {
        private final CountDownLatch aEntered;
        private final CountDownLatch bEntered;

        ValueListener(CountDownLatch aEntered, CountDownLatch bEntered) {
            this.aEntered = aEntered;
            this.bEntered = bEntered;
        }

        @DeferXListener
        public void onTest(TestEvent event) {
            if ("a".equals(event.value())) {
                aEntered.countDown();
            } else if ("b".equals(event.value())) {
                bEntered.countDown();
            }
        }
    }

    public static class HoldListener {
        private final CountDownLatch entered;
        private final CountDownLatch hold;

        HoldListener(CountDownLatch entered, CountDownLatch hold) {
            this.entered = entered;
            this.hold = hold;
        }

        @DeferXListener
        public void onTest(TestEvent event) {
            awaitHold();
        }

        @DeferXListener
        public void onBlocked(BlockedEvent event) {
            awaitHold();
        }

        private void awaitHold() {
            entered.countDown();
            try {
                if (!hold.await(5, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("监听闸门超时");
                }
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
            }
        }
    }

    @DeferXType("TEST_BLOCKED")
    @JsonDeserialize(using = BlockingDeserializer.class)
    record BlockedEvent(String value) {
    }

    public static final class BlockingDeserializer extends JsonDeserializer<BlockedEvent> {
        static volatile CountDownLatch entered = new CountDownLatch(1);
        static volatile CountDownLatch release = new CountDownLatch(1);

        @Override
        public BlockedEvent deserialize(JsonParser p, DeserializationContext ctxt) throws IOException {
            entered.countDown();
            try {
                if (!release.await(5, TimeUnit.SECONDS)) {
                    throw new IOException("解码闸门超时");
                }
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                throw new IOException("解码闸门中断", ex);
            }
            ctxt.readTree(p);
            return new BlockedEvent("ok");
        }
    }

    private static Class<?> claimedTaskType() {
        for (Class<?> nested : DeferXWorker.class.getDeclaredClasses()) {
            if ("ClaimedTask".equals(nested.getSimpleName())) {
                return nested;
            }
        }
        throw new IllegalStateException("找不到 ClaimedTask");
    }

    private static Object newClaimedTask(
            Class<?> claimedType, UUID taskId, UUID token, String eventType, String payload) throws Exception {
        Constructor<?> ctor = claimedType.getDeclaredConstructor(
                UUID.class, UUID.class, String.class, String.class, String.class, int.class, int.class);
        ctor.setAccessible(true);
        return ctor.newInstance(taskId, token, eventType, payload, null, 1, 5);
    }

    private static UUID inFlightClaimToken(DeferXWorker worker, UUID taskId) throws Exception {
        Field field = DeferXWorker.class.getDeclaredField("inFlight");
        field.setAccessible(true);
        @SuppressWarnings("unchecked")
        Map<UUID, Object> inFlight = (Map<UUID, Object>) field.get(worker);
        Object claimed = inFlight.get(taskId);
        assertThat(claimed).as("续租表必须已登记 taskId=%s", taskId).isNotNull();
        Method token = claimed.getClass().getDeclaredMethod("claimToken");
        token.setAccessible(true);
        return (UUID) token.invoke(claimed);
    }

    @FunctionalInterface
    interface LockById {
        StubTaskRow lock(UUID id) throws SQLException, InterruptedException;
    }

    @FunctionalInterface
    interface UpdateBySql {
        boolean update(String sql, UUID id) throws SQLException;
    }

    private static DataSource newPerConnectionStubDataSource(
            SqlSupplier<List<UUID>> listDueSupplier, LockById lockById, UpdateBySql updateBySql) {
        return (DataSource) Proxy.newProxyInstance(
                DataSource.class.getClassLoader(),
                new Class<?>[]{DataSource.class},
                (p, m, a) -> switch (m.getName()) {
                    case "getConnection" -> newLockAwareConnection(listDueSupplier, lockById, updateBySql);
                    case "toString" -> "UnitStubPerConnectionDataSource";
                    case "hashCode" -> System.identityHashCode(p);
                    case "equals" -> p == a[0];
                    default -> defaultReturn(m.getReturnType());
                }
        );
    }

    private static Connection newLockAwareConnection(
            SqlSupplier<List<UUID>> listDueSupplier, LockById lockById, UpdateBySql updateBySql) {
        return (Connection) Proxy.newProxyInstance(
                Connection.class.getClassLoader(),
                new Class<?>[]{Connection.class},
                (p, m, a) -> switch (m.getName()) {
                    case "createStatement" -> newStatementProxy();
                    case "prepareStatement" -> newLockAwarePreparedStatement(
                            String.valueOf(a[0]), listDueSupplier, lockById, updateBySql);
                    case "getAutoCommit" -> true;
                    case "isClosed" -> false;
                    case "close", "commit", "rollback", "setAutoCommit" -> null;
                    case "toString" -> "UnitStubLockAwareConnection";
                    default -> defaultReturn(m.getReturnType());
                }
        );
    }

    private static PreparedStatement newLockAwarePreparedStatement(
            String sql,
            SqlSupplier<List<UUID>> listDueSupplier,
            LockById lockById,
            UpdateBySql updateBySql) {
        String upper = sql.toUpperCase(Locale.ROOT);
        // 只记录 WHERE id 的参数。回写时其后还会绑定同为 16 字节的 claim_token。
        int whereId = upper.indexOf("WHERE ID = ?");
        int idIndex = whereId < 0 ? -1 : 1 + (int) upper.substring(0, whereId).chars().filter(c -> c == '?').count();
        byte[][] boundId = {null};
        return (PreparedStatement) Proxy.newProxyInstance(
                PreparedStatement.class.getClassLoader(),
                new Class<?>[]{PreparedStatement.class},
                (p, m, a) -> switch (m.getName()) {
                    case "setBytes" -> {
                        if (a.length >= 2 && Integer.valueOf(idIndex).equals(a[0])
                                && a[1] instanceof byte[] bytes && bytes.length == 16) {
                            boundId[0] = bytes;
                        }
                        yield null;
                    }
                    case "executeQuery" -> {
                        if (upper.contains("FOR UPDATE")) {
                            StubTaskRow row = lockById.lock(boundId[0] == null ? null : bytesToUuid(boundId[0]));
                            yield row == null ? emptyResultSet() : lockedRowResultSet(row);
                        }
                        if (upper.contains("LEASE_UNTIL") && upper.contains("STATUS")) {
                            yield emptyResultSet();
                        }
                        yield dueIdsResultSet(listDueSupplier.get());
                    }
                    case "executeUpdate" -> updateBySql.update(
                            upper, boundId[0] == null ? null : bytesToUuid(boundId[0])) ? 1 : 0;
                    case "close" -> null;
                    case "isClosed" -> false;
                    default -> defaultReturn(m.getReturnType());
                }
        );
    }

    private static UUID bytesToUuid(byte[] bytes) {
        ByteBuffer buf = ByteBuffer.wrap(bytes);
        return new UUID(buf.getLong(), buf.getLong());
    }

    private static DataSource newStubMySqlDataSource(
            SqlSupplier<List<UUID>> listDueSupplier,
            SqlSupplier<StubTaskRow> lockSupplier,
            SqlSupplier<Boolean> updateSuccessSupplier) {
        Connection conn = (Connection) Proxy.newProxyInstance(
                Connection.class.getClassLoader(),
                new Class<?>[]{Connection.class},
                (p, m, a) -> switch (m.getName()) {
                    case "createStatement" -> newStatementProxy();
                    case "prepareStatement" -> newPreparedStatementProxy(
                            String.valueOf(a[0]), listDueSupplier, lockSupplier, updateSuccessSupplier);
                    case "getAutoCommit" -> true;
                    case "isClosed" -> false;
                    case "close", "commit", "rollback", "setAutoCommit" -> null;
                    case "toString" -> "UnitStubConnection";
                    default -> defaultReturn(m.getReturnType());
                }
        );
        return (DataSource) Proxy.newProxyInstance(
                DataSource.class.getClassLoader(),
                new Class<?>[]{DataSource.class},
                (p, m, a) -> switch (m.getName()) {
                    case "getConnection" -> conn;
                    case "toString" -> "UnitStubDataSource";
                    case "hashCode" -> System.identityHashCode(p);
                    case "equals" -> p == a[0];
                    default -> defaultReturn(m.getReturnType());
                }
        );
    }

    private static Statement newStatementProxy() {
        return (Statement) Proxy.newProxyInstance(
                Statement.class.getClassLoader(),
                new Class<?>[]{Statement.class},
                (p, m, a) -> switch (m.getName()) {
                    case "executeQuery" -> {
                        String sql = String.valueOf(a[0]).toUpperCase(Locale.ROOT);
                        if (sql.contains("UTC_TIMESTAMP")) {
                            yield singleNowResultSet();
                        }
                        yield emptyResultSet();
                    }
                    case "close" -> null;
                    case "isClosed" -> false;
                    default -> defaultReturn(m.getReturnType());
                }
        );
    }

    private static PreparedStatement newPreparedStatementProxy(
            String sql,
            SqlSupplier<List<UUID>> listDueSupplier,
            SqlSupplier<StubTaskRow> lockSupplier,
            SqlSupplier<Boolean> updateSuccessSupplier) {
        String upper = sql.toUpperCase(Locale.ROOT);
        return (PreparedStatement) Proxy.newProxyInstance(
                PreparedStatement.class.getClassLoader(),
                new Class<?>[]{PreparedStatement.class},
                (p, m, a) -> switch (m.getName()) {
                    case "executeQuery" -> {
                        if (upper.contains("FOR UPDATE")) {
                            StubTaskRow row = lockSupplier.get();
                            yield row == null ? emptyResultSet() : lockedRowResultSet(row);
                        }
                        yield dueIdsResultSet(listDueSupplier.get());
                    }
                    case "executeUpdate" -> updateSuccessSupplier.get() ? 1 : 0;
                    case "close" -> null;
                    case "isClosed" -> false;
                    default -> defaultReturn(m.getReturnType());
                }
        );
    }

    private static ResultSet singleNowResultSet() {
        boolean[] moved = {false};
        return (ResultSet) Proxy.newProxyInstance(
                ResultSet.class.getClassLoader(),
                new Class<?>[]{ResultSet.class},
                (p, m, a) -> switch (m.getName()) {
                    case "next" -> !moved[0] && (moved[0] = true);
                    case "getString" -> NOW_LITERAL;
                    case "close" -> null;
                    default -> defaultReturn(m.getReturnType());
                }
        );
    }

    private static ResultSet dueIdsResultSet(List<UUID> ids) {
        int[] index = {-1};
        return (ResultSet) Proxy.newProxyInstance(
                ResultSet.class.getClassLoader(),
                new Class<?>[]{ResultSet.class},
                (p, m, a) -> switch (m.getName()) {
                    case "next" -> ++index[0] < ids.size();
                    case "getBytes" -> uuidToBytes(ids.get(index[0]));
                    case "close" -> null;
                    default -> defaultReturn(m.getReturnType());
                }
        );
    }

    private static ResultSet lockedRowResultSet(StubTaskRow row) {
        boolean[] moved = {false};
        return (ResultSet) Proxy.newProxyInstance(
                ResultSet.class.getClassLoader(),
                new Class<?>[]{ResultSet.class},
                (p, m, a) -> switch (m.getName()) {
                    case "next" -> !moved[0] && (moved[0] = true);
                    case "getBytes" -> {
                        String col = String.valueOf(a[0]);
                        yield switch (col) {
                            case "id" -> uuidToBytes(row.id());
                            case "event_type" -> row.eventType().getBytes(StandardCharsets.UTF_8);
                            case "claim_token" -> row.claimToken() == null ? null : uuidToBytes(row.claimToken());
                            default -> null;
                        };
                    }
                    case "getString" -> {
                        String col = String.valueOf(a[0]);
                        yield switch (col) {
                            case "payload" -> row.payload();
                            case "business_key" -> row.businessKey();
                            case "execute_at" -> row.executeAt();
                            case "lease_until" -> row.leaseUntil();
                            default -> null;
                        };
                    }
                    case "getShort" -> row.status();
                    case "getInt" -> "attempts".equals(String.valueOf(a[0])) ? row.attempts() : row.maxAttempts();
                    case "close" -> null;
                    default -> defaultReturn(m.getReturnType());
                }
        );
    }

    private static ResultSet emptyResultSet() {
        return (ResultSet) Proxy.newProxyInstance(
                ResultSet.class.getClassLoader(),
                new Class<?>[]{ResultSet.class},
                (p, m, a) -> switch (m.getName()) {
                    case "next", "isClosed" -> false;
                    case "close" -> null;
                    default -> defaultReturn(m.getReturnType());
                }
        );
    }

    private static byte[] uuidToBytes(UUID uuid) {
        ByteBuffer buf = ByteBuffer.allocate(16);
        buf.putLong(uuid.getMostSignificantBits());
        buf.putLong(uuid.getLeastSignificantBits());
        return buf.array();
    }

    private static Object defaultReturn(Class<?> type) {
        if (!type.isPrimitive()) {
            return null;
        }
        if (type == boolean.class) return false;
        if (type == int.class) return 0;
        if (type == long.class) return 0L;
        if (type == short.class) return (short) 0;
        if (type == byte.class) return (byte) 0;
        if (type == double.class) return 0.0d;
        if (type == float.class) return 0.0f;
        if (type == char.class) return '\0';
        return null;
    }
}
