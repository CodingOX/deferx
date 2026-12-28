package io.github.codingox.deferx.internal.worker;

import io.github.codingox.deferx.DeferXListener;
import io.github.codingox.deferx.DeferXType;
import io.github.codingox.deferx.autoconfigure.DeferXProperties;
import io.github.codingox.deferx.internal.event.DeferXEventCodec;
import io.github.codingox.deferx.internal.event.DeferXEventMetadata;
import io.github.codingox.deferx.internal.event.DeferXEventRegistry;
import io.github.codingox.deferx.internal.redis.DeferXRedisIndex;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.DbOperation;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.DbOutcomeKind;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.DiscoveryEvent;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.DiscoverySource;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.HandoffEvent;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.HandoffOutcome;
import io.github.codingox.deferx.internal.worker.WorkerLeaseStore.ClaimedRow;
import io.github.codingox.deferx.internal.worker.WorkerLeaseStore.SuccessWrite;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 针对 P1-1（续租定时器取消与队列清理）、P1-5（关停后世代复核不进监听）、
 * P1-6（单槽固定队头锁超时避让与定期回探）及锁冷却截断不误标 {@code REDIS_HEAD_DUE} 的专项 L1 单元测试。
 *
 * @author CodingOX
 * @since 2026-12-28
 */
class DeferXWorkerHardeningUnitTest {

    @Test
    void shouldCancelRenewFutureAndClearQueueImmediatelyAfterShortTaskCompletes() throws Exception {
        UUID taskId = UUID.randomUUID();
        String largePayload = "{\"value\":\"" + "x".repeat(64 * 1024) + "\"}";
        AtomicBoolean claimed = new AtomicBoolean(false);
        CountDownLatch successCommitted = new CountDownLatch(1);
        AtomicInteger listenerCalls = new AtomicInteger();

        FakeWorkerLeaseStore store = new FakeWorkerLeaseStore()
                .onListDueIds(limit -> claimed.get() ? List.of() : List.of(taskId))
                .onClaim((id, token, lease, max) -> {
                    if (!claimed.compareAndSet(false, true)) {
                        return FakeWorkerLeaseStore.refused(DbOperation.CLAIM, id, token, "HARDENING_EVENT", "claimed");
                    }
                    return FakeWorkerLeaseStore.committed(DbOperation.CLAIM, id, token,
                            new ClaimedRow(id, token, "HARDENING_EVENT", largePayload, null, 1, 3),
                            "HARDENING_EVENT");
                })
                .onCompleteSuccess((id, token) -> {
                    successCommitted.countDown();
                    return FakeWorkerLeaseStore.committed(DbOperation.COMPLETE_SUCCESS, id, token,
                            new SuccessWrite(Instant.parse("2026-12-28T00:00:00Z"), Instant.parse("2026-12-28T00:00:01Z")),
                            "HARDENING_EVENT");
                });

        DeferXWorker worker = newWorker(
                store,
                registryFor(event -> listenerCalls.incrementAndGet()),
                null,
                1,
                Duration.ofMillis(30),
                Duration.ofSeconds(10),
                Duration.ofSeconds(5));

        worker.start();
        try {
            assertThat(successCommitted.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(listenerCalls.get()).isEqualTo(1);
            assertThat(store.successCalls()).hasSize(1);

            Field renewField = DeferXWorker.class.getDeclaredField("renewScheduler");
            renewField.setAccessible(true);
            ScheduledThreadPoolExecutor renewExecutor = (ScheduledThreadPoolExecutor) renewField.get(worker);
            assertThat(renewExecutor.getRemoveOnCancelPolicy()).isTrue();

            long queueDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
            while (!renewExecutor.getQueue().isEmpty() && System.nanoTime() < queueDeadline) {
                Thread.sleep(10L);
            }
            assertThat(renewExecutor.getQueue())
                    .as("短任务完成后必须立即取消并从续租延迟队列移除，不得滞留到下一次 renew-interval")
                    .isEmpty();
        } finally {
            worker.stop();
        }
    }

    @Test
    void shouldSkipListenerEntryWhenShutdownOrRestartOccursBeforeHandoff() throws Exception {
        UUID taskId = UUID.randomUUID();
        AtomicBoolean claimed = new AtomicBoolean(false);
        CountDownLatch enteredBeforeHandoff = new CountDownLatch(1);
        CountDownLatch releaseBeforeHandoff = new CountDownLatch(1);
        AtomicInteger listenerCalls = new AtomicInteger();
        List<HandoffEvent> handoffEvents = new CopyOnWriteArrayList<>();

        FakeWorkerLeaseStore store = new FakeWorkerLeaseStore()
                .onListDueIds(limit -> claimed.get() ? List.of() : List.of(taskId))
                .onClaim((id, token, lease, max) -> {
                    if (!claimed.compareAndSet(false, true)) {
                        return FakeWorkerLeaseStore.refused(DbOperation.CLAIM, id, token, "HARDENING_EVENT", "claimed");
                    }
                    return FakeWorkerLeaseStore.committed(DbOperation.CLAIM, id, token,
                            new ClaimedRow(id, token, "HARDENING_EVENT", "{\"value\":\"shutdown-race\"}", null, 1, 3),
                            "HARDENING_EVENT");
                });

        // 零预算关停，模拟停机超时后甚至立刻重启新世代的极端交错
        DeferXWorker worker = newWorker(
                store,
                registryFor(event -> listenerCalls.incrementAndGet()),
                null,
                1,
                Duration.ofMillis(30),
                Duration.ofSeconds(10),
                Duration.ZERO);

        worker.setDiagnosticObserver(new WorkerDiagnostics.WorkerDiagnosticObserver() {
            @Override
            public void onBeforeHandoff(UUID id, UUID claimToken, String eventType) {
                if (taskId.equals(id)) {
                    enteredBeforeHandoff.countDown();
                    try {
                        releaseBeforeHandoff.await(5, TimeUnit.SECONDS);
                    } catch (InterruptedException ex) {
                        Thread.currentThread().interrupt();
                    }
                }
            }

            @Override
            public void onHandoff(HandoffEvent event) {
                handoffEvents.add(event);
            }
        });

        worker.start();
        try {
            assertThat(enteredBeforeHandoff.await(5, TimeUnit.SECONDS)).isTrue();
            // 任务已领取并提交执行池、停在监听接手点之前；此时关停并立即重启新世代
            worker.stop();
            worker.start();
            releaseBeforeHandoff.countDown();

            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
            while (handoffEvents.stream().noneMatch(e -> e.outcome() == HandoffOutcome.SKIPPED_SHUTDOWN)
                    && System.nanoTime() < deadline) {
                Thread.sleep(10L);
            }
            assertThat(handoffEvents)
                    .anySatisfy(e -> {
                        assertThat(e.taskId()).isEqualTo(taskId);
                        assertThat(e.outcome()).isEqualTo(HandoffOutcome.SKIPPED_SHUTDOWN);
                    });
            assertThat(listenerCalls.get())
                    .as("旧世代任务在关停/重启后恢复交接时必须被世代临界区拦截，绝不首次进入业务监听")
                    .isZero();
        } finally {
            releaseBeforeHandoff.countDown();
            worker.stop();
        }
    }

    @Test
    void shouldBackoffLockedHeadTaskAndProcessSubsequentTasksOnSingleSlot() throws Exception {
        UUID lockedHeadId = UUID.fromString("01900000-0000-7000-8000-000000000001");
        UUID healthySecondId = UUID.fromString("01900000-0000-7000-8000-000000000002");
        AtomicBoolean headLocked = new AtomicBoolean(true);
        AtomicBoolean headDone = new AtomicBoolean(false);
        AtomicBoolean secondDone = new AtomicBoolean(false);
        CountDownLatch secondExecuted = new CountDownLatch(1);
        CountDownLatch headExecutedAfterUnlock = new CountDownLatch(1);

        FakeWorkerLeaseStore store = new FakeWorkerLeaseStore()
                .onListDueIds(limit -> {
                    java.util.ArrayList<UUID> ids = new java.util.ArrayList<>();
                    if (!headDone.get()) {
                        ids.add(lockedHeadId);
                    }
                    if (!secondDone.get()) {
                        ids.add(healthySecondId);
                    }
                    return ids.subList(0, Math.min(limit, ids.size()));
                })
                .onClaim((id, token, lease, max) -> {
                    if (lockedHeadId.equals(id)) {
                        if (headLocked.get()) {
                            return FakeWorkerLeaseStore.failed(
                                    DbOperation.CLAIM, id, token, DbOutcomeKind.DB_LOCK_OR_SQL_FAILED,
                                    false, new IllegalStateException("simulated row lock wait timeout"), "HARDENING_EVENT");
                        }
                        if (headDone.compareAndSet(false, true)) {
                            return FakeWorkerLeaseStore.committed(DbOperation.CLAIM, id, token,
                                    new ClaimedRow(id, token, "HARDENING_EVENT", "{\"value\":\"head\"}", null, 1, 3),
                                    "HARDENING_EVENT");
                        }
                    } else if (healthySecondId.equals(id) && secondDone.compareAndSet(false, true)) {
                        return FakeWorkerLeaseStore.committed(DbOperation.CLAIM, id, token,
                                new ClaimedRow(id, token, "HARDENING_EVENT", "{\"value\":\"second\"}", null, 1, 3),
                                "HARDENING_EVENT");
                    }
                    return FakeWorkerLeaseStore.refused(DbOperation.CLAIM, id, token, "HARDENING_EVENT", "done");
                });

        // 单执行槽（concurrency=1）+ 短扫描间隔（40ms -> 冷却 120ms），验证先跳过锁超时队头消费第二条，再自动回探队头
        DeferXWorker worker = newWorker(
                store,
                registryFor(event -> {
                    if ("second".equals(event.value())) {
                        secondExecuted.countDown();
                    } else if ("head".equals(event.value())) {
                        headExecutedAfterUnlock.countDown();
                    }
                }),
                null,
                1,
                Duration.ofMillis(40),
                Duration.ofSeconds(10),
                Duration.ofSeconds(5));

        worker.start();
        try {
            assertThat(secondExecuted.await(5, TimeUnit.SECONDS))
                    .as("队头持续锁超时时，单执行槽 Worker 必须短期避让队头并消费后续无锁任务")
                    .isTrue();
            assertThat(headExecutedAfterUnlock.getCount()).isEqualTo(1);

            // 释放队头锁后，等待冷却过期自动回到队头消费
            headLocked.set(false);
            assertThat(headExecutedAfterUnlock.await(5, TimeUnit.SECONDS))
                    .as("短期避让到期后必须定期回探队头并成功消费")
                    .isTrue();
        } finally {
            worker.stop();
        }
    }

    @Test
    void shouldNotLabelLockCooldownTruncatedWaitAsRedisHeadDue() throws Exception {
        UUID lockedTaskId = UUID.randomUUID();
        AtomicInteger redisPopCount = new AtomicInteger();
        AtomicBoolean cooldownRecorded = new AtomicBoolean(false);
        long[] cooldownRecordedNanos = {0L};
        AtomicBoolean readyForTruncatedIdle = new AtomicBoolean(false);
        AtomicBoolean sawTruncatedIdle = new AtomicBoolean(false);
        CountDownLatch cooldownIdleExited = new CountDownLatch(1);
        CountDownLatch redisDiscoveryAfterCooldown = new CountDownLatch(1);
        List<DiscoveryEvent> redisDiscoveriesAfterCooldown = new CopyOnWriteArrayList<>();

        // scanInterval=400ms -> 锁冷却窗口 1200ms。
        // 第 1 次 popDue 返回 lockedTaskId -> claim 锁超时记入 1200ms 冷却；
        // 第 2 次 popDue 在冷却仅剩 ~150ms 时返回空 -> discoverDue 将 nextDbFallbackNanos 重置为 now+400ms；
        // 随后 waitForNextHead 拿到 300ms 后的 Redis 队头（300ms <= 400ms，因此 basePlan.headDueBounded()==true），
        // 紧接着 capIdlePlanByLockCooldown 将等待截短到 ~150ms，验证醒来后绝不误标为 REDIS_HEAD_DUE。
        FakeWorkerLeaseStore store = new FakeWorkerLeaseStore()
                .onListDueIds(limit -> List.of())
                .onClaim((id, token, lease, max) -> {
                    if (cooldownRecorded.compareAndSet(false, true)) {
                        cooldownRecordedNanos[0] = System.nanoTime();
                        return FakeWorkerLeaseStore.failed(
                                DbOperation.CLAIM, id, token, DbOutcomeKind.DB_LOCK_OR_SQL_FAILED,
                                false, new IllegalStateException("lock timeout"), "HARDENING_EVENT");
                    }
                    return FakeWorkerLeaseStore.refused(DbOperation.CLAIM, id, token, "HARDENING_EVENT", "refused");
                });

        DeferXRedisIndex redisIndex = new DeferXRedisIndex() {
            @Override
            public void enqueue(UUID taskId, long executeAtEpochMillis) {
            }

            @Override
            public List<UUID> popDue(long cutoffEpochMillis, int batch) {
                int call = redisPopCount.incrementAndGet();
                if (call == 1) {
                    return List.of(lockedTaskId);
                }
                if (call == 2 && cooldownRecorded.get()) {
                    // 等到 1200ms 锁冷却只剩约 150ms 时再返回空，让后续 nextDbFallbackNanos 获得完整 400ms 窗口
                    long targetNanos = cooldownRecordedNanos[0] + TimeUnit.MILLISECONDS.toNanos(1_050L);
                    long sleepMs = TimeUnit.NANOSECONDS.toMillis(targetNanos - System.nanoTime());
                    if (sleepMs > 0L) {
                        try {
                            Thread.sleep(sleepMs);
                        } catch (InterruptedException ex) {
                            Thread.currentThread().interrupt();
                        }
                    }
                    readyForTruncatedIdle.set(true);
                    return List.of();
                }
                if (cooldownIdleExited.getCount() == 0) {
                    // 冷却截短等待醒来后的 Redis 弹出返回非空候选，直接触发 redis 阶段的 onDiscovery 来源归因
                    return List.of(UUID.randomUUID());
                }
                return List.of();
            }

            @Override
            public void remove(UUID taskId) {
            }

            @Override
            public Long headEpochMillis() {
                return System.currentTimeMillis() + 300L;
            }
        };

        DeferXWorker worker = newWorker(
                store,
                registryFor(event -> {}),
                redisIndex,
                1,
                Duration.ofMillis(400),
                Duration.ofSeconds(10),
                Duration.ofSeconds(2));

        worker.setDiagnosticObserver(new WorkerDiagnostics.WorkerDiagnosticObserver() {
            @Override
            public void onIdleWaitEntered(long waitMillis, int availableSlots) {
                if (readyForTruncatedIdle.get() && waitMillis < 260L) {
                    sawTruncatedIdle.set(true);
                }
            }

            @Override
            public void onIdleWaitExited(String wakeReason, long elapsedNanos) {
                if (sawTruncatedIdle.get()) {
                    cooldownIdleExited.countDown();
                }
            }

            @Override
            public void onDiscovery(DiscoveryEvent event) {
                if (cooldownIdleExited.getCount() == 0 && "redis".equals(event.source())) {
                    redisDiscoveriesAfterCooldown.add(event);
                    redisDiscoveryAfterCooldown.countDown();
                }
            }
        });

        worker.start();
        try {
            assertThat(cooldownIdleExited.await(5, TimeUnit.SECONDS))
                    .as("应触发由锁冷却截短的空等待并超时醒来")
                    .isTrue();
            assertThat(redisDiscoveryAfterCooldown.await(5, TimeUnit.SECONDS))
                    .as("冷却醒来后应执行一次 Redis 发现")
                    .isTrue();
            assertThat(redisDiscoveriesAfterCooldown.get(0).discoverySource())
                    .as("锁冷却提前截断 Redis 队头等待后，绝不得误归因为 REDIS_HEAD_DUE")
                    .isEqualTo(DiscoverySource.UNKNOWN);
        } finally {
            worker.stop();
        }
    }

    private static DeferXWorker newWorker(
            WorkerLeaseStore store,
            DeferXEventRegistry registry,
            DeferXRedisIndex redisIndex,
            int concurrency,
            Duration scanInterval,
            Duration renewInterval,
            Duration shutdownTimeout) {
        DeferXProperties props = new DeferXProperties();
        props.getWorker().setEnabled(true);
        props.getWorker().setConcurrency(concurrency);
        props.getWorker().setScanInterval(scanInterval);
        props.getWorker().setRecoveryInterval(Duration.ofSeconds(30));
        props.getWorker().setShutdownTimeout(shutdownTimeout);
        props.getExecution().setLeaseDuration(Duration.ofSeconds(30));
        props.getExecution().setRenewInterval(renewInterval);
        props.getExecution().setMaxDuration(Duration.ofMinutes(5));
        return new DeferXWorker(store, registry, props, new DeferXEventCodec(), redisIndex);
    }

    private static DeferXEventRegistry registryFor(java.util.function.Consumer<HardeningEvent> handler) throws Exception {
        HardeningListener bean = new HardeningListener(handler);
        Method method = HardeningListener.class.getMethod("onEvent", HardeningEvent.class);
        DeferXEventRegistry registry = new DeferXEventRegistry();
        registry.register(new DeferXEventMetadata(
                "HARDENING_EVENT",
                HardeningEvent.class,
                null,
                bean,
                "hardeningListener",
                method,
                false,
                3,
                Duration.ofMillis(200),
                Duration.ofSeconds(1)));
        return registry;
    }

    @DeferXType("HARDENING_EVENT")
    public record HardeningEvent(String value) {
    }

    static final class HardeningListener {
        private final java.util.function.Consumer<HardeningEvent> handler;

        HardeningListener(java.util.function.Consumer<HardeningEvent> handler) {
            this.handler = handler;
        }

        @DeferXListener
        public void onEvent(HardeningEvent event) {
            handler.accept(event);
        }
    }
}
