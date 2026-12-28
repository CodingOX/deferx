package io.github.codingox.deferx.internal.worker;

import io.github.codingox.deferx.internal.redis.DeferXRedisIndex;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.DbOperation;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.DiscoveryEvent;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.DiscoverySource;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.WorkerDiagnosticObserver;
import io.github.codingox.deferx.internal.worker.WorkerDiscoveryPacer.DiscoveryBatch;
import io.github.codingox.deferx.internal.worker.WorkerDiscoveryPacer.IdlePlan;
import io.github.codingox.deferx.internal.worker.WorkerDiscoveryPacer.RoundObservation;
import org.assertj.core.groups.Tuple;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link WorkerDiscoveryPacer} 纯内存确定性行为测试（可控单调时钟与墙钟，覆盖双源发现、
 * 周期 DB 兜底、熔断退避、队头锁冷却避让、等待计划截断与 {@link DiscoverySource} 归因）。
 *
 * @author CodingOX
 * @since 2026-12-28
 */
class WorkerDiscoveryPacerUnitTest {

    @Test
    void shouldDiscoverFromDbOnlyWhenRedisIndexAbsent() {
        UUID t1 = UUID.fromString("01900000-0000-7000-8000-000000000300");
        FakeWorkerLeaseStore store = new FakeWorkerLeaseStore()
                .onListDue(limit -> FakeWorkerLeaseStore.readSuccess(DbOperation.DISCOVER_DUE, List.of(t1)));
        WorkerObservability observability = new WorkerObservability();
        List<DiscoveryEvent> events = new ArrayList<>();
        observability.setDiagnosticObserver(new WorkerDiagnosticObserver() {
            @Override
            public void onDiscovery(DiscoveryEvent event) {
                events.add(event);
            }
        });

        AtomicLong nanos = new AtomicLong(10_000_000L);
        WorkerDiscoveryPacer pacer = new WorkerDiscoveryPacer(
                store, null, observability, Duration.ofSeconds(1), Duration.ofSeconds(1),
                nanos::get, () -> 1_700_000_000_000L);

        DiscoveryBatch batch = pacer.discoverDue(4, 2);
        assertThat(batch.source()).isEqualTo(DiscoverySource.DB);
        assertThat(batch.ids()).containsExactly(t1);
        assertThat(events).hasSize(1);
        assertThat(events.get(0).discoverySource()).isEqualTo(DiscoverySource.DB);
        assertThat(pacer.redisPopCount()).isZero();
        assertThat(pacer.dbFallbackScanCount()).isZero();
    }

    @Test
    void shouldPopFromRedisFirstAndEmitEmptyRedisDiscoveryBeforeDbFallback() {
        UUID dbTask = UUID.fromString("01900000-0000-7000-8000-000000000301");
        UUID redisTask = UUID.fromString("01900000-0000-7000-8000-000000000302");
        FakeWorkerLeaseStore store = new FakeWorkerLeaseStore()
                .onListDue(limit -> FakeWorkerLeaseStore.readSuccess(DbOperation.DISCOVER_DUE, List.of(dbTask)));

        AtomicReference<List<UUID>> nextPop = new AtomicReference<>(List.of(redisTask));
        StubRedisIndex redis = new StubRedisIndex(nextPop, new AtomicReference<>(null), new AtomicBoolean(false));
        WorkerObservability observability = new WorkerObservability();
        List<DiscoveryEvent> events = new ArrayList<>();
        observability.setDiagnosticObserver(new WorkerDiagnosticObserver() {
            @Override
            public void onDiscovery(DiscoveryEvent event) {
                events.add(event);
            }
        });

        AtomicLong nanos = new AtomicLong(1_000_000_000L);
        WorkerDiscoveryPacer pacer = new WorkerDiscoveryPacer(
                store, redis, observability, Duration.ofSeconds(10), Duration.ofSeconds(1),
                nanos::get, () -> 1_700_000_000_000L);

        // 1. 未到兜底周期：优先 Redis 弹出
        DiscoveryBatch first = pacer.discoverDue(4, 2);
        assertThat(first.source()).isEqualTo(DiscoverySource.REDIS_WAKE_OR_RECHECK);
        assertThat(first.ids()).containsExactly(redisTask);
        assertThat(pacer.redisPopCount()).isEqualTo(1);
        assertThat(pacer.dbFallbackScanCount()).isZero();

        // 2. Redis 空查：必须先发射一次空 Redis 发现事件，再切 DB_FALLBACK
        nextPop.set(List.of());
        events.clear();
        DiscoveryBatch fallback = pacer.discoverDue(4, 2);
        assertThat(fallback.source()).isEqualTo(DiscoverySource.DB_FALLBACK);
        assertThat(fallback.ids()).containsExactly(dbTask);
        assertThat(pacer.dbFallbackScanCount()).isEqualTo(1);
        assertThat(events).extracting(DiscoveryEvent::source, DiscoveryEvent::returnedCount)
                .containsExactly(
                        Tuple.tuple("redis", 0),
                        Tuple.tuple("db-fallback", 1));
    }

    @Test
    void shouldPrioritizePeriodicDbFallbackAndClearStaleRedisHeadDueOnly() {
        UUID dbTask = UUID.fromString("01900000-0000-7000-8000-000000000303");
        FakeWorkerLeaseStore store = new FakeWorkerLeaseStore()
                .onListDue(limit -> FakeWorkerLeaseStore.readSuccess(DbOperation.DISCOVER_DUE, List.of(dbTask)));
        StubRedisIndex redis = new StubRedisIndex(
                new AtomicReference<>(List.of()), new AtomicReference<>(null), new AtomicBoolean(false));
        WorkerObservability observability = new WorkerObservability();

        AtomicLong nanos = new AtomicLong(1_000_000_000L);
        WorkerDiscoveryPacer pacer = new WorkerDiscoveryPacer(
                store, redis, observability, Duration.ofSeconds(10), Duration.ofSeconds(1),
                nanos::get, () -> 1_700_000_000_000L);

        // 推进时钟到达兜底周期，同时存在陈旧 REDIS_HEAD_DUE 标记
        pacer.setPendingRedisDiscoverySourceForTest(DiscoverySource.REDIS_HEAD_DUE);
        nanos.addAndGet(TimeUnit.SECONDS.toNanos(10));

        DiscoveryBatch batch = pacer.discoverDue(4, 2);
        assertThat(batch.source()).isEqualTo(DiscoverySource.DB_FALLBACK);
        assertThat(batch.ids()).containsExactly(dbTask);
        assertThat(pacer.pendingRedisDiscoverySourceForTest())
                .as("周期 DB 兜底命中任务后必须清除陈旧的 REDIS_HEAD_DUE，防止下次 Redis 弹出误归因")
                .isEqualTo(DiscoverySource.UNKNOWN);

        // 若并发写入的是 REDIS_WAKE_OR_RECHECK，周期 DB 兜底命中后应予以保留
        pacer.signalRedisWake();
        nanos.addAndGet(TimeUnit.SECONDS.toNanos(10));
        pacer.discoverDue(4, 2);
        assertThat(pacer.pendingRedisDiscoverySourceForTest())
                .isEqualTo(DiscoverySource.REDIS_WAKE_OR_RECHECK);
    }

    @Test
    void shouldCircuitBreakRedisOnFailureAndRecoverEarlyOnSubscriptionAck() {
        FakeWorkerLeaseStore store = new FakeWorkerLeaseStore();
        AtomicBoolean failRedis = new AtomicBoolean(true);
        UUID recoveredTask = UUID.fromString("01900000-0000-7000-8000-000000000304");
        StubRedisIndex redis = new StubRedisIndex(
                new AtomicReference<>(List.of(recoveredTask)), new AtomicReference<>(null), failRedis);
        WorkerObservability observability = new WorkerObservability();

        AtomicLong nanos = new AtomicLong(5_000_000_000L);
        WorkerDiscoveryPacer pacer = new WorkerDiscoveryPacer(
                store, redis, observability, Duration.ofSeconds(10), Duration.ofMillis(500),
                nanos::get, () -> 1_700_000_000_000L);

        // 首次调用 Redis 失败触发熔断（退避至少 MIN_REDIS_DISCOVERY_RETRY_MS = 1000ms）
        DiscoveryBatch first = pacer.discoverDue(4, 2);
        assertThat(first.source()).isEqualTo(DiscoverySource.DB_FALLBACK);
        assertThat(redis.popAttempts.get()).isEqualTo(1);
        assertThat(pacer.planEmptyDiscoveryWait(0).timeout()).isEqualTo(Duration.ofMillis(500));

        // 推进 300ms 仍在熔断窗口内，即使 Redis 已恢复也跳过 popDue
        failRedis.set(false);
        nanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(300));
        pacer.discoverDue(4, 2);
        assertThat(redis.popAttempts.get()).isEqualTo(1);

        // 收到订阅重连 ACK 后必须立即打破熔断窗口恢复 Redis 弹出
        pacer.signalRedisSubscribed();
        DiscoveryBatch recovered = pacer.discoverDue(4, 2);
        assertThat(redis.popAttempts.get()).isEqualTo(2);
        assertThat(recovered.ids()).containsExactly(recoveredTask);
        assertThat(pacer.redisPopCount()).isEqualTo(1);
    }

    @Test
    void shouldFilterLockedHeadCandidatesAndEvictOldestOver64Limit() {
        UUID lockedHead = UUID.fromString("01900000-0000-7000-8000-000000000305");
        UUID healthyNext = UUID.fromString("01900000-0000-7000-8000-000000000306");
        List<UUID> allDue = List.of(lockedHead, healthyNext);
        FakeWorkerLeaseStore store = new FakeWorkerLeaseStore()
                .onListDue(limit -> FakeWorkerLeaseStore.readSuccess(
                        DbOperation.DISCOVER_DUE, allDue.subList(0, Math.min(limit, allDue.size()))));
        WorkerObservability observability = new WorkerObservability();

        AtomicLong nanos = new AtomicLong(1_000_000_000L);
        WorkerDiscoveryPacer pacer = new WorkerDiscoveryPacer(
                store, null, observability, Duration.ofMillis(100), Duration.ofMillis(100),
                nanos::get, () -> 1_700_000_000_000L);

        pacer.recordClaimLockCooldown(lockedHead);
        // 即使仅预留 1 槽，发现阶段也应放大拉取窗口（limit=2）跳过冷却中的队头并返回后续健康任务
        DiscoveryBatch filtered = pacer.discoverDue(1, 1);
        assertThat(filtered.ids()).containsExactly(healthyNext);

        // 超过 300ms（scanInterval * 3）冷却到期后，原队头重新恢复可见
        nanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(350));
        DiscoveryBatch afterExpire = pacer.discoverDue(1, 1);
        assertThat(afterExpire.ids()).containsExactly(lockedHead);

        // 连续写入超过 MAX_LOCK_BACKOFF_ENTRIES(64) 时应淘汰最早到期项并维持有界容量
        for (int i = 0; i < WorkerDiscoveryPacer.MAX_LOCK_BACKOFF_ENTRIES + 5; i++) {
            nanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(1));
            pacer.recordClaimLockCooldown(UUID.randomUUID());
        }
        assertThat(pacer.activeLockCooldownCount()).isLessThanOrEqualTo(WorkerDiscoveryPacer.MAX_LOCK_BACKOFF_ENTRIES);
    }

    @Test
    void shouldCapIdlePlanByLockCooldownAndClearHeadDueBounded() {
        FakeWorkerLeaseStore store = new FakeWorkerLeaseStore();
        long nowEpochMs = 1_700_000_000_000L;
        StubRedisIndex redis = new StubRedisIndex(
                new AtomicReference<>(List.of()),
                new AtomicReference<>(nowEpochMs + 800L),
                new AtomicBoolean(false));
        WorkerObservability observability = new WorkerObservability();

        AtomicLong nanos = new AtomicLong(1_000_000_000L);
        WorkerDiscoveryPacer pacer = new WorkerDiscoveryPacer(
                store, redis, observability, Duration.ofSeconds(10), Duration.ofSeconds(1),
                nanos::get, () -> nowEpochMs);

        // 无锁冷却：等待由 Redis 队头决定（800ms <= 10s），headDueBounded 必须为 true
        IdlePlan normalPlan = pacer.planEmptyDiscoveryWait(3);
        assertThat(normalPlan.timeout()).isEqualTo(Duration.ofMillis(800));
        assertThat(normalPlan.headDueBounded()).isTrue();
        assertThat(normalPlan.headWait()).isEqualTo(new RedisHeadWait(nowEpochMs + 800L, 3));

        // 兜底窗口比 Redis 队头更短时：由兜底窗口截断，headDueBounded 必须为 false
        nanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(9_600));
        IdlePlan fallbackBounded = pacer.planEmptyDiscoveryWait(3);
        assertThat(fallbackBounded.timeout()).isEqualTo(Duration.ofMillis(400));
        assertThat(fallbackBounded.headDueBounded()).isFalse();

        // 锁冷却剩余时长（100ms）短于 Redis 队头（500ms）与兜底窗口（1000ms）时：
        // 必须由锁冷却截断等待并清除 headDueBounded，避免被误归因为 REDIS_HEAD_DUE
        AtomicLong nanos2 = new AtomicLong(1_000_000_000L);
        WorkerDiscoveryPacer pacer2 = new WorkerDiscoveryPacer(
                store, redis, observability, Duration.ofSeconds(1), Duration.ofSeconds(1),
                nanos2::get, () -> nowEpochMs);
        redis.headEpochMs.set(nowEpochMs + 500L);
        pacer2.recordClaimLockCooldown(UUID.randomUUID());
        nanos2.addAndGet(TimeUnit.MILLISECONDS.toNanos(2_900));
        pacer2.discoverDue(2, 1); // 推进 nextDbFallbackNanos 至 now + 1s，锁冷却剩余 100ms
        IdlePlan capped = pacer2.planEmptyDiscoveryWait(2);
        assertThat(capped.timeout()).isEqualTo(Duration.ofMillis(100));
        assertThat(capped.headDueBounded())
                .as("被锁冷却截短等待后必须清除 headDueBounded，避免误归因为 REDIS_HEAD_DUE")
                .isFalse();
    }

    @Test
    void shouldResolvePostIdleDiscoverySourceAcrossAllBranches() {
        FakeWorkerLeaseStore store = new FakeWorkerLeaseStore();
        AtomicLong epochMs = new AtomicLong(1_700_000_000_000L);
        WorkerDiscoveryPacer pacer = new WorkerDiscoveryPacer(
                store, null, new WorkerObservability(), Duration.ofSeconds(10), Duration.ofSeconds(1),
                System::nanoTime, epochMs::get);

        IdlePlan headBounded = new IdlePlan(Duration.ofMillis(200), new RedisHeadWait(epochMs.get() + 200L, 1), true);
        IdlePlan notHeadBounded = new IdlePlan(Duration.ofMillis(200), new RedisHeadWait(epochMs.get() + 500L, 1), false);

        // 1. 外部唤醒（Redis 信号或内部还槽）→ REDIS_WAKE_OR_RECHECK
        assertThat(pacer.resolvePostIdleDiscoverySource(headBounded, false, TimeUnit.MILLISECONDS.toNanos(50), 200L))
                .isEqualTo(DiscoverySource.REDIS_WAKE_OR_RECHECK);
        // 2. 无外部唤醒 + 队头截断 + 等待满时长 → REDIS_HEAD_DUE
        assertThat(pacer.resolvePostIdleDiscoverySource(headBounded, true, TimeUnit.MILLISECONDS.toNanos(200), 200L))
                .isEqualTo(DiscoverySource.REDIS_HEAD_DUE);
        // 3. 无外部唤醒 + 队头截断 + 墙钟已跨过队头时刻 → REDIS_HEAD_DUE
        epochMs.addAndGet(200L);
        assertThat(pacer.resolvePostIdleDiscoverySource(headBounded, true, TimeUnit.MILLISECONDS.toNanos(180), 200L))
                .isEqualTo(DiscoverySource.REDIS_HEAD_DUE);
        // 4. 无外部唤醒 + 虚假唤醒（未满时长且未到队头时刻）→ UNKNOWN
        epochMs.addAndGet(-200L);
        assertThat(pacer.resolvePostIdleDiscoverySource(headBounded, true, TimeUnit.MILLISECONDS.toNanos(50), 200L))
                .isEqualTo(DiscoverySource.UNKNOWN);
        // 5. 无外部唤醒 + 非队头截断（如被兜底窗口或锁冷却截短）→ UNKNOWN
        assertThat(pacer.resolvePostIdleDiscoverySource(notHeadBounded, true, TimeUnit.MILLISECONDS.toNanos(200), 200L))
                .isEqualTo(DiscoverySource.UNKNOWN);
    }

    @Test
    void shouldComputeZeroClaimBackoffDistinctlyWithAndWithoutLockCooldowns() {
        FakeWorkerLeaseStore store = new FakeWorkerLeaseStore();
        WorkerDiscoveryPacer pacer = new WorkerDiscoveryPacer(
                store, null, new WorkerObservability(), Duration.ofSeconds(2), Duration.ofSeconds(1));

        // 领取异常且无冷却条目：等待完整 scanInterval
        assertThat(pacer.computeZeroClaimBackoff(true)).isEqualTo(Duration.ofSeconds(2));
        // 仅明确失权（无领取异常）：封顶 MAX_EMPTY_CLAIM_BACKOFF_MS(200ms)
        assertThat(pacer.computeZeroClaimBackoff(false))
                .isEqualTo(Duration.ofMillis(WorkerDiscoveryPacer.MAX_EMPTY_CLAIM_BACKOFF_MS));
        // 刚记录了队头锁冷却（下一轮可跳过队头继续消费）：短退避而非整段 scanInterval
        pacer.recordClaimLockCooldown(UUID.randomUUID());
        assertThat(pacer.computeZeroClaimBackoff(true))
                .isEqualTo(Duration.ofMillis(WorkerDiscoveryPacer.MAX_EMPTY_CLAIM_BACKOFF_MS));
    }

    @Test
    void shouldSkipIdleWaitWhenRedisWakeVersionAlreadyAdvanced() {
        FakeWorkerLeaseStore store = new FakeWorkerLeaseStore();
        StubRedisIndex redis = new StubRedisIndex(
                new AtomicReference<>(List.of()), new AtomicReference<>(null), new AtomicBoolean(false));
        WorkerObservability observability = new WorkerObservability();
        List<String> waitEntered = new CopyOnWriteArrayList<>();
        observability.setDiagnosticObserver(new WorkerDiagnosticObserver() {
            @Override
            public void onIdleWaitEntered(long waitMillis, int availableSlots) {
                waitEntered.add("entered");
            }
        });

        WorkerDiscoveryPacer pacer = new WorkerDiscoveryPacer(
                store, redis, observability, Duration.ofSeconds(10), Duration.ofSeconds(1));
        RoundObservation before = pacer.observeBeforeRound();
        // 模拟发现期间收到新的 Redis 唤醒信号
        pacer.signalRedisWake();
        pacer.setPendingRedisDiscoverySourceForTest(DiscoverySource.UNKNOWN);

        pacer.awaitEmptyDiscovery(before, () -> true, () -> 2);

        assertThat(waitEntered).isEmpty();
        assertThat(pacer.pendingRedisDiscoverySourceForTest())
                .isEqualTo(DiscoverySource.REDIS_WAKE_OR_RECHECK);
        assertThat(pacer.redisWakeSignalCount()).isEqualTo(1);
    }

    @Test
    void shouldRecordFullLoadSkipAndUnblockOnWake() throws Exception {
        FakeWorkerLeaseStore store = new FakeWorkerLeaseStore();
        WorkerDiscoveryPacer pacer = new WorkerDiscoveryPacer(
                store, null, new WorkerObservability(), Duration.ofSeconds(1), Duration.ofSeconds(1));

        AtomicInteger available = new AtomicInteger(0);
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch exited = new CountDownLatch(1);

        Thread waiter = new Thread(() -> {
            entered.countDown();
            pacer.awaitFullLoadSlot(() -> true, available::get);
            exited.countDown();
        }, "pacer-full-load-test");
        waiter.start();
        assertThat(entered.await(2, TimeUnit.SECONDS)).isTrue();

        // 模拟槽位归还并触发内部唤醒
        available.set(1);
        pacer.wake();
        assertThat(exited.await(2, TimeUnit.SECONDS)).isTrue();
        assertThat(pacer.fullLoadSkipCount()).isEqualTo(1);
    }

    @Test
    void shouldFloorSubMillisecondScanIntervalWaitAtOneMillisecond() {
        Duration subMs = Duration.ofNanos(500_000);
        FakeWorkerLeaseStore store = new FakeWorkerLeaseStore();
        WorkerObservability observability = new WorkerObservability();
        List<Long> waitMillisSeen = new CopyOnWriteArrayList<>();
        observability.setDiagnosticObserver(new WorkerDiagnosticObserver() {
            @Override
            public void onIdleWaitEntered(long waitMillis, int availableSlots) {
                waitMillisSeen.add(waitMillis);
            }
        });

        WorkerDiscoveryPacer dbPacer = new WorkerDiscoveryPacer(
                store, null, observability, subMs, subMs);
        assertThat(dbPacer.computeZeroClaimBackoff(false))
                .as("亚毫秒 scan-interval 零领取退避应按 1ms 托底")
                .isEqualTo(Duration.ofMillis(1));
        dbPacer.awaitEmptyDiscovery(dbPacer.observeBeforeRound(), () -> true, () -> 1);
        assertThat(waitMillisSeen)
                .as("亚毫秒 scan-interval 进入空闲等待时必须按 1ms 托底，不得 0ms 忙等")
                .containsExactly(1L);

        StubRedisIndex redis = new StubRedisIndex(
                new AtomicReference<>(List.of()), new AtomicReference<>(null), new AtomicBoolean(false));
        AtomicLong nanos = new AtomicLong(1_000_000L);
        WorkerDiscoveryPacer redisPacer = new WorkerDiscoveryPacer(
                store, redis, new WorkerObservability(), subMs, subMs,
                nanos::get, () -> 1_700_000_000_000L);
        assertThat(redisPacer.planEmptyDiscoveryWait(0).timeout())
                .as("Redis 模式下亚毫秒 scan-interval 的等待计划同样应按 1ms 托底")
                .isEqualTo(Duration.ofMillis(1));
    }

    private static final class StubRedisIndex implements DeferXRedisIndex {

        private final AtomicReference<List<UUID>> nextPop;
        private final AtomicReference<Long> headEpochMs;
        private final AtomicBoolean failOnCall;
        private final AtomicInteger popAttempts = new AtomicInteger();

        private StubRedisIndex(
                AtomicReference<List<UUID>> nextPop,
                AtomicReference<Long> headEpochMs,
                AtomicBoolean failOnCall) {
            this.nextPop = nextPop;
            this.headEpochMs = headEpochMs;
            this.failOnCall = failOnCall;
        }

        @Override
        public void enqueue(UUID taskId, long executeAtEpochMillis) {
        }

        @Override
        public List<UUID> popDue(long cutoffEpochMillis, int batch) {
            popAttempts.incrementAndGet();
            if (failOnCall.get()) {
                throw new RuntimeException("redis offline");
            }
            return nextPop.get();
        }

        @Override
        public Long headEpochMillis() {
            if (failOnCall.get()) {
                throw new RuntimeException("redis offline");
            }
            return headEpochMs.get();
        }

        @Override
        public void remove(UUID taskId) {
        }
    }
}
