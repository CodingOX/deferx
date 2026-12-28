package io.github.codingox.deferx.internal.worker;

import io.github.codingox.deferx.internal.redis.DeferXRedisIndex;
import io.github.codingox.deferx.internal.worker.DeferXWorker.RedisHeadWait;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.DiscoveryEvent;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.DiscoverySource;
import io.github.codingox.deferx.internal.worker.WorkerLeaseStore.ReadIdsResult;
import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.function.IntSupplier;
import java.util.function.LongSupplier;

/**
 * Worker 候选发现与空闲唤醒节拍器。
 *
 * <p>内聚全部影响到期候选发现、空闲等待时长与唤醒来源归因的状态和不变式：
 * Redis/DB 双源发现与周期 DB 兜底计时、Redis 离线熔断退避与订阅 ACK 恢复、
 * 纯 DB 队头锁超时有界冷却避让表、队头/兜底/冷却三方截断的 {@link IdlePlan} 计算、
 * {@link DiscoverySource} 归因状态机，以及 {@code monitor} 阻塞等待与唤醒信号协调。</p>
 *
 * @author CodingOX
 * @since 2026-12-28
 */
final class WorkerDiscoveryPacer {

    private static final Log log = LogFactory.getLog(WorkerDiscoveryPacer.class);
    static final int INTERNAL_CANDIDATE_LIMIT = 32;
    static final long MAX_EMPTY_CLAIM_BACKOFF_MS = 200L;
    static final long MIN_REDIS_DISCOVERY_RETRY_MS = 1000L;
    static final int MAX_LOCK_BACKOFF_ENTRIES = 64;
    static final long MIN_LOCK_BACKOFF_MS = 50L;
    static final long MAX_LOCK_BACKOFF_MS = 10_000L;

    private final WorkerLeaseStore leaseStore;
    private final DeferXRedisIndex redisIndex;
    private final WorkerObservability observability;
    private final Duration scanInterval;
    private final Duration offlineScanInterval;
    private final LongSupplier nanoClock;
    private final LongSupplier epochMillisClock;

    /** 纯 DB 候选因锁等待/SQL 异常领取失败后的有界短期避让表（taskId -> 避让截止单调时钟纳秒），防止队头锁死饿死后续任务。 */
    private final ConcurrentMap<UUID, Long> claimLockCooldowns = new ConcurrentHashMap<>();
    private final Object monitor = new Object();
    private long redisWakeVersion;
    private long wakeSequence;
    // 在 monitor 锁保护下记录下一次 Redis 弹出的精确唤醒来源
    private DiscoverySource pendingRedisDiscoverySource = DiscoverySource.REDIS_WAKE_OR_RECHECK;

    private final AtomicInteger fullLoadSkips = new AtomicInteger();
    private final AtomicInteger redisPops = new AtomicInteger();
    private final AtomicInteger dbFallbackScans = new AtomicInteger();
    private volatile RedisHeadWait lastRedisHeadWait;
    private volatile int redisPopsAtLastIdle;
    private final AtomicInteger redisWakeSignals = new AtomicInteger();
    private final AtomicInteger redisSubscriptionAcks = new AtomicInteger();
    private int lastDiscoveryAck;

    private boolean redisDiscoveryAvailable = true;
    private long redisDiscoveryRetryAtNanos;
    private volatile long nextDbFallbackNanos;

    WorkerDiscoveryPacer(
            WorkerLeaseStore leaseStore,
            DeferXRedisIndex redisIndex,
            WorkerObservability observability,
            Duration scanInterval,
            Duration offlineScanInterval) {
        this(leaseStore, redisIndex, observability, scanInterval, offlineScanInterval,
                System::nanoTime, System::currentTimeMillis);
    }

    WorkerDiscoveryPacer(
            WorkerLeaseStore leaseStore,
            DeferXRedisIndex redisIndex,
            WorkerObservability observability,
            Duration scanInterval,
            Duration offlineScanInterval,
            LongSupplier nanoClock,
            LongSupplier epochMillisClock) {
        this.leaseStore = Objects.requireNonNull(leaseStore, "leaseStore 不能为空");
        this.redisIndex = redisIndex;
        this.observability = Objects.requireNonNull(observability, "observability 不能为空");
        this.scanInterval = Objects.requireNonNull(scanInterval, "scanInterval 不能为空");
        this.offlineScanInterval = Objects.requireNonNull(offlineScanInterval, "offlineScanInterval 不能为空");
        this.nanoClock = Objects.requireNonNull(nanoClock, "nanoClock 不能为空");
        this.epochMillisClock = Objects.requireNonNull(epochMillisClock, "epochMillisClock 不能为空");
        this.nextDbFallbackNanos = this.nanoClock.getAsLong() + this.scanInterval.toNanos();
    }

    /** Worker 启动新一轮生命周期时重置发现节拍、冷却表与熔断状态。 */
    void resetOnStart() {
        claimLockCooldowns.clear();
        synchronized (monitor) {
            pendingRedisDiscoverySource = DiscoverySource.REDIS_WAKE_OR_RECHECK;
        }
        nextDbFallbackNanos = nanoClock.getAsLong() + scanInterval.toNanos();
        redisDiscoveryAvailable = true;
        redisDiscoveryRetryAtNanos = 0L;
    }

    /** 在单轮扫描开始前原子采样当前唤醒版本与订阅确认计数。 */
    RoundObservation observeBeforeRound() {
        synchronized (monitor) {
            return new RoundObservation(redisWakeVersion, redisSubscriptionAcks.get());
        }
    }

    /** 满载无可用执行槽时记录跳过计数并阻塞等待还槽或关停信号。 */
    void awaitFullLoadSlot(BooleanSupplier isRunning, IntSupplier availableSlots) {
        fullLoadSkips.incrementAndGet();
        synchronized (monitor) {
            while (isRunning.getAsBoolean() && availableSlots.getAsInt() == 0) {
                try {
                    monitor.wait();
                } catch (InterruptedException ex) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
        }
    }

    /**
     * Redis 模式下按 {@code scanInterval} 保留独立 DB 兜底扫描机会，防止持续 Redis 流量饿死 DB 补偿；
     * 未到 DB 兜底周期时优先走 Redis Lua 弹出，为空或异常再回退 {@code listDueTaskIds}。
     */
    DiscoveryBatch discoverDue(int availableSlotsBeforeReserve, int reserved) {
        if (redisIndex == null) {
            observability.notifyBeforeDiscover("db", reserved);
            List<UUID> due = queryDueIdsWithLockCooldowns(reserved);
            long discoveredAtNanos = nanoClock.getAsLong();
            emitDiscovery("db", DiscoverySource.DB, discoveredAtNanos, availableSlotsBeforeReserve, reserved, due);
            return new DiscoveryBatch(due, DiscoverySource.DB, discoveredAtNanos);
        }
        long nowNanos = nanoClock.getAsLong();
        if (nowNanos - nextDbFallbackNanos >= 0L) {
            // 先推进下次兜底时刻，避免本轮查空或异常时紧接着重复触发 DB 兜底
            nextDbFallbackNanos = nowNanos + scanInterval.toNanos();
            dbFallbackScans.incrementAndGet();
            observability.notifyBeforeDiscover("db-fallback", reserved);
            List<UUID> dbDue = queryDueIdsWithLockCooldowns(reserved);
            if (!dbDue.isEmpty()) {
                // 周期兜底命中 DB 任务时，清除陈旧的 REDIS_HEAD_DUE 标记，保留并发新写入的唤醒标记
                clearStaleRedisHeadDue();
                long discoveredAtNanos = nanoClock.getAsLong();
                emitDiscovery("db-fallback", DiscoverySource.DB_FALLBACK, discoveredAtNanos,
                        availableSlotsBeforeReserve, reserved, dbDue);
                return new DiscoveryBatch(dbDue, DiscoverySource.DB_FALLBACK, discoveredAtNanos);
            }
            observability.notifyBeforeDiscover("redis", reserved);
            DiscoverySource redisSource = consumeRedisDiscoverySource();
            List<UUID> popped = popFromRedis(reserved);
            long discoveredAtNanos = nanoClock.getAsLong();
            emitDiscovery("redis", redisSource, discoveredAtNanos, availableSlotsBeforeReserve, reserved, popped);
            return new DiscoveryBatch(popped, redisSource, discoveredAtNanos);
        }
        observability.notifyBeforeDiscover("redis", reserved);
        DiscoverySource redisSource = consumeRedisDiscoverySource();
        List<UUID> popped = popFromRedis(reserved);
        long redisDiscoveredAtNanos = nanoClock.getAsLong();
        // Redis 空查同样发射发现事件，确保来源归因不依赖本轮是否先进入周期 DB 兜底。
        emitDiscovery("redis", redisSource, redisDiscoveredAtNanos, availableSlotsBeforeReserve, reserved, popped);
        if (!popped.isEmpty()) {
            return new DiscoveryBatch(popped, redisSource, redisDiscoveredAtNanos);
        }
        nextDbFallbackNanos = nanoClock.getAsLong() + currentScanInterval().toNanos();
        dbFallbackScans.incrementAndGet();
        observability.notifyBeforeDiscover("db-fallback", reserved);
        List<UUID> dbDue = queryDueIdsWithLockCooldowns(reserved);
        long discoveredAtNanos = nanoClock.getAsLong();
        emitDiscovery("db-fallback", DiscoverySource.DB_FALLBACK, discoveredAtNanos,
                availableSlotsBeforeReserve, reserved, dbDue);
        return new DiscoveryBatch(dbDue, DiscoverySource.DB_FALLBACK, discoveredAtNanos);
    }

    /** 领取成功或明确失权时移除对应任务的队头锁冷却标记。 */
    void clearClaimLockCooldown(UUID taskId) {
        claimLockCooldowns.remove(taskId);
    }

    /** 锁超时或 SQL 异常导致领取失败时写入有界冷却避让，防止坏队头饿死后续任务。 */
    void recordClaimLockCooldown(UUID taskId) {
        long nowNanos = nanoClock.getAsLong();
        pruneAndCountLockCooldowns(nowNanos);
        if (claimLockCooldowns.size() >= MAX_LOCK_BACKOFF_ENTRIES && !claimLockCooldowns.containsKey(taskId)) {
            UUID oldestId = null;
            long earliestExpiry = Long.MAX_VALUE;
            for (var entry : claimLockCooldowns.entrySet()) {
                if (oldestId == null || entry.getValue() - earliestExpiry < 0L) {
                    oldestId = entry.getKey();
                    earliestExpiry = entry.getValue();
                }
            }
            if (oldestId != null) {
                claimLockCooldowns.remove(oldestId);
            }
        }
        claimLockCooldowns.put(taskId, nowNanos + claimLockBackoffNanos());
    }

    /** 候选非空但本轮零领取时的退避等待，杜绝 0ms 热空转打满 CPU 与连接池。 */
    void awaitZeroClaimBackoff(boolean hadClaimError, BooleanSupplier isRunning) {
        Duration backoff = computeZeroClaimBackoff(hadClaimError);
        awaitFixedTimeout(backoff, isRunning);
    }

    Duration computeZeroClaimBackoff(boolean hadClaimError) {
        return hadClaimError && claimLockCooldowns.isEmpty()
                ? scanInterval
                : Duration.ofMillis(Math.min(Math.max(1L, scanInterval.toMillis()), MAX_EMPTY_CLAIM_BACKOFF_MS));
    }

    /** 扫描循环捕获异常后的兜底退避等待。 */
    void awaitScanExceptionBackoff(BooleanSupplier isRunning) {
        awaitFixedTimeout(scanInterval, isRunning);
    }

    /**
     * 空查归还槽位后的空闲等待：统筹队头到期、兜底周期与锁冷却截断，并在退出时裁决下一次发现来源。
     */
    void awaitEmptyDiscovery(RoundObservation observation, BooleanSupplier isRunning, IntSupplier availableSlots) {
        IdlePlan plan = planEmptyDiscoveryWait(observation.subscriptionAcks());
        synchronized (monitor) {
            if (isRunning.getAsBoolean() && observation.redisWakeVersion() == redisWakeVersion) {
                long wakeBefore = redisWakeVersion;
                long plainWakeBefore = wakeSequence;
                long waitMillis = Math.max(1L, plan.timeout().toMillis());
                long waitStartNanos = nanoClock.getAsLong();
                if (redisIndex != null) {
                    redisPopsAtLastIdle = redisPops.get();
                    lastRedisHeadWait = plan.headWait();
                }
                observability.notifyIdleWaitEntered(waitMillis, availableSlots.getAsInt());
                boolean interrupted = false;
                try {
                    monitor.wait(waitMillis);
                } catch (InterruptedException ex) {
                    interrupted = true;
                    Thread.currentThread().interrupt();
                }
                long elapsedNanos = nanoClock.getAsLong() - waitStartNanos;
                boolean noExternalWake = redisWakeVersion == wakeBefore && wakeSequence == plainWakeBefore;
                String wakeReason;
                if (interrupted) {
                    wakeReason = "INTERRUPTED";
                } else if (!isRunning.getAsBoolean()) {
                    wakeReason = "STOPPED";
                } else if (redisWakeVersion != wakeBefore) {
                    wakeReason = "REDIS_WAKE";
                } else if (wakeSequence != plainWakeBefore) {
                    wakeReason = "SLOT_OR_INTERNAL_WAKE";
                } else if (elapsedNanos >= TimeUnit.MILLISECONDS.toNanos(waitMillis)) {
                    wakeReason = "SCAN_TIMEOUT";
                } else {
                    wakeReason = "SPURIOUS";
                }
                observability.notifyIdleWaitExited(wakeReason, elapsedNanos);
                if (redisIndex != null) {
                    pendingRedisDiscoverySource = resolvePostIdleDiscoverySource(
                            plan, noExternalWake, elapsedNanos, waitMillis);
                }
            } else if (redisIndex != null && observation.redisWakeVersion() != redisWakeVersion) {
                pendingRedisDiscoverySource = DiscoverySource.REDIS_WAKE_OR_RECHECK;
            }
        }
    }

    /** 收到 Redis 频道唤醒消息：递增唤醒版本并标记下一次发现来源为唤醒重查。 */
    void signalRedisWake() {
        synchronized (monitor) {
            redisWakeSignals.incrementAndGet();
            redisWakeVersion++;
            pendingRedisDiscoverySource = DiscoverySource.REDIS_WAKE_OR_RECHECK;
            monitor.notifyAll();
        }
    }

    /** 收到 Redis 订阅确认：递增 ACK 与唤醒版本（并可在下次发现时解除熔断退避）。 */
    void signalRedisSubscribed() {
        synchronized (monitor) {
            redisSubscriptionAcks.incrementAndGet();
            redisWakeVersion++;
            pendingRedisDiscoverySource = DiscoverySource.REDIS_WAKE_OR_RECHECK;
            monitor.notifyAll();
        }
    }

    /** 内部还槽或关停唤醒。 */
    void wake() {
        synchronized (monitor) {
            wakeSequence++;
            monitor.notifyAll();
        }
    }

    /** 纯规划逻辑（不阻塞）：结合扫描间隔、兜底窗口、Redis 队头与队头锁冷却计算最终等待计划。 */
    IdlePlan planEmptyDiscoveryWait(int observedAck) {
        return capIdlePlanByLockCooldown(waitForNextHead(observedAck));
    }

    /** 纯归因逻辑：依据是否被外部唤醒、是否由队头截断及是否等待完成裁决下一次 Redis 发现来源。 */
    DiscoverySource resolvePostIdleDiscoverySource(
            IdlePlan plan, boolean noExternalWake, long elapsedNanos, long waitMillis) {
        boolean waitCompleted = elapsedNanos >= TimeUnit.MILLISECONDS.toNanos(waitMillis)
                || (plan.headWait() != null && epochMillisClock.getAsLong() >= plan.headWait().score());
        if (!noExternalWake) {
            return DiscoverySource.REDIS_WAKE_OR_RECHECK;
        }
        if (plan.headDueBounded() && waitCompleted) {
            // 仅由非空队头截断等待、无外部信号且真正等待完成时才标记 REDIS_HEAD_DUE
            return DiscoverySource.REDIS_HEAD_DUE;
        }
        return DiscoverySource.UNKNOWN;
    }

    /** 包私有测试辅助：注入待消耗的 Redis 发现来源以验证周期兜底清理陈旧标记等边界。 */
    void setPendingRedisDiscoverySourceForTest(DiscoverySource source) {
        synchronized (monitor) {
            pendingRedisDiscoverySource = source;
        }
    }

    DiscoverySource pendingRedisDiscoverySourceForTest() {
        synchronized (monitor) {
            return pendingRedisDiscoverySource;
        }
    }

    int fullLoadSkipCount() {
        return fullLoadSkips.get();
    }

    int redisPopCount() {
        return redisPops.get();
    }

    int dbFallbackScanCount() {
        return dbFallbackScans.get();
    }

    RedisHeadWait lastRedisHeadWait() {
        return lastRedisHeadWait;
    }

    int redisPopsAtLastIdle() {
        return redisPopsAtLastIdle;
    }

    int redisWakeSignalCount() {
        return redisWakeSignals.get();
    }

    int redisSubscriptionAckCount() {
        return redisSubscriptionAcks.get();
    }

    int activeLockCooldownCount() {
        return pruneAndCountLockCooldowns(nanoClock.getAsLong());
    }

    private void awaitFixedTimeout(Duration timeout, BooleanSupplier isRunning) {
        synchronized (monitor) {
            if (!isRunning.getAsBoolean()) {
                return;
            }
            long ms = timeout == null ? 1L : Math.max(1L, timeout.toMillis());
            try {
                monitor.wait(ms);
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private DiscoverySource consumeRedisDiscoverySource() {
        synchronized (monitor) {
            DiscoverySource source = pendingRedisDiscoverySource;
            pendingRedisDiscoverySource = DiscoverySource.REDIS_WAKE_OR_RECHECK;
            return source != null ? source : DiscoverySource.UNKNOWN;
        }
    }

    private void clearStaleRedisHeadDue() {
        synchronized (monitor) {
            if (pendingRedisDiscoverySource == DiscoverySource.REDIS_HEAD_DUE) {
                pendingRedisDiscoverySource = DiscoverySource.UNKNOWN;
            }
        }
    }

    private void emitDiscovery(
            String source,
            DiscoverySource discoverySource,
            Long discoveredAtNanos,
            int availableBeforeReserve,
            int reserved,
            List<UUID> ids) {
        observability.emitDiscovery(new DiscoveryEvent(
                source, availableBeforeReserve, reserved, reserved, ids.size(), List.copyOf(ids),
                discoverySource, discoveredAtNanos));
    }

    private List<UUID> queryDueIdsWithLockCooldowns(int limit) {
        long nowNanos = nanoClock.getAsLong();
        int activeCooldowns = pruneAndCountLockCooldowns(nowNanos);
        if (activeCooldowns == 0) {
            return unwrapReadOnlyIds(leaseStore.listDueTaskIds(limit));
        }
        int fetchLimit = Math.min(INTERNAL_CANDIDATE_LIMIT, Math.max(limit, limit + activeCooldowns));
        List<UUID> raw = unwrapReadOnlyIds(leaseStore.listDueTaskIds(fetchLimit));
        if (raw.isEmpty()) {
            return raw;
        }
        List<UUID> filtered = new ArrayList<>(Math.min(limit, raw.size()));
        for (UUID id : raw) {
            Long cooldownUntil = claimLockCooldowns.get(id);
            if (cooldownUntil != null && cooldownUntil - nowNanos > 0L) {
                continue;
            }
            filtered.add(id);
            if (filtered.size() >= limit) {
                break;
            }
        }
        return filtered;
    }

    private List<UUID> unwrapReadOnlyIds(ReadIdsResult result) {
        observability.notifyDbCall(result.dbCall());
        if (result.failure() != null) {
            throw result.failure();
        }
        return result.ids();
    }

    private long claimLockBackoffNanos() {
        long ms = Math.min(MAX_LOCK_BACKOFF_MS, Math.max(MIN_LOCK_BACKOFF_MS, scanInterval.toMillis() * 3L));
        return TimeUnit.MILLISECONDS.toNanos(ms);
    }

    private int pruneAndCountLockCooldowns(long nowNanos) {
        if (claimLockCooldowns.isEmpty()) {
            return 0;
        }
        int active = 0;
        for (var entry : claimLockCooldowns.entrySet()) {
            if (entry.getValue() - nowNanos <= 0L) {
                claimLockCooldowns.remove(entry.getKey(), entry.getValue());
            } else {
                active++;
            }
        }
        return active;
    }

    private IdlePlan capIdlePlanByLockCooldown(IdlePlan basePlan) {
        if (claimLockCooldowns.isEmpty()) {
            return basePlan;
        }
        long nowNanos = nanoClock.getAsLong();
        long minRemainingNanos = Long.MAX_VALUE;
        for (var entry : claimLockCooldowns.entrySet()) {
            long rem = entry.getValue() - nowNanos;
            if (rem <= 0L) {
                claimLockCooldowns.remove(entry.getKey(), entry.getValue());
            } else if (rem < minRemainingNanos) {
                minRemainingNanos = rem;
            }
        }
        if (minRemainingNanos == Long.MAX_VALUE) {
            return basePlan;
        }
        Duration cooldownWait = Duration.ofMillis(Math.max(1L, TimeUnit.NANOSECONDS.toMillis(minRemainingNanos)));
        if (cooldownWait.compareTo(basePlan.timeout()) < 0) {
            // 锁冷却提前截短等待后，实际唤醒原因不再是 Redis 队头到期，必须清除 headDueBounded 防止误归因
            return new IdlePlan(cooldownWait, basePlan.headWait(), false);
        }
        return basePlan;
    }

    private IdlePlan waitForNextHead(int observedAck) {
        if (redisIndex == null) {
            return new IdlePlan(scanInterval, null, false);
        }
        if (!redisDiscoveryAvailable) {
            return new IdlePlan(offlineScanInterval, null, false);
        }
        long baseMaxWait = Math.min(scanInterval.toMillis(),
                TimeUnit.NANOSECONDS.toMillis(nextDbFallbackNanos - nanoClock.getAsLong()));
        long maxWait = baseMaxWait;
        RedisHeadWait headWait = null;
        boolean headDueBounded = false;
        try {
            Long head = redisIndex.headEpochMillis();
            if (head != null) {
                long headWaitMs = Math.max(25L, head - epochMillisClock.getAsLong());
                // 仅当等待时长确实由 Redis 队头决定（未被扫描/兜底窗口截断）时才允许标记 REDIS_HEAD_DUE
                headDueBounded = headWaitMs <= baseMaxWait;
                maxWait = Math.min(baseMaxWait, headWaitMs);
                headWait = new RedisHeadWait(head, observedAck);
            }
        } catch (RuntimeException ex) {
            redisDiscoveryFailed(ex);
            maxWait = Math.min(baseMaxWait, offlineScanInterval.toMillis());
            headDueBounded = false;
        }
        return new IdlePlan(Duration.ofMillis(Math.max(1L, maxWait)), headWait, headDueBounded);
    }

    private List<UUID> popFromRedis(int reserved) {
        int ack = redisSubscriptionAcks.get();
        if (!redisDiscoveryAvailable && ack == lastDiscoveryAck
                && nanoClock.getAsLong() - redisDiscoveryRetryAtNanos < 0L) {
            return List.of();
        }
        lastDiscoveryAck = ack;
        try {
            List<UUID> popped = redisIndex.popDue(epochMillisClock.getAsLong(), reserved);
            redisDiscoveryAvailable = true;
            redisDiscoveryRetryAtNanos = 0L;
            if (!popped.isEmpty()) {
                redisPops.addAndGet(popped.size());
                return popped;
            }
        } catch (RuntimeException ex) {
            redisDiscoveryFailed(ex);
        }
        return List.of();
    }

    private Duration currentScanInterval() {
        return redisDiscoveryAvailable ? scanInterval : offlineScanInterval;
    }

    private void redisDiscoveryFailed(RuntimeException ex) {
        if (redisDiscoveryAvailable) {
            log.warn("DeferX Redis 发现失败，回退 DB: " + ex);
        }
        redisDiscoveryAvailable = false;
        long retryAfterMillis = Math.max(MIN_REDIS_DISCOVERY_RETRY_MS, offlineScanInterval.toMillis());
        redisDiscoveryRetryAtNanos = nanoClock.getAsLong() + TimeUnit.MILLISECONDS.toNanos(retryAfterMillis);
    }

    record RoundObservation(long redisWakeVersion, int subscriptionAcks) {
    }

    record DiscoveryBatch(List<UUID> ids, DiscoverySource source, Long discoveredAtNanos) {
    }

    record IdlePlan(Duration timeout, RedisHeadWait headWait, boolean headDueBounded) {
    }
}
