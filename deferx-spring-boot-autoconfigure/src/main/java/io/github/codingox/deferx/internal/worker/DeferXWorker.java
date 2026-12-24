package io.github.codingox.deferx.internal.worker;

import io.github.codingox.deferx.DeferXContext;
import io.github.codingox.deferx.NonRetryableDeferXException;
import io.github.codingox.deferx.autoconfigure.DeferXProperties;
import io.github.codingox.deferx.internal.event.DeferXEventCodec;
import io.github.codingox.deferx.internal.event.DeferXEventMetadata;
import io.github.codingox.deferx.internal.event.DeferXEventRegistry;
import io.github.codingox.deferx.internal.jdbc.DeferXJdbcResources;
import io.github.codingox.deferx.internal.jdbc.DeferXTaskRepository;
import io.github.codingox.deferx.internal.redis.DeferXRedisIndex;
import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.context.SmartLifecycle;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.time.Duration;
import java.time.Instant;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * DeferX Worker（支持纯 DB 与可选 Redis 加速）：先预留本地执行槽，再非锁定发现到期候选，
 * 短事务锁定并采样 DB 时间裁决领取后，才交由固定大小执行池调用真实 Spring 代理监听并回写成功。
 *
 * <p>领取事务与监听调用隔离；监听必须在领取提交确认之后、成功回写之前执行。
 * 执行中的独立续租不占用执行槽：锁主键后再采样 DB 时间，仅 {@code lease_until > dbNow} 且 token 未变才延长租约。
 * 续租线程池宽度与执行槽相同，单个任务的行锁等待不得占满全部续租能力；领取先登记再解码，旧轮次不得覆盖新领取的续租表项。
 * 过期恢复由独立调度驱动，不以空闲执行槽为前提：锁后确认 token 未变且 {@code lease_until <= dbNow}，
 * 不改 attempts，按监听覆盖的封顶指数退避回到 PENDING；额度耗尽则 FAILED。
 * 监听普通失败在仍持有本轮执行权时按当前监听退避回 PENDING，写入脱敏 last_error，不改 attempts / max_attempts。
 * Redis 模式下仍按 {@code scanInterval} 保留独立 DB 兜底扫描机会，不被持续 Redis 流量饿死。
 * 领取循环绑定 {@code start()} 时捕获的 {@code execPool}：领取前、提交后与循环入口均核验仍是当前池，
 * 失配则还槽并唤醒等待循环，不得把旧世代领取交进 {@code stop} 超时后再 {@code start} 的新池。
 * {@code deferx.worker.enabled=false} 时不启动调度线程、不领取、不恢复。</p>
 *
 * @author CodingOX
 * @since 2026-12-23
 */
public final class DeferXWorker implements SmartLifecycle, DisposableBean {

    private static final Log log = LogFactory.getLog(DeferXWorker.class);
    private static final int INTERNAL_CANDIDATE_LIMIT = 32;
    private static final long MAX_EMPTY_CLAIM_BACKOFF_MS = 200L;
    private static final long MIN_REDIS_DISCOVERY_RETRY_MS = 1000L;

    private final boolean enabled;
    private final int concurrency;
    private final Duration scanInterval;
    private final Duration offlineScanInterval;
    private final Duration recoveryInterval;
    private final Duration leaseDuration;
    private final Duration renewInterval;
    private final Duration maxDuration;
    private final Duration shutdownTimeout;
    private final Duration defaultInitialBackoff;
    private final Duration defaultMaxBackoff;
    private final Semaphore slots;
    private final ConcurrentMap<UUID, ClaimedTask> inFlight = new ConcurrentHashMap<>();
    private final DeferXTaskRepository taskRepository;
    private final DeferXEventRegistry eventRegistry;
    private final DeferXEventCodec eventCodec;
    private final DeferXRedisIndex redisIndex;
    private final TransactionTemplate shortTx;
    private final Object monitor = new Object();
    private long redisWakeVersion;
    private final Object lifecycleLock = new Object();
    private final AtomicInteger fullLoadSkips = new AtomicInteger();
    private final AtomicInteger redisPops = new AtomicInteger();
    private final AtomicInteger dbFallbackScans = new AtomicInteger();
    private volatile RedisHeadWait lastRedisHeadWait;
    private volatile int redisPopsAtLastIdle;
    private final AtomicInteger redisWakeSignals = new AtomicInteger();
    private final AtomicInteger redisSubscriptionAcks = new AtomicInteger();
    private int lastDiscoveryAck;
    private final AtomicInteger execThreadSeq = new AtomicInteger();

    private volatile boolean running;
    private boolean redisDiscoveryAvailable = true;
    private long redisDiscoveryRetryAtNanos;
    private volatile long nextDbFallbackNanos;
    private Thread loopThread;
    private volatile ThreadPoolExecutor execPool;
    private volatile ScheduledExecutorService renewScheduler;
    private volatile ScheduledExecutorService recoveryScheduler;

    public DeferXWorker(
            DeferXJdbcResources resources,
            DeferXEventRegistry eventRegistry,
            DeferXProperties properties,
            DeferXEventCodec eventCodec) {
        this(resources, eventRegistry, properties, eventCodec, new DeferXTaskRepository(resources), null);
    }

    public DeferXWorker(
            DeferXJdbcResources resources,
            DeferXEventRegistry eventRegistry,
            DeferXProperties properties,
            DeferXEventCodec eventCodec,
            DeferXRedisIndex redisIndex) {
        this(resources, eventRegistry, properties, eventCodec, new DeferXTaskRepository(resources), redisIndex);
    }

    public DeferXWorker(
            DeferXJdbcResources resources,
            DeferXEventRegistry eventRegistry,
            DeferXProperties properties,
            DeferXEventCodec eventCodec,
            DeferXTaskRepository taskRepository,
            DeferXRedisIndex redisIndex) {
        validateProperties(properties);
        this.enabled = properties.getWorker().isEnabled();
        this.concurrency = properties.getWorker().getConcurrency();
        this.scanInterval = resolveScanInterval(properties, redisIndex);
        this.offlineScanInterval = resolveScanInterval(properties, null);
        this.recoveryInterval = properties.getWorker().getRecoveryInterval();
        this.leaseDuration = properties.getExecution().getLeaseDuration();
        this.defaultInitialBackoff = properties.getRetry().getInitialBackoff();
        this.defaultMaxBackoff = properties.getRetry().getMaxBackoff();
        this.renewInterval = properties.getExecution().getRenewInterval();
        this.maxDuration = properties.getExecution().getMaxDuration();
        this.shutdownTimeout = properties.getWorker().getShutdownTimeout();
        this.slots = new Semaphore(this.concurrency);
        this.taskRepository = taskRepository;
        this.eventRegistry = eventRegistry;
        this.eventCodec = eventCodec;
        this.redisIndex = redisIndex;
        TransactionTemplate tx = new TransactionTemplate(resources.transactionManager());
        tx.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        this.shortTx = tx;
    }

    private static void validateProperties(DeferXProperties properties) {
        DeferXProperties.Worker worker = properties.getWorker();
        DeferXProperties.Execution execution = properties.getExecution();
        if (worker.getConcurrency() < 1) {
            throw new IllegalStateException(
                    "deferx.worker.concurrency 必须 >= 1，当前: " + worker.getConcurrency());
        }
        Duration scan = worker.getScanInterval();
        if (scan != null && (scan.isZero() || scan.isNegative())) {
            throw new IllegalStateException(
                    "deferx.worker.scan-interval 必须为正时长，当前: " + scan);
        }
        Duration shutdown = worker.getShutdownTimeout();
        if (shutdown == null || shutdown.isNegative()) {
            throw new IllegalStateException(
                    "deferx.worker.shutdown-timeout 必须为非负时长，当前: " + shutdown);
        }
        Duration recovery = worker.getRecoveryInterval();
        if (recovery == null || recovery.compareTo(Duration.ofMillis(1)) < 0) {
            throw new IllegalStateException(
                    "deferx.worker.recovery-interval 必须至少为 1ms，当前: " + recovery);
        }
        Duration lease = execution.getLeaseDuration();
        if (lease == null || lease.compareTo(Duration.ofMillis(1)) < 0) {
            throw new IllegalStateException(
                    "deferx.execution.lease-duration 必须至少为 1ms，当前: " + lease);
        }
        Duration renew = execution.getRenewInterval();
        if (renew == null || renew.compareTo(Duration.ofMillis(1)) < 0) {
            throw new IllegalStateException(
                    "deferx.execution.renew-interval 必须至少为 1ms，当前: " + renew);
        }
        Duration max = execution.getMaxDuration();
        if (max == null || max.compareTo(lease) < 0) {
            throw new IllegalStateException(
                    "deferx.execution.max-duration (" + max
                            + ") 不得小于 deferx.execution.lease-duration (" + lease + ")");
        }
    }

    @Override
    public boolean isAutoStartup() {
        return enabled;
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    @Override
    public void start() {
        if (!enabled) {
            return;
        }
        synchronized (lifecycleLock) {
            if (running) {
                return;
            }
            running = true;
            nextDbFallbackNanos = System.nanoTime() + scanInterval.toNanos();
            redisDiscoveryAvailable = true;
            redisDiscoveryRetryAtNanos = 0L;
            ThreadPoolExecutor generation = newExecPool();
            execPool = generation;
            renewScheduler = newRenewScheduler();
            recoveryScheduler = newRecoveryScheduler();
            recoveryScheduler.scheduleWithFixedDelay(
                    this::runRecoverySafely,
                    recoveryInterval.toMillis(),
                    recoveryInterval.toMillis(),
                    TimeUnit.MILLISECONDS);
            // 世代必须在创建线程时捕获：旧线程若晚于二次 start 才进入 runLoop，
            // 不得把新池误认成本轮身份，与新循环并行扫描。
            Thread thread = new Thread(() -> runLoop(generation), "deferx-worker");
            thread.setDaemon(true);
            loopThread = thread;
            thread.start();
        }
    }

    private ScheduledExecutorService newRenewScheduler() {
        AtomicInteger renewThreadSeq = new AtomicInteger();
        // 续租并发与执行槽同宽：单个任务的行锁等待不能占满全部续租能力
        return Executors.newScheduledThreadPool(Math.max(1, concurrency), r -> {
            Thread t = new Thread(r, "deferx-worker-renew-" + renewThreadSeq.incrementAndGet());
            t.setDaemon(true);
            return t;
        });
    }

    private ScheduledExecutorService newRecoveryScheduler() {
        return Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "deferx-worker-recover");
            t.setDaemon(true);
            return t;
        });
    }

    private ThreadPoolExecutor newExecPool() {
        int queueCapacity = Math.max(concurrency, INTERNAL_CANDIDATE_LIMIT);
        ThreadFactory factory = r -> {
            Thread t = new Thread(r, "deferx-worker-exec-" + execThreadSeq.incrementAndGet());
            t.setDaemon(true);
            return t;
        };
        return new ThreadPoolExecutor(
                concurrency,
                concurrency,
                0L,
                TimeUnit.MILLISECONDS,
                new LinkedBlockingQueue<>(queueCapacity),
                factory
        );
    }

    @Override
    public void stop() {
        synchronized (lifecycleLock) {
            long deadlineNanos = System.nanoTime() + shutdownTimeout.toNanos();
            running = false;
            wake();
            Thread thread = loopThread;
            loopThread = null;
            ThreadPoolExecutor pool = execPool;
            execPool = null;
            if (thread != null) {
                // 关停只关闸门并唤醒循环，不打断领取线程：进行中的领取事务必须提交，
                // 否则已占用的 attempts/租约会回滚，迟到提交无法按 W-03 消耗一次领取。
                long remainingMs = remainingMillis(deadlineNanos);
                if (remainingMs > 0L) {
                    try {
                        thread.join(remainingMs);
                    } catch (InterruptedException ex) {
                        Thread.currentThread().interrupt();
                    }
                }
            }
            if (pool != null) {
                pool.shutdown();
                long remainingMs = remainingMillis(deadlineNanos);
                try {
                    if (!pool.awaitTermination(Math.max(0L, remainingMs), TimeUnit.MILLISECONDS)) {
                        log.warn("DeferX Worker 关停超时，仍有在途执行任务未退出");
                    }
                } catch (InterruptedException ex) {
                    Thread.currentThread().interrupt();
                }
            }
            // 关停预算内仍为在途监听续租；执行池等待结束后再停续租与恢复线程
            ScheduledExecutorService renew = renewScheduler;
            renewScheduler = null;
            if (renew != null) {
                renew.shutdownNow();
                long remainingMs = remainingMillis(deadlineNanos);
                try {
                    if (!renew.awaitTermination(Math.max(0L, remainingMs), TimeUnit.MILLISECONDS)) {
                        log.warn("DeferX Worker 续租线程关停超时");
                    }
                } catch (InterruptedException ex) {
                    Thread.currentThread().interrupt();
                }
            }
            ScheduledExecutorService recovery = recoveryScheduler;
            recoveryScheduler = null;
            if (recovery != null) {
                recovery.shutdownNow();
                long remainingMs = remainingMillis(deadlineNanos);
                try {
                    if (!recovery.awaitTermination(Math.max(0L, remainingMs), TimeUnit.MILLISECONDS)) {
                        log.warn("DeferX Worker 恢复线程关停超时");
                    }
                } catch (InterruptedException ex) {
                    Thread.currentThread().interrupt();
                }
            }
        }
    }

    private static long remainingMillis(long deadlineNanos) {
        long remainingNanos = deadlineNanos - System.nanoTime();
        if (remainingNanos <= 0L) {
            return 0L;
        }
        return TimeUnit.NANOSECONDS.toMillis(remainingNanos);
    }

    @Override
    public void destroy() {
        stop();
    }

    /**
     * 测试可见接缝：本实例因本地满载（reserved==0）而未发起候选拉取的扫描次数。
     */
    public int fullLoadSkipCount() {
        return fullLoadSkips.get();
    }

    /**
     * 测试可见接缝：Lua 实际弹出并从 ZSET 移除的成员累计数。未接 Redis 或未真正弹出时恒为 0。
     */
    public int redisPopCount() {
        return redisPops.get();
    }

    /**
     * 测试可见接缝：Redis 模式下触发独立 DB 兜底扫描的次数（含按 scanInterval 周期兜底与 Redis 空/异常回退）。
     */
    public int dbFallbackScanCount() {
        return dbFallbackScans.get();
    }

    /** 测试可见接缝：实际按 Redis 非空队头进入等待时的分值和扫描前的订阅确认数。 */
    public RedisHeadWait lastRedisHeadWait() {
        return lastRedisHeadWait;
    }

    public record RedisHeadWait(long score, int subscriptionAcks) {}

    /** 测试可见接缝：最近进入空扫描等待时，该循环已处理完的 Redis 弹出成员数。 */
    public int redisPopsAtLastIdle() {
        return redisPopsAtLastIdle;
    }

    /** 测试可见接缝：收到频道消息后发出的信号数（不含订阅 ACK）。 */
    public int redisWakeSignalCount() {
        return redisWakeSignals.get();
    }

    public int redisSubscriptionAckCount() {
        return redisSubscriptionAcks.get();
    }

    private void runLoop(ThreadPoolExecutor generation) {
        // 绑定 start() 当时传入的执行池。零预算 stop 后再 start 会换新池，旧循环不得向新池交接。
        while (running && execPool == generation && !Thread.currentThread().isInterrupted()) {
            try {
                scanOnce(generation);
            } catch (RuntimeException ex) {
                if (!running || execPool != generation) {
                    return;
                }
                log.warn("DeferX Worker 扫描循环异常，将等待下次扫描", ex);
                awaitIdle(scanInterval);
            }
        }
    }

    private void scanOnce(ThreadPoolExecutor generation) {
        long observedWake;
        int observedAck;
        synchronized (monitor) {
            observedWake = redisWakeVersion;
            observedAck = redisSubscriptionAcks.get();
        }
        int want = Math.min(slots.availablePermits(), INTERNAL_CANDIDATE_LIMIT);
        int reserved = 0;
        for (int i = 0; i < want; i++) {
            if (!slots.tryAcquire()) {
                break;
            }
            reserved++;
        }
        if (reserved == 0) {
            // 满载只等还槽，不预领、不拉取候选
            fullLoadSkips.incrementAndGet();
            awaitSignal();
            return;
        }

        int remaining = reserved;
        List<UUID> due;
        try {
            due = discoverDue(reserved);
        } catch (Throwable ex) {
            releaseUnusedSlots(remaining);
            throw ex;
        }

        if (due.size() > reserved) {
            due = due.subList(0, reserved);
        }
        int unused = reserved - due.size();
        if (unused > 0) {
            releaseUnusedSlots(unused);
            remaining -= unused;
        }
        if (due.isEmpty()) {
            // 空查归还未用槽后进入扫描等待，不能因此自唤醒空转
            awaitIdle(waitForNextHead(observedAck), observedWake);
            return;
        }

        int claimedCount = 0;
        boolean hadClaimError = false;
        try {
            for (UUID taskId : due) {
                if (!running || execPool != generation) {
                    break;
                }
                ClaimedTask claimed;
                try {
                    claimed = claim(taskId);
                } catch (RuntimeException ex) {
                    // 锁超时或 SQL 异常不是“明确失权”，本轮未领成就归还槽，不调用监听
                    hadClaimError = true;
                    releaseUnusedSlots(1);
                    remaining--;
                    log.warn("DeferX 领取任务失败: " + taskId, ex);
                    continue;
                }
                if (claimed == null) {
                    releaseUnusedSlots(1);
                    remaining--;
                    continue;
                }
                if (!running || execPool != generation) {
                    // 本轮闸门已关或 Worker 已进入新世代：不向新池交接，任务交由 DB 租约恢复
                    break;
                }
                try {
                    generation.execute(() -> {
                        try {
                            executeClaimed(claimed);
                        } catch (Throwable ex) {
                            log.warn("DeferX 执行已领取任务失败: " + claimed.taskId(), ex);
                        } finally {
                            releaseSlotAfterWork();
                        }
                    });
                    // 槽位正式移交给执行线程的 finally 释放
                    remaining--;
                    claimedCount++;
                } catch (RejectedExecutionException ex) {
                    // 执行池正在关停拒绝接收：不再启动监听，由外层 finally 归还当前与剩余槽位
                    break;
                }
            }
        } finally {
            if (remaining > 0) {
                releaseUnusedSlots(remaining);
            }
        }

        // 候选非空但本轮零领取时必须短暂退避/等待，杜绝 0ms 热空转打满 CPU 与连接池
        if (running && claimedCount == 0) {
            Duration backoff = hadClaimError
                    ? scanInterval
                    : Duration.ofMillis(Math.min(Math.max(1L, scanInterval.toMillis()), MAX_EMPTY_CLAIM_BACKOFF_MS));
            awaitIdle(backoff);
        }
    }

    /**
     * Redis 模式下按 {@code scanInterval} 保留独立 DB 兜底扫描机会，防止持续 Redis 流量饿死 DB 补偿；
     * 未到 DB 兜底周期时优先走 Redis Lua 弹出，为空或异常再回退 {@code listDueTaskIds}。
     */
    private List<UUID> discoverDue(int reserved) {
        if (redisIndex == null) {
            return taskRepository.listDueTaskIds(reserved);
        }
        long nowNanos = System.nanoTime();
        if (nowNanos - nextDbFallbackNanos >= 0L) {
            // 先推进下次兜底时刻，避免本轮查空或异常时紧接着重复触发 DB 兜底
            nextDbFallbackNanos = nowNanos + scanInterval.toNanos();
            dbFallbackScans.incrementAndGet();
            List<UUID> dbDue = taskRepository.listDueTaskIds(reserved);
            if (!dbDue.isEmpty()) {
                return dbDue;
            }
            return popFromRedis(reserved);
        }
        List<UUID> popped = popFromRedis(reserved);
        if (!popped.isEmpty()) {
            return popped;
        }
        nextDbFallbackNanos = System.nanoTime() + currentScanInterval().toNanos();
        dbFallbackScans.incrementAndGet();
        return taskRepository.listDueTaskIds(reserved);
    }

    private List<UUID> popFromRedis(int reserved) {
        int ack = redisSubscriptionAcks.get();
        if (!redisDiscoveryAvailable && ack == lastDiscoveryAck
                && System.nanoTime() - redisDiscoveryRetryAtNanos < 0L) {
            return List.of();
        }
        lastDiscoveryAck = ack;
        try {
            List<UUID> popped = redisIndex.popDue(Instant.now().toEpochMilli(), reserved);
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

    /**
     * 短事务领取：先锁主键，再新语句采样 DB 时间，条件满足才写入 PROCESSING。
     */
    private ClaimedTask claim(UUID taskId) {
        return shortTx.execute(status -> {
            var locked = taskRepository.lockByIdForUpdate(taskId);
            if (locked.isEmpty()) {
                return null;
            }
            DeferXTaskRepository.LockedTaskRow row = locked.get();
            Instant dbNow = taskRepository.queryDbNow();
            if (row.status() != DeferXTaskRepository.STATUS_PENDING
                    || row.executeAt().isAfter(dbNow)
                    || row.attempts() >= row.maxAttempts()) {
                return null;
            }
            UUID claimToken = UUID.randomUUID();
            int newAttempts = row.attempts() + 1;
            Instant leaseUntil = dbNow.plus(leaseDuration);
            Instant executionDeadline = dbNow.plus(maxDuration);
            if (leaseUntil.isAfter(executionDeadline)) {
                leaseUntil = executionDeadline;
            }
            boolean updated = taskRepository.markClaimed(
                    taskId, newAttempts, claimToken, dbNow, leaseUntil, executionDeadline);
            if (!updated) {
                return null;
            }
            return new ClaimedTask(
                    taskId,
                    claimToken,
                    row.eventType(),
                    row.payload(),
                    row.businessKey(),
                    newAttempts,
                    row.maxAttempts()
            );
        });
    }

    private void executeClaimed(ClaimedTask claimed) {
        DeferXEventMetadata metadata = eventRegistry.findByTypeName(claimed.eventType());
        if (metadata == null) {
            log.warn("DeferX 未找到事件类型路由，跳过监听执行: taskId=" + claimed.taskId()
                    + ", eventType=" + claimed.eventType());
            completeRoutingFailure(claimed);
            return;
        }
        // 先按本轮领取登记，避免解码停顿期间被同任务新领取覆盖后续续租表项
        inFlight.put(claimed.taskId(), claimed);
        try {
            Object event;
            try {
                event = eventCodec.decode(
                        claimed.payload(),
                        metadata.eventClass(),
                        metadata.keyDescriptor(),
                        claimed.businessKey());
            } catch (RuntimeException ex) {
                log.warn("DeferX 任务载荷解码失败: " + claimed.taskId(), ex);
                completeDecodeFailure(claimed, metadata, ex);
                return;
            }
            scheduleNextRenew(claimed);
            // 领取事务已提交。监听不得包在任何 DeferX TransactionTemplate 内，以免占用回写连接。
            Throwable failure = invokeListener(metadata, event, claimed);
            if (failure == null) {
                shortTx.execute(status -> completeSuccessInCurrentTx(claimed));
                return;
            }
            completeOrdinaryFailure(claimed, metadata, failure);
        } finally {
            inFlight.remove(claimed.taskId(), claimed);
        }
    }

    /**
     * 按 renew-interval 为在途任务排队下一次续租。在途续租未结束前不重叠发起。
     */
    private void scheduleNextRenew(ClaimedTask claimed) {
        ScheduledExecutorService scheduler = renewScheduler;
        if (scheduler == null || inFlight.get(claimed.taskId()) != claimed) {
            return;
        }
        try {
            scheduler.schedule(() -> runOneRenew(claimed), renewInterval.toMillis(), TimeUnit.MILLISECONDS);
        } catch (RejectedExecutionException ignored) {
            // 续租调度器已关停，不再发起
        }
    }

    private void runOneRenew(ClaimedTask claimed) {
        if (inFlight.get(claimed.taskId()) != claimed) {
            return;
        }
        try {
            renewLease(claimed);
        } catch (RuntimeException ex) {
            // 锁超时或 SQL 异常不是明确失权，由独立恢复流程按 DB 实际租约处理
            log.warn("DeferX 续租失败: " + claimed.taskId(), ex);
        } finally {
            if (inFlight.get(claimed.taskId()) == claimed) {
                scheduleNextRenew(claimed);
            }
        }
    }

    /**
     * 短事务锁主键后另采 DB 时间：租约仍有效才延长；跨过旧租约则拒绝，影响行数 0，租约保持原值。
     */
    private boolean renewLease(ClaimedTask claimed) {
        Boolean renewed = shortTx.execute(status -> {
            var locked = taskRepository.lockByIdForUpdate(claimed.taskId());
            if (locked.isEmpty()) {
                return false;
            }
            DeferXTaskRepository.LockedTaskRow row = locked.get();
            Instant dbNow = taskRepository.queryDbNow();
            if (row.status() != DeferXTaskRepository.STATUS_PROCESSING
                    || !claimed.claimToken().equals(row.claimToken())
                    || row.leaseUntil() == null
                    || !row.leaseUntil().isAfter(dbNow)) {
                return false;
            }
            Instant newLease = dbNow.plus(leaseDuration);
            Instant deadline = row.executionDeadline();
            if (deadline != null && newLease.isAfter(deadline)) {
                newLease = deadline;
            }
            if (!newLease.isAfter(dbNow)) {
                return false;
            }
            return taskRepository.markLeaseRenewed(
                    claimed.taskId(), claimed.claimToken(), newLease, dbNow);
        });
        return Boolean.TRUE.equals(renewed);
    }

    /**
     * 独立恢复扫描：不占用执行槽。异常不得打掉调度线程。
     */
    private void runRecoverySafely() {
        if (!running) {
            return;
        }
        try {
            List<UUID> expired = taskRepository.listExpiredProcessingIds(INTERNAL_CANDIDATE_LIMIT);
            for (UUID taskId : expired) {
                if (!running) {
                    return;
                }
                try {
                    recoverOne(taskId);
                } catch (RuntimeException ex) {
                    log.warn("DeferX 过期恢复失败: " + taskId, ex);
                }
            }
        } catch (RuntimeException ex) {
            log.warn("DeferX 过期恢复扫描异常", ex);
        }
    }

    /**
     * 短事务锁主键后另采 DB 时间：token 未变且租约已过期才恢复；不改 attempts。
     */
    private void recoverOne(UUID taskId) {
        RecoveryWrite write = shortTx.execute(status -> {
            var locked = taskRepository.lockByIdForUpdate(taskId);
            if (locked.isEmpty()) {
                return RecoveryWrite.NONE;
            }
            DeferXTaskRepository.LockedTaskRow row = locked.get();
            Instant dbNow = taskRepository.queryDbNow();
            if (row.status() != DeferXTaskRepository.STATUS_PROCESSING
                    || row.claimToken() == null
                    || row.leaseUntil() == null
                    || row.leaseUntil().isAfter(dbNow)) {
                return RecoveryWrite.NONE;
            }
            DeferXEventMetadata metadata = eventRegistry.findByTypeName(row.eventType());
            // 无路由记 ROUTE:missing；有路由宕机恢复记 LEASE:expired，均不进监听。
            String lastError = metadata == null
                    ? DeferXLastErrorSanitizer.routeMissing()
                    : DeferXLastErrorSanitizer.leaseExpired();
            if (row.attempts() >= row.maxAttempts()) {
                boolean failed = taskRepository.markExpiredFailed(
                        taskId, row.claimToken(), lastError, dbNow);
                return failed ? RecoveryWrite.failed() : RecoveryWrite.NONE;
            }
            Duration initial = defaultInitialBackoff;
            Duration max = defaultMaxBackoff;
            if (metadata != null) {
                initial = metadata.resolvedInitialBackoff();
                max = metadata.resolvedMaxBackoff();
            }
            Instant executeAt = dbNow.plus(computeBackoff(row.attempts(), initial, max));
            boolean pending = taskRepository.markExpiredRecoveredPending(
                    taskId, row.claimToken(), executeAt, lastError, dbNow);
            return pending ? RecoveryWrite.pending(taskId, executeAt) : RecoveryWrite.NONE;
        });
        if (write == null || !write.written()) {
            return;
        }
        if (write.executeAt() != null && redisIndex != null) {
            try {
                redisIndex.enqueue(write.taskId(), write.executeAt().toEpochMilli());
            } catch (RuntimeException ex) {
                log.warn("DeferX 过期恢复后写入 Redis 索引失败: " + write.taskId(), ex);
            }
        }
        wake();
    }

    /**
     * 封顶指数退避，无抖动。{@code attempts} 为已消耗次数（首次过期恢复为 1 → initialBackoff）。
     */
    private static Duration computeBackoff(int attempts, Duration initial, Duration max) {
        Duration boundedInitial = initial == null ? Duration.ZERO : initial;
        Duration boundedMax = max == null ? boundedInitial : max;
        if (boundedInitial.compareTo(boundedMax) > 0) {
            boundedMax = boundedInitial;
        }
        // 普通失败和过期恢复共享此计算。不能先转毫秒，否则 0.5ms 从第二轮起仍会变成零。
        // 每次最多翻倍到上限；用剩余额度比较，避免乘法溢出，也不依赖位移宽度。
        Duration delay = boundedInitial;
        if (delay.isZero()) {
            return delay;
        }
        for (int round = 1; round < attempts && delay.compareTo(boundedMax) < 0; round++) {
            if (delay.compareTo(boundedMax.minus(delay)) >= 0) {
                delay = boundedMax;
                break;
            }
            delay = delay.multipliedBy(2);
        }

        // DB 裁决时间已对齐毫秒；只在最终结果仍有尾数时向上补齐，不能提前触发下一轮。
        int remainder = delay.getNano() % 1_000_000;
        if (remainder == 0) {
            return delay;
        }
        try {
            return delay.plusNanos(1_000_000 - remainder);
        } catch (ArithmeticException overflow) {
            // 极限 Duration 的下一毫秒不可表示，沿用原有的溢出封顶保护。
            return boundedMax;
        }
    }

    private Throwable invokeListener(DeferXEventMetadata metadata, Object event, ClaimedTask claimed) {
        try {
            Method method = metadata.invocableMethod();
            if (metadata.acceptsContext()) {
                method.invoke(
                        metadata.listenerBean(),
                        event,
                        new WorkerDeferXContext(claimed.taskId(), claimed.attempts(), claimed.maxAttempts())
                );
            } else {
                method.invoke(metadata.listenerBean(), event);
            }
            return null;
        } catch (InvocationTargetException ex) {
            Throwable cause = ex.getCause() != null ? ex.getCause() : ex;
            log.warn("DeferX 监听执行失败: " + claimed.taskId(), cause);
            return cause;
        } catch (IllegalAccessException ex) {
            throw new IllegalStateException("无法调用 DeferX 监听方法: " + metadata.invocableMethod(), ex);
        }
    }

    /**
     * 普通可重试失败：仍持有本轮 token 且租约未过期时写回 PENDING，
     * 按当前监听封顶指数退避后移 execute_at，不改 attempts。
     */
    private void completeOrdinaryFailure(
            ClaimedTask claimed, DeferXEventMetadata metadata, Throwable failure) {
        String lastError = DeferXLastErrorSanitizer.listenerFailure(failure);
        if (isNonRetryable(failure) || claimed.attempts() >= claimed.maxAttempts()) {
            completeTerminalFailure(claimed, lastError);
            return;
        }
        completeRetryPending(
                claimed,
                lastError,
                metadata.resolvedInitialBackoff(),
                metadata.resolvedMaxBackoff());
    }

    /**
     * 有路由但载荷无法解码：不进监听，按当前监听 overlay 退避写 PENDING；额度耗尽则 FAILED。
     */
    private void completeDecodeFailure(
            ClaimedTask claimed, DeferXEventMetadata metadata, Throwable failure) {
        String lastError = DeferXLastErrorSanitizer.decodeFailure(failure);
        if (claimed.attempts() >= claimed.maxAttempts()) {
            completeTerminalFailure(claimed, lastError);
            return;
        }
        completeRetryPending(
                claimed,
                lastError,
                metadata.resolvedInitialBackoff(),
                metadata.resolvedMaxBackoff());
    }

    /**
     * 领取后找不到事件路由：不进监听，按全局退避写 PENDING；额度耗尽则 FAILED。
     */
    private void completeRoutingFailure(ClaimedTask claimed) {
        String lastError = DeferXLastErrorSanitizer.routeMissing();
        if (claimed.attempts() >= claimed.maxAttempts()) {
            completeTerminalFailure(claimed, lastError);
            return;
        }
        completeRetryPending(claimed, lastError, defaultInitialBackoff, defaultMaxBackoff);
    }

    private void completeRetryPending(
            ClaimedTask claimed, String lastError, Duration initial, Duration max) {
        RecoveryWrite write = shortTx.execute(status -> {
            var locked = taskRepository.lockByIdForUpdate(claimed.taskId());
            if (locked.isEmpty()) {
                return RecoveryWrite.NONE;
            }
            DeferXTaskRepository.LockedTaskRow row = locked.get();
            Instant dbNow = taskRepository.queryDbNow();
            if (row.status() != DeferXTaskRepository.STATUS_PROCESSING
                    || !claimed.claimToken().equals(row.claimToken())
                    || row.leaseUntil() == null
                    || !row.leaseUntil().isAfter(dbNow)) {
                log.warn("DeferX 失败重试回写未获执行权: " + claimed.taskId());
                return RecoveryWrite.NONE;
            }
            Instant executeAt = dbNow.plus(computeBackoff(claimed.attempts(), initial, max));
            boolean pending = taskRepository.markRetryPending(
                    claimed.taskId(), claimed.claimToken(), executeAt, lastError, dbNow);
            return pending ? RecoveryWrite.pending(claimed.taskId(), executeAt) : RecoveryWrite.NONE;
        });
        if (write == null || !write.written()) {
            return;
        }
        if (write.executeAt() != null && redisIndex != null) {
            try {
                redisIndex.enqueue(write.taskId(), write.executeAt().toEpochMilli());
            } catch (RuntimeException ex) {
                log.warn("DeferX 失败重试后写入 Redis 索引失败: " + write.taskId(), ex);
            }
        }
        wake();
    }

    /**
     * 监听失败且创建时额度已耗尽：仍持有本轮 token 且租约未过期时写 FAILED。
     */
    private void completeTerminalFailure(ClaimedTask claimed, String lastError) {
        Boolean written = shortTx.execute(status -> {
            var locked = taskRepository.lockByIdForUpdate(claimed.taskId());
            if (locked.isEmpty()) {
                return false;
            }
            DeferXTaskRepository.LockedTaskRow row = locked.get();
            Instant dbNow = taskRepository.queryDbNow();
            if (row.status() != DeferXTaskRepository.STATUS_PROCESSING
                    || !claimed.claimToken().equals(row.claimToken())
                    || row.leaseUntil() == null
                    || !row.leaseUntil().isAfter(dbNow)) {
                log.warn("DeferX 最终失败回写未获执行权: " + claimed.taskId());
                return false;
            }
            return taskRepository.markTerminalFailed(
                    claimed.taskId(), claimed.claimToken(), lastError, dbNow);
        });
        if (!Boolean.TRUE.equals(written)) {
            log.warn("DeferX 最终失败回写未生效: " + claimed.taskId());
        }
    }

    /**
     * 沿 cause 链识别显式不可重试异常；AOP 代理可能再包一层。
     */
    private static boolean isNonRetryable(Throwable failure) {
        // cause 可能回指前面的异常。按身份去重，不调用业务异常的 equals/hashCode；
        // 只要尚未命中显式标记，遇到重复节点就交回普通失败分支按行额度裁决。
        IdentityHashMap<Throwable, Boolean> visited = new IdentityHashMap<>();
        Throwable current = failure;
        while (current != null && visited.put(current, Boolean.TRUE) == null) {
            if (current instanceof NonRetryableDeferXException) {
                return true;
            }
            current = current.getCause();
        }
        return false;
    }

    /**
     * 当前回写事务内：锁主键、新采样 DB 时间，仅当仍持有本轮执行权才写 SUCCESS。
     */
    private boolean completeSuccessInCurrentTx(ClaimedTask claimed) {
        var locked = taskRepository.lockByIdForUpdate(claimed.taskId());
        if (locked.isEmpty()) {
            return false;
        }
        DeferXTaskRepository.LockedTaskRow row = locked.get();
        Instant dbNow = taskRepository.queryDbNow();
        if (row.status() != DeferXTaskRepository.STATUS_PROCESSING
                || !claimed.claimToken().equals(row.claimToken())
                || row.leaseUntil() == null
                || !row.leaseUntil().isAfter(dbNow)) {
            log.warn("DeferX 成功回写未获执行权: " + claimed.taskId());
            return false;
        }
        return taskRepository.markSuccess(claimed.taskId(), claimed.claimToken(), dbNow);
    }

    private void releaseUnusedSlots(int count) {
        if (count > 0) {
            slots.release(count);
            // 失配还槽时新循环可能正停在 awaitSignal；只 release 不 wake 会漏扫后续到期任务。
            wake();
        }
    }

    private void releaseSlotAfterWork() {
        slots.release();
        wake();
    }

    private void awaitSignal() {
        synchronized (monitor) {
            while (running && slots.availablePermits() == 0) {
                try {
                    monitor.wait();
                } catch (InterruptedException ex) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
        }
    }

    private void awaitIdle(Duration timeout) {
        synchronized (monitor) {
            if (!running) {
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

    private IdlePlan waitForNextHead(int observedAck) {
        if (redisIndex == null) {
            return new IdlePlan(scanInterval, null);
        }
        if (!redisDiscoveryAvailable) {
            return new IdlePlan(offlineScanInterval, null);
        }
        long maxWait = Math.min(scanInterval.toMillis(),
                TimeUnit.NANOSECONDS.toMillis(nextDbFallbackNanos - System.nanoTime()));
        RedisHeadWait headWait = null;
        try {
            Long head = redisIndex.headEpochMillis();
            if (head != null) {
                maxWait = Math.min(maxWait, Math.max(25L, head - System.currentTimeMillis()));
                headWait = new RedisHeadWait(head, observedAck);
            }
        } catch (RuntimeException ex) {
            redisDiscoveryFailed(ex);
            maxWait = Math.min(maxWait, offlineScanInterval.toMillis());
        }
        return new IdlePlan(Duration.ofMillis(Math.max(1, maxWait)), headWait);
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
        redisDiscoveryRetryAtNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(retryAfterMillis);
    }

    private record IdlePlan(Duration timeout, RedisHeadWait headWait) {}

    private void awaitIdle(IdlePlan plan, long observedWake) {
        synchronized (monitor) {
            if (running && observedWake == redisWakeVersion) {
                if (redisIndex != null) {
                    redisPopsAtLastIdle = redisPops.get();
                    lastRedisHeadWait = plan.headWait();
                }
                try {
                    monitor.wait(Math.max(1L, plan.timeout().toMillis()));
                } catch (InterruptedException ex) {
                    Thread.currentThread().interrupt();
                }
            }
        }
    }

    public void signalRedisWake() {
        synchronized (monitor) {
            redisWakeSignals.incrementAndGet();
            redisWakeVersion++;
            monitor.notifyAll();
        }
    }

    public void signalRedisSubscribed() {
        synchronized (monitor) {
            redisSubscriptionAcks.incrementAndGet();
            redisWakeVersion++;
            monitor.notifyAll();
        }
    }

    private void wake() {
        synchronized (monitor) {
            monitor.notifyAll();
        }
    }

    private static Duration resolveScanInterval(DeferXProperties properties, DeferXRedisIndex redisIndex) {
        Duration configured = properties.getWorker().getScanInterval();
        if (configured != null) {
            return configured;
        }
        // 未配置时：仅当 Redis 加速实际装配才默认 10s；纯 DB 或未装配时为 1s
        return redisIndex != null ? Duration.ofSeconds(10) : Duration.ofSeconds(1);
    }

    private record ClaimedTask(
            UUID taskId,
            UUID claimToken,
            String eventType,
            String payload,
            String businessKey,
            int attempts,
            int maxAttempts
    ) {
    }

    private record RecoveryWrite(boolean written, UUID taskId, Instant executeAt) {
        static final RecoveryWrite NONE = new RecoveryWrite(false, null, null);

        static RecoveryWrite pending(UUID taskId, Instant executeAt) {
            return new RecoveryWrite(true, taskId, executeAt);
        }

        static RecoveryWrite failed() {
            return new RecoveryWrite(true, null, null);
        }
    }

    private record WorkerDeferXContext(UUID executionId, int attempt, int maxAttempts) implements DeferXContext {
    }
}
