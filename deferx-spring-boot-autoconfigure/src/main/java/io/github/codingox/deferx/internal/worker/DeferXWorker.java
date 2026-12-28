package io.github.codingox.deferx.internal.worker;

import io.github.codingox.deferx.DeferXContext;
import io.github.codingox.deferx.DeferXTerminalFailureEvent;
import io.github.codingox.deferx.DeferXTerminalFailureNotifier;
import io.github.codingox.deferx.NonRetryableDeferXException;
import io.github.codingox.deferx.TerminalFailureCategory;
import io.github.codingox.deferx.TerminalFailureSubReason;
import io.github.codingox.deferx.autoconfigure.DeferXProperties;
import io.github.codingox.deferx.internal.event.DeferXEventCodec;
import io.github.codingox.deferx.internal.event.DeferXEventMetadata;
import io.github.codingox.deferx.internal.event.DeferXEventRegistry;
import io.github.codingox.deferx.internal.jdbc.DeferXDbTimeouts;
import io.github.codingox.deferx.internal.jdbc.DeferXJdbcResources;
import io.github.codingox.deferx.internal.jdbc.DeferXTaskRepository;
import io.github.codingox.deferx.internal.redis.DeferXRedisIndex;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.ClaimStageEvent;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.DbCallEvent;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.DbOperation;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.DbOutcomeKind;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.DiscoveryEvent;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.DiscoverySource;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.HandoffEvent;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.HandoffOutcome;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.ListenerEvent;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.ListenerOutcome;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.TaskSuccessEvent;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.TerminalFailureEvent;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.WorkerDiagnosticObserver;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.WritebackEvent;
import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.context.SmartLifecycle;
import org.springframework.jdbc.CannotGetJdbcConnectionException;
import org.springframework.transaction.CannotCreateTransactionException;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.TransactionStatus;
import org.springframework.transaction.UnexpectedRollbackException;
import org.springframework.transaction.support.DefaultTransactionDefinition;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.sql.SQLException;
import java.sql.SQLTransientConnectionException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Supplier;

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
    private static final int MAX_LOCK_BACKOFF_ENTRIES = 64;
    private static final long MIN_LOCK_BACKOFF_MS = 50L;
    private static final long MAX_LOCK_BACKOFF_MS = 10_000L;
    private static final int MAX_WRITEBACK_ATTEMPTS = 3;
    private static final long[] WRITEBACK_RETRY_BACKOFF_MS = {150L, 300L};
    private static final long MIN_WRITEBACK_RETRY_WINDOW_MS = 1_000L;
    private static final long MAX_WRITEBACK_RETRY_WINDOW_MS = 5_000L;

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
    private final ConcurrentMap<UUID, RenewLeaseHandle> inFlight = new ConcurrentHashMap<>();
    /** 纯 DB 候选因锁等待/SQL 异常领取失败后的有界短期避让表（taskId -> 避让截止单调时钟纳秒），防止队头锁死饿死后续任务。 */
    private final ConcurrentMap<UUID, Long> claimLockCooldowns = new ConcurrentHashMap<>();
    private final DeferXTaskRepository taskRepository;
    private final DeferXEventRegistry eventRegistry;
    private final DeferXEventCodec eventCodec;
    private final DeferXRedisIndex redisIndex;
    private final PlatformTransactionManager transactionManager;
    private volatile WorkerDiagnosticObserver diagnosticObserver = WorkerDiagnostics.NO_OP;
    private volatile List<DeferXTerminalFailureNotifier> terminalFailureNotifiers = List.of();
    private final WorkerObservability observability = new WorkerObservability();
    private final Object monitor = new Object();
    private long redisWakeVersion;
    private long wakeSequence;
    // 在 monitor 锁保护下记录下一次 Redis 弹出的精确唤醒来源
    private DiscoverySource pendingRedisDiscoverySource = DiscoverySource.REDIS_WAKE_OR_RECHECK;
    private final Object lifecycleLock = new Object();
    /** 仅保护关停闸门与执行池世代读写，绝不在其内部阻塞等待线程或 IO，避免与 stop() 互锁。 */
    private final Object handoffGateLock = new Object();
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
    private volatile ScheduledThreadPoolExecutor renewScheduler;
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
        this(resources, eventRegistry, properties, eventCodec, taskRepository, redisIndex,
                List.of(), WorkerObservability.MetricsSink.NO_OP);
    }

    public DeferXWorker(
            DeferXJdbcResources resources,
            DeferXEventRegistry eventRegistry,
            DeferXProperties properties,
            DeferXEventCodec eventCodec,
            DeferXTaskRepository taskRepository,
            DeferXRedisIndex redisIndex,
            List<DeferXTerminalFailureNotifier> terminalFailureNotifiers,
            WorkerObservability.MetricsSink metricsSink) {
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
        this.transactionManager = resources.transactionManager();
        this.terminalFailureNotifiers = terminalFailureNotifiers == null
                ? List.of() : List.copyOf(terminalFailureNotifiers);
        this.observability.setMetricsSink(metricsSink);
    }

    /**
     * 注册公开「尽力而为」最终失败通知回调列表（传入 {@code null} 时视为空列表）。
     */
    public void setTerminalFailureNotifiers(List<DeferXTerminalFailureNotifier> notifiers) {
        this.terminalFailureNotifiers = notifiers == null ? List.of() : List.copyOf(notifiers);
    }

    /**
     * 注册内部事件驱动指标桥接出口（传入 {@code null} 时回退为 {@link WorkerObservability.MetricsSink#NO_OP}）。
     */
    public void setMetricsSink(WorkerObservability.MetricsSink sink) {
        this.observability.setMetricsSink(sink);
    }

    /**
     * 注册内部诊断观察者（传入 {@code null} 时回退为 {@link WorkerDiagnostics#NO_OP}）。
     */
    public void setDiagnosticObserver(WorkerDiagnosticObserver observer) {
        this.diagnosticObserver = observer != null ? observer : WorkerDiagnostics.NO_OP;
    }

    /**
     * 获取当前低基数运行观测只读快照（内部使用，不对外暴露公开 SPI）。
     */
    public WorkerObservability.Snapshot observabilitySnapshot() {
        return observability.snapshot();
    }

    /**
     * 注入内部最终失败结构化日志出口，仅供测试验证脱敏内容与出口故障隔离。
     */
    public void setTerminalFailureLogSink(Consumer<String> sink) {
        observability.setTerminalFailureLogSink(sink);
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
            claimLockCooldowns.clear();
            synchronized (monitor) {
                pendingRedisDiscoverySource = DiscoverySource.REDIS_WAKE_OR_RECHECK;
            }
            nextDbFallbackNanos = System.nanoTime() + scanInterval.toNanos();
            redisDiscoveryAvailable = true;
            redisDiscoveryRetryAtNanos = 0L;
            ThreadPoolExecutor generation = newExecPool();
            synchronized (handoffGateLock) {
                running = true;
                execPool = generation;
            }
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

    private ScheduledThreadPoolExecutor newRenewScheduler() {
        AtomicInteger renewThreadSeq = new AtomicInteger();
        // 续租并发与执行槽同宽：单个任务的行锁等待不能占满全部续租能力；
        // 开启 removeOnCancelPolicy 确保短任务完成后取消的续租任务立即移出延迟队列，不积压内存。
        ScheduledThreadPoolExecutor executor = new ScheduledThreadPoolExecutor(Math.max(1, concurrency), r -> {
            Thread t = new Thread(r, "deferx-worker-renew-" + renewThreadSeq.incrementAndGet());
            t.setDaemon(true);
            return t;
        });
        executor.setRemoveOnCancelPolicy(true);
        return executor;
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
            ThreadPoolExecutor pool;
            synchronized (handoffGateLock) {
                running = false;
                pool = execPool;
                execPool = null;
            }
            wake();
            Thread thread = loopThread;
            loopThread = null;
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
        int availableBeforeReserve = slots.availablePermits();
        int want = Math.min(availableBeforeReserve, INTERNAL_CANDIDATE_LIMIT);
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
        DiscoveryBatch discovered;
        try {
            discovered = discoverDue(availableBeforeReserve, reserved);
        } catch (Throwable ex) {
            releaseUnusedSlots(remaining);
            throw ex;
        }
        List<UUID> due = discovered.ids();

        if (due.size() > reserved) {
            due = due.subList(0, reserved);
        }
        int unused = reserved - due.size();
        if (unused > 0) {
            releaseUnusedSlots(unused);
            remaining -= unused;
        }
        if (due.isEmpty()) {
            // 空查归还未用槽后进入扫描等待，不能因此自唤醒空转；若存在避让中的队头，则在避让到期时及时回探
            IdlePlan idlePlan = capIdlePlanByLockCooldown(waitForNextHead(observedAck));
            awaitIdle(idlePlan, observedWake);
            return;
        }

        int claimedCount = 0;
        boolean hadClaimError = false;
        boolean dbScanCandidate = discovered.source() == DiscoverySource.DB
                || discovered.source() == DiscoverySource.DB_FALLBACK;
        boolean canShuffleOnContention = dbScanCandidate && due.size() > 2;
        List<UUID> candidates = canShuffleOnContention ? new ArrayList<>(due) : due;
        boolean shuffledOnContention = false;
        try {
            for (int i = 0; i < candidates.size(); i++) {
                UUID taskId = candidates.get(i);
                if (!running || execPool != generation) {
                    break;
                }
                TxResult<ClaimedTask> claimResult = claim(
                        taskId, discovered.source(), discovered.discoveredAtNanos());
                if (claimResult.outcome() == DbOutcomeKind.EXPLICIT_REFUSAL) {
                    claimLockCooldowns.remove(taskId);
                    // 纯 DB 多副本头部撞锁时，仅对尚未尝试的剩余候选一次性打散以降低连续冲突率；
                    // 无冲突场景与单副本严格保持原 FIFO 顺序。
                    if (canShuffleOnContention && !shuffledOnContention) {
                        shuffleRemainingAfterIndex(candidates, i, ThreadLocalRandom.current());
                        shuffledOnContention = true;
                    }
                    releaseUnusedSlots(1);
                    remaining--;
                    continue;
                }
                if (claimResult.outcome() != DbOutcomeKind.COMMITTED || claimResult.value() == null) {
                    // 连接获取失败、锁超时/SQL 异常或提交未知都不是“明确失权”；
                    // 归还本地槽位且绝不启动监听或回退尝试计数
                    if (claimResult.outcome() == DbOutcomeKind.DB_LOCK_OR_SQL_FAILED) {
                        recordClaimLockCooldown(taskId);
                    }
                    hadClaimError = true;
                    releaseUnusedSlots(1);
                    remaining--;
                    log.warn("DeferX 领取任务失败: taskId=" + taskId
                            + ", outcome=" + claimResult.outcome(), claimResult.error());
                    continue;
                }
                claimLockCooldowns.remove(taskId);
                ClaimedTask claimed = claimResult.value();
                if (isGenerationClosed(generation)) {
                    // 本轮闸门已关或 Worker 已进入新世代：不向新池交接，任务交由 DB 租约恢复
                    emitHandoffSafely(claimed, HandoffOutcome.SKIPPED_SHUTDOWN, null);
                    break;
                }
                try {
                    generation.execute(() -> {
                        try {
                            executeClaimed(claimed, generation);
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
                    emitHandoffSafely(claimed, HandoffOutcome.SKIPPED_SHUTDOWN, null);
                    break;
                }
            }
        } finally {
            if (remaining > 0) {
                releaseUnusedSlots(remaining);
            }
        }

        // 候选非空但本轮零领取时必须短暂退避/等待，杜绝 0ms 热空转打满 CPU 与连接池；
        // 若刚把锁超时的队头记入避让表，下一轮可跳过队头继续消费后续任务，因此无需整段等待 scanInterval。
        if (running && claimedCount == 0) {
            Duration backoff = hadClaimError && claimLockCooldowns.isEmpty()
                    ? scanInterval
                    : Duration.ofMillis(Math.min(Math.max(1L, scanInterval.toMillis()), MAX_EMPTY_CLAIM_BACKOFF_MS));
            awaitIdle(backoff);
        }
    }

    /**
     * 对索引 {@code currentIndex} 之后的候选切片原地随机打散（切片长度至少为 2 时才执行）。
     */
    static void shuffleRemainingAfterIndex(List<UUID> candidates, int currentIndex, Random random) {
        int from = currentIndex + 1;
        if (from < candidates.size() - 1) {
            Collections.shuffle(candidates.subList(from, candidates.size()), random);
        }
    }

    /**
     * Redis 模式下按 {@code scanInterval} 保留独立 DB 兜底扫描机会，防止持续 Redis 流量饿死 DB 补偿；
     * 未到 DB 兜底周期时优先走 Redis Lua 弹出，为空或异常再回退 {@code listDueTaskIds}。
     */
    /**
     * 兼容既有反射单测的 1 参发现重载。
     */
    private List<UUID> discoverDue(int reserved) {
        return discoverDue(reserved, reserved).ids();
    }

    private DiscoveryBatch discoverDue(int availableSlotsBeforeReserve, int reserved) {
        if (redisIndex == null) {
            notifyBeforeDiscoverSafely("db", reserved);
            List<UUID> due = queryDueIdsWithDiagnostics(reserved);
            long discoveredAtNanos = System.nanoTime();
            emitDiscovery("db", DiscoverySource.DB, discoveredAtNanos, availableSlotsBeforeReserve, reserved, due);
            return new DiscoveryBatch(due, DiscoverySource.DB, discoveredAtNanos);
        }
        long nowNanos = System.nanoTime();
        if (nowNanos - nextDbFallbackNanos >= 0L) {
            // 先推进下次兜底时刻，避免本轮查空或异常时紧接着重复触发 DB 兜底
            nextDbFallbackNanos = nowNanos + scanInterval.toNanos();
            dbFallbackScans.incrementAndGet();
            notifyBeforeDiscoverSafely("db-fallback", reserved);
            List<UUID> dbDue = queryDueIdsWithDiagnostics(reserved);
            if (!dbDue.isEmpty()) {
                // 周期兜底命中 DB 任务时，清除陈旧的 REDIS_HEAD_DUE 标记，保留并发新写入的唤醒标记
                clearStaleRedisHeadDue();
                long discoveredAtNanos = System.nanoTime();
                emitDiscovery("db-fallback", DiscoverySource.DB_FALLBACK, discoveredAtNanos,
                        availableSlotsBeforeReserve, reserved, dbDue);
                return new DiscoveryBatch(dbDue, DiscoverySource.DB_FALLBACK, discoveredAtNanos);
            }
            notifyBeforeDiscoverSafely("redis", reserved);
            DiscoverySource redisSource = consumeRedisDiscoverySource();
            List<UUID> popped = popFromRedis(reserved);
            long discoveredAtNanos = System.nanoTime();
            emitDiscovery("redis", redisSource, discoveredAtNanos, availableSlotsBeforeReserve, reserved, popped);
            return new DiscoveryBatch(popped, redisSource, discoveredAtNanos);
        }
        notifyBeforeDiscoverSafely("redis", reserved);
        DiscoverySource redisSource = consumeRedisDiscoverySource();
        List<UUID> popped = popFromRedis(reserved);
        if (!popped.isEmpty()) {
            long discoveredAtNanos = System.nanoTime();
            emitDiscovery("redis", redisSource, discoveredAtNanos, availableSlotsBeforeReserve, reserved, popped);
            return new DiscoveryBatch(popped, redisSource, discoveredAtNanos);
        }
        nextDbFallbackNanos = System.nanoTime() + currentScanInterval().toNanos();
        dbFallbackScans.incrementAndGet();
        notifyBeforeDiscoverSafely("db-fallback", reserved);
        List<UUID> dbDue = queryDueIdsWithDiagnostics(reserved);
        long discoveredAtNanos = System.nanoTime();
        emitDiscovery("db-fallback", DiscoverySource.DB_FALLBACK, discoveredAtNanos,
                availableSlotsBeforeReserve, reserved, dbDue);
        return new DiscoveryBatch(dbDue, DiscoverySource.DB_FALLBACK, discoveredAtNanos);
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

    private void notifyBeforeDiscoverSafely(String source, int reserved) {
        try {
            diagnosticObserver.onBeforeDiscover(source, reserved);
        } catch (RuntimeException ex) {
            log.warn("DeferX onBeforeDiscover 回调异常", ex);
        }
    }

    private void emitDiscovery(
            String source,
            DiscoverySource discoverySource,
            Long discoveredAtNanos,
            int availableBeforeReserve,
            int reserved,
            List<UUID> ids) {
        DiscoverySource normalized = discoverySource != null ? discoverySource : DiscoverySource.UNKNOWN;
        observability.recordDiscovery(normalized);
        try {
            diagnosticObserver.onDiscovery(new DiscoveryEvent(
                    source, availableBeforeReserve, reserved, reserved, ids.size(), List.copyOf(ids),
                    normalized, discoveredAtNanos));
        } catch (RuntimeException ex) {
            log.warn("DeferX onDiscovery 回调异常", ex);
        }
    }

    private List<UUID> queryDueIdsWithDiagnostics(int limit) {
        long nowNanos = System.nanoTime();
        int activeCooldowns = pruneAndCountLockCooldowns(nowNanos);
        if (activeCooldowns == 0) {
            return callReadOnlyQuery(DbOperation.DISCOVER_DUE, () -> taskRepository.listDueTaskIds(limit));
        }
        int fetchLimit = Math.min(INTERNAL_CANDIDATE_LIMIT, Math.max(limit, limit + activeCooldowns));
        List<UUID> raw = callReadOnlyQuery(DbOperation.DISCOVER_DUE, () -> taskRepository.listDueTaskIds(fetchLimit));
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

    private long claimLockBackoffNanos() {
        long ms = Math.min(MAX_LOCK_BACKOFF_MS, Math.max(MIN_LOCK_BACKOFF_MS, scanInterval.toMillis() * 3L));
        return TimeUnit.MILLISECONDS.toNanos(ms);
    }

    private void recordClaimLockCooldown(UUID taskId) {
        long nowNanos = System.nanoTime();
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
        long nowNanos = System.nanoTime();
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
            return new IdlePlan(cooldownWait, basePlan.headWait(), basePlan.headDueBounded());
        }
        return basePlan;
    }

    private boolean isGenerationClosed(ThreadPoolExecutor expectedGeneration) {
        if (expectedGeneration == null) {
            return false;
        }
        synchronized (handoffGateLock) {
            return !running || execPool != expectedGeneration;
        }
    }

    private List<UUID> callReadOnlyQuery(DbOperation op, java.util.function.Supplier<List<UUID>> query) {
        long startNanos = System.nanoTime();
        DeferXDbTimeouts.DbTimeoutSnapshot snapshot = taskRepository.readOnlyQueryTimeoutSnapshot();
        List<UUID> ids = null;
        RuntimeException failure = null;
        try {
            ids = query.get();
        } catch (RuntimeException ex) {
            failure = ex;
        }
        if (failure == null) {
            notifyDbCallSafely(new DbCallEvent(
                    op, null, null, DbOutcomeKind.COMMITTED, false,
                    System.nanoTime() - startNanos, null, null, snapshot, "rows=" + ids.size()));
            return ids;
        }
        DbOutcomeKind outcome = isConnectionAcquisitionFailure(failure)
                ? DbOutcomeKind.CONNECTION_ACQUISITION_FAILED
                : DbOutcomeKind.DB_LOCK_OR_SQL_FAILED;
        notifyDbCallSafely(new DbCallEvent(
                op, null, null, outcome, false,
                System.nanoTime() - startNanos, null, null, snapshot, summarizeError(failure)));
        throw failure;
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
     * 兼容既有反射单测的 1 参领取重载；未传入发现上下文时按 {@link DiscoverySource#UNKNOWN} 与 {@code null} 采样时刻记录。
     */
    private TxResult<ClaimedTask> claim(UUID taskId) {
        return claim(taskId, DiscoverySource.UNKNOWN, null);
    }

    /**
     * 短事务领取：先锁主键，再新语句采样 DB 时间，条件满足才写入 PROCESSING。
     */
    private TxResult<ClaimedTask> claim(UUID taskId, DiscoverySource discoverySource, Long discoveredAtNanos) {
        DiscoverySource normalizedSource = discoverySource != null ? discoverySource : DiscoverySource.UNKNOWN;
        Long discoveryToClaimWaitNanos = discoveredAtNanos != null
                ? Math.max(0L, System.nanoTime() - discoveredAtNanos)
                : null;
        UUID candidateToken = UUID.randomUUID();
        TxResult<ClaimedTask> result = executeShortTx(DbOperation.CLAIM, taskId, candidateToken, ctx -> {
            var locked = taskRepository.lockByIdForUpdate(taskId);
            if (locked.isEmpty()) {
                ctx.setDetail("row-missing");
                return TxDecision.refused();
            }
            DeferXTaskRepository.LockedTaskRow row = locked.get();
            ctx.setEventType(row.eventType());
            ctx.setTaskExecuteAt(row.executeAt());
            Instant dbNow = taskRepository.queryWorkerDbNow();
            ctx.setDbNowAfterLock(dbNow);
            if (row.status() != DeferXTaskRepository.STATUS_PENDING) {
                ctx.setDetail("status-not-pending");
                return TxDecision.refused();
            }
            if (row.executeAt().isAfter(dbNow)) {
                ctx.setDetail("not-due");
                return TxDecision.refused();
            }
            if (row.attempts() >= row.maxAttempts()) {
                ctx.setDetail("attempts-exhausted");
                return TxDecision.refused();
            }
            int newAttempts = row.attempts() + 1;
            Instant leaseUntil = dbNow.plus(leaseDuration);
            Instant executionDeadline = dbNow.plus(maxDuration);
            if (leaseUntil.isAfter(executionDeadline)) {
                leaseUntil = executionDeadline;
            }
            ctx.markWriteStarted();
            boolean updated = taskRepository.markClaimed(
                    taskId, newAttempts, candidateToken, dbNow, leaseUntil, executionDeadline);
            if (!updated) {
                ctx.setDetail("update-zero-rows");
                return TxDecision.refused();
            }
            return TxDecision.committed(new ClaimedTask(
                    taskId,
                    candidateToken,
                    row.eventType(),
                    row.payload(),
                    row.businessKey(),
                    newAttempts,
                    row.maxAttempts(),
                    new AtomicBoolean(false),
                    new RoundTrace(normalizedSource, discoveredAtNanos, null)
            ));
        });
        // 提交确认时刻置于事务 try/catch 外；若 COMMITTED 则补齐同进程单调时钟起点供 HANDOFF 使用
        if (result.outcome() == DbOutcomeKind.COMMITTED && result.value() != null) {
            ClaimedTask raw = result.value();
            RoundTrace trace = new RoundTrace(normalizedSource, discoveredAtNanos, result.committedAtNanos());
            result = TxResult.committed(
                    raw.withTrace(trace),
                    result.durationNanos(),
                    result.committedAtNanos(),
                    result.eventType(),
                    result.taskExecuteAt(),
                    result.dbNowAfterLock(),
                    result.detail());
        }
        Long dueToClaimDbDelayMillis = (result.taskExecuteAt() != null && result.dbNowAfterLock() != null)
                ? Duration.between(result.taskExecuteAt(), result.dbNowAfterLock()).toMillis()
                : null;
        emitClaimStageSafely(new ClaimStageEvent(
                taskId,
                candidateToken,
                result.eventType(),
                normalizedSource,
                discoveredAtNanos,
                discoveryToClaimWaitNanos,
                result.outcome(),
                result.durationNanos(),
                result.taskExecuteAt(),
                result.dbNowAfterLock(),
                dueToClaimDbDelayMillis,
                result.detail()));
        return result;
    }

    private void executeClaimed(ClaimedTask claimed) {
        executeClaimed(claimed, null);
    }

    private void executeClaimed(ClaimedTask claimed, ThreadPoolExecutor expectedGeneration) {
        if (isGenerationClosed(expectedGeneration)) {
            log.info("DeferX Worker 执行前已关停或切换世代，跳过监听交接: " + claimed.taskId());
            emitHandoffSafely(claimed, HandoffOutcome.SKIPPED_SHUTDOWN, null);
            return;
        }
        DeferXEventMetadata metadata = eventRegistry.findByTypeName(claimed.eventType());
        if (metadata == null) {
            log.warn("DeferX 未找到事件类型路由，跳过监听执行: taskId=" + claimed.taskId()
                    + ", eventType=" + claimed.eventType());
            emitHandoffSafely(claimed, HandoffOutcome.SKIPPED_ROUTE_MISSING, null);
            completeRoutingFailure(claimed);
            return;
        }
        // 先按本轮领取登记轻量续租句柄（不含载荷），避免解码停顿期间被同任务新领取覆盖后续续租表项
        RenewLeaseHandle renewHandle = new RenewLeaseHandle(
                claimed.taskId(), claimed.claimToken(), claimed.ownershipLost());
        inFlight.put(claimed.taskId(), renewHandle);
        try {
            Object event;
            try {
                event = eventCodec.decode(
                        claimed.payload(),
                        metadata.eventClass(),
                        metadata.keyDescriptor(),
                        claimed.businessKey());
            } catch (RuntimeException ex) {
                // 仅输出脱敏分类与任务元信息，避免异常消息或堆栈泄露原始 business_key/载荷片段
                log.warn("DeferX 任务载荷解码失败: taskId=" + claimed.taskId()
                        + ", eventType=" + claimed.eventType()
                        + ", reason=" + DeferXLastErrorSanitizer.decodeFailure(ex));
                emitHandoffSafely(claimed, HandoffOutcome.SKIPPED_DECODE_FAILED, null);
                completeDecodeFailure(claimed, metadata, ex);
                return;
            }
            scheduleNextRenew(renewHandle);
            // 领取提交确认之后、监听入口计时之前触发，仅供受控注入交接等待
            notifyBeforeHandoffSafely(claimed);
            if (claimed.ownershipLost().get()) {
                log.warn("DeferX 交接前已明确失权，跳过监听执行: " + claimed.taskId());
                emitHandoffSafely(claimed, HandoffOutcome.SKIPPED_OWNERSHIP_LOST, null);
                return;
            }
            // 在真实进入业务监听的接手点与 stop() 关闸之间加短临界区复核世代，
            // 杜绝关停或零预算重启后仍在排队/解码的任务首次进入业务监听。
            if (isGenerationClosed(expectedGeneration)) {
                log.info("DeferX Worker 交接前已关停或切换世代，跳过监听执行: " + claimed.taskId());
                emitHandoffSafely(claimed, HandoffOutcome.SKIPPED_SHUTDOWN, null);
                return;
            }
            // 监听入口单调时钟必须采在 onBeforeHandoff 之后，确保交接等待只计入 HANDOFF
            long listenerEnteredAtNanos = System.nanoTime();
            Long committedAtNanos = claimed.trace().claimCommittedAtNanos();
            Long handoffNanos = committedAtNanos != null
                    ? Math.max(0L, listenerEnteredAtNanos - committedAtNanos)
                    : null;
            emitHandoffSafely(claimed, HandoffOutcome.ENTERED, handoffNanos);
            // 领取事务已提交。监听不得包在任何 DeferX 事务内，以免占用回写连接。
            Throwable failure = invokeListener(metadata, event, claimed, listenerEnteredAtNanos);
            if (failure == null) {
                completeSuccess(claimed);
                return;
            }
            completeOrdinaryFailure(claimed, metadata, failure);
        } finally {
            // 立即取消本轮在途续租定时任务并清理队列引用，防止已完成任务的定时闭包长期滞留
            renewHandle.finish();
            inFlight.remove(claimed.taskId(), renewHandle);
        }
    }

    /**
     * 按 renew-interval 为在途任务排队下一次续租。在途续租未结束前不重叠发起；已明确失权或完成后不再续租。
     */
    private void scheduleNextRenew(RenewLeaseHandle handle) {
        ScheduledThreadPoolExecutor scheduler = renewScheduler;
        if (scheduler == null || !handle.isActive() || inFlight.get(handle.taskId()) != handle) {
            return;
        }
        try {
            ScheduledFuture<?> future = scheduler.schedule(
                    () -> runOneRenew(handle), renewInterval.toMillis(), TimeUnit.MILLISECONDS);
            handle.track(future);
            if (inFlight.get(handle.taskId()) != handle) {
                handle.cancelCurrent(future);
            }
        } catch (RejectedExecutionException ignored) {
            // 续租调度器已关停，不再发起
        }
    }

    private void runOneRenew(RenewLeaseHandle handle) {
        if (!handle.isActive() || inFlight.get(handle.taskId()) != handle) {
            return;
        }
        try {
            DbOutcomeKind outcome = renewLease(handle);
            if (outcome == DbOutcomeKind.EXPLICIT_REFUSAL) {
                // 仅 DB 锁后明确拒绝才标记失权并停止后续续租
                handle.ownershipLost().set(true);
                handle.finish();
                return;
            }
            if (outcome != DbOutcomeKind.COMMITTED) {
                log.warn("DeferX 续租未确认成功（不视为明确失权）: taskId="
                        + handle.taskId() + ", outcome=" + outcome);
            }
        } catch (RuntimeException ex) {
            // 锁超时或 SQL 异常不是明确失权，由独立恢复流程按 DB 实际租约处理
            log.warn("DeferX 续租失败: " + handle.taskId(), ex);
        } finally {
            if (handle.isActive() && inFlight.get(handle.taskId()) == handle) {
                scheduleNextRenew(handle);
            }
        }
    }

    /**
     * 兼容既有反射单测的续租入口。
     */
    private DbOutcomeKind renewLease(ClaimedTask claimed) {
        return renewLease(new RenewLeaseHandle(
                claimed.taskId(), claimed.claimToken(), claimed.ownershipLost()));
    }

    /**
     * 短事务锁主键后另采 DB 时间：租约仍有效才延长；跨过旧租约则明确拒绝，影响行数 0，租约保持原值。
     */
    private DbOutcomeKind renewLease(RenewLeaseHandle handle) {
        TxResult<Boolean> result = executeShortTx(
                DbOperation.RENEW, handle.taskId(), handle.claimToken(), ctx -> {
                    var locked = taskRepository.lockByIdForUpdate(handle.taskId());
                    if (locked.isEmpty()) {
                        ctx.setDetail("row-missing");
                        return TxDecision.refused();
                    }
                    DeferXTaskRepository.LockedTaskRow row = locked.get();
                    ctx.setTaskExecuteAt(row.executeAt());
                    Instant dbNow = taskRepository.queryWorkerDbNow();
                    ctx.setDbNowAfterLock(dbNow);
                    if (row.status() != DeferXTaskRepository.STATUS_PROCESSING) {
                        ctx.setDetail("status-not-processing");
                        return TxDecision.refused();
                    }
                    if (!handle.claimToken().equals(row.claimToken())) {
                        ctx.setDetail("token-mismatch");
                        return TxDecision.refused();
                    }
                    if (row.leaseUntil() == null || !row.leaseUntil().isAfter(dbNow)) {
                        ctx.setDetail("lease-expired");
                        return TxDecision.refused();
                    }
                    Instant newLease = dbNow.plus(leaseDuration);
                    Instant deadline = row.executionDeadline();
                    if (deadline != null && newLease.isAfter(deadline)) {
                        newLease = deadline;
                    }
                    if (!newLease.isAfter(dbNow)) {
                        ctx.setDetail("deadline-reached");
                        return TxDecision.refused();
                    }
                    ctx.markWriteStarted();
                    boolean updated = taskRepository.markLeaseRenewed(
                            handle.taskId(), handle.claimToken(), newLease, dbNow);
                    if (!updated) {
                        ctx.setDetail("update-zero-rows");
                        return TxDecision.refused();
                    }
                    return TxDecision.committed(Boolean.TRUE);
                });
        return result.outcome();
    }

    /**
     * 独立恢复扫描：不占用执行槽。异常不得打掉调度线程。
     */
    private void runRecoverySafely() {
        if (!running) {
            return;
        }
        try {
            List<UUID> expired = callReadOnlyQuery(
                    DbOperation.DISCOVER_EXPIRED,
                    () -> taskRepository.listExpiredProcessingIds(INTERNAL_CANDIDATE_LIMIT));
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
        TxResult<RecoveryWrite> result = executeShortTx(DbOperation.RECOVER, taskId, null, ctx -> {
            var locked = taskRepository.lockByIdForUpdate(taskId);
            if (locked.isEmpty()) {
                ctx.setDetail("row-missing");
                return TxDecision.refused();
            }
            DeferXTaskRepository.LockedTaskRow row = locked.get();
            ctx.setTaskExecuteAt(row.executeAt());
            Instant dbNow = taskRepository.queryWorkerDbNow();
            ctx.setDbNowAfterLock(dbNow);
            if (row.status() != DeferXTaskRepository.STATUS_PROCESSING) {
                ctx.setDetail("status-not-processing");
                return TxDecision.refused();
            }
            if (row.claimToken() == null || row.leaseUntil() == null || row.leaseUntil().isAfter(dbNow)) {
                ctx.setDetail("lease-not-expired");
                return TxDecision.refused();
            }
            DeferXEventMetadata metadata = eventRegistry.findByTypeName(row.eventType());
            // 无路由记 ROUTE:missing；有路由宕机恢复记 LEASE:expired，均不进监听。
            String lastError = metadata == null
                    ? DeferXLastErrorSanitizer.routeMissing()
                    : DeferXLastErrorSanitizer.leaseExpired();
            ctx.markWriteStarted();
            if (row.attempts() >= row.maxAttempts()) {
                boolean failed = taskRepository.markExpiredFailed(
                        taskId, row.claimToken(), lastError, dbNow);
                if (!failed) {
                    ctx.setDetail("update-zero-rows");
                    return TxDecision.refused();
                }
                TerminalFailureSubReason subReason = metadata == null
                        ? TerminalFailureSubReason.ROUTE_MISSING
                        : TerminalFailureSubReason.LEASE_EXPIRED;
                return TxDecision.committed(RecoveryWrite.failed(
                        taskId, row.claimToken(), row.eventType(),
                        row.attempts(), row.maxAttempts(), lastError, subReason, dbNow));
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
            if (!pending) {
                ctx.setDetail("update-zero-rows");
                return TxDecision.refused();
            }
            return TxDecision.committed(RecoveryWrite.pending(taskId, executeAt));
        });
        if (result.outcome() != DbOutcomeKind.COMMITTED) {
            if (result.outcome() != DbOutcomeKind.EXPLICIT_REFUSAL) {
                log.warn("DeferX 过期恢复未确认成功: taskId=" + taskId
                        + ", outcome=" + result.outcome(), result.error());
            }
            return;
        }
        RecoveryWrite write = result.value();
        if (write == null || !write.written()) {
            return;
        }
        if (write.terminalFailure() != null) {
            // 仅 DB 确认提交 FAILED 后发射最终失败低基数计数与脱敏日志
            emitTerminalFailureSafely(write.terminalFailure());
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

    private Throwable invokeListener(
            DeferXEventMetadata metadata, Object event, ClaimedTask claimed, long listenerEnteredAtNanos) {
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
            long durationNanos = Math.max(0L, System.nanoTime() - listenerEnteredAtNanos);
            emitListenerSafely(new ListenerEvent(
                    claimed.taskId(), claimed.claimToken(), claimed.eventType(),
                    claimed.attempts(), claimed.maxAttempts(), ListenerOutcome.SUCCESS, durationNanos));
            return null;
        } catch (InvocationTargetException ex) {
            long durationNanos = Math.max(0L, System.nanoTime() - listenerEnteredAtNanos);
            emitListenerSafely(new ListenerEvent(
                    claimed.taskId(), claimed.claimToken(), claimed.eventType(),
                    claimed.attempts(), claimed.maxAttempts(), ListenerOutcome.EXCEPTION, durationNanos));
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
        if (isNonRetryable(failure)) {
            completeTerminalFailure(
                    claimed, lastError,
                    TerminalFailureCategory.NON_RETRYABLE,
                    TerminalFailureSubReason.LISTENER);
            return;
        }
        if (claimed.attempts() >= claimed.maxAttempts()) {
            completeTerminalFailure(
                    claimed, lastError,
                    TerminalFailureCategory.ATTEMPTS_EXHAUSTED,
                    TerminalFailureSubReason.LISTENER);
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
            completeTerminalFailure(
                    claimed, lastError,
                    TerminalFailureCategory.ATTEMPTS_EXHAUSTED,
                    TerminalFailureSubReason.DECODE);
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
            completeTerminalFailure(
                    claimed, lastError,
                    TerminalFailureCategory.ATTEMPTS_EXHAUSTED,
                    TerminalFailureSubReason.ROUTE_MISSING);
            return;
        }
        completeRetryPending(claimed, lastError, defaultInitialBackoff, defaultMaxBackoff);
    }

    private void completeRetryPending(
            ClaimedTask claimed, String lastError, Duration initial, Duration max) {
        TxResult<RecoveryWrite> result = retryWriteback(
                claimed,
                DbOperation.COMPLETE_RETRY_PENDING,
                () -> executeShortTx(
                        DbOperation.COMPLETE_RETRY_PENDING, claimed.taskId(), claimed.claimToken(), ctx -> {
                            var locked = taskRepository.lockByIdForUpdate(claimed.taskId());
                            if (locked.isEmpty()) {
                                ctx.setDetail("row-missing");
                                return TxDecision.refused();
                            }
                            DeferXTaskRepository.LockedTaskRow row = locked.get();
                            ctx.setTaskExecuteAt(row.executeAt());
                            Instant dbNow = taskRepository.queryWorkerDbNow();
                            ctx.setDbNowAfterLock(dbNow);
                            if (row.status() != DeferXTaskRepository.STATUS_PROCESSING
                                    || !claimed.claimToken().equals(row.claimToken())
                                    || row.leaseUntil() == null
                                    || !row.leaseUntil().isAfter(dbNow)) {
                                ctx.setDetail("ownership-lost");
                                log.warn("DeferX 失败重试回写未获执行权: " + claimed.taskId());
                                return TxDecision.refused();
                            }
                            Instant executeAt = dbNow.plus(computeBackoff(claimed.attempts(), initial, max));
                            ctx.markWriteStarted();
                            boolean pending = taskRepository.markRetryPending(
                                    claimed.taskId(), claimed.claimToken(), executeAt, lastError, dbNow);
                            if (!pending) {
                                ctx.setDetail("update-zero-rows");
                                return TxDecision.refused();
                            }
                            return TxDecision.committed(RecoveryWrite.pending(claimed.taskId(), executeAt));
                        }));
        if (result.outcome() != DbOutcomeKind.COMMITTED) {
            if (result.outcome() != DbOutcomeKind.EXPLICIT_REFUSAL) {
                log.warn("DeferX 失败重试回写未确认成功: taskId=" + claimed.taskId()
                        + ", outcome=" + result.outcome(), result.error());
            }
            return;
        }
        RecoveryWrite write = result.value();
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
     * 兼容既有反射单测的 2 参最终失败回写重载。
     */
    private void completeTerminalFailure(ClaimedTask claimed, String lastError) {
        completeTerminalFailure(
                claimed,
                lastError,
                TerminalFailureCategory.ATTEMPTS_EXHAUSTED,
                TerminalFailureSubReason.LISTENER);
    }

    /**
     * 监听失败/不可重试/解码或无路由耗尽：仍持有本轮 token 且租约未过期时写 FAILED。
     * 仅在 DB 确认 {@code COMMITTED} 后发射最终失败事件与脱敏结构化日志。
     */
    private void completeTerminalFailure(
            ClaimedTask claimed,
            String lastError,
            TerminalFailureCategory category,
            TerminalFailureSubReason subReason) {
        TxResult<TerminalFailureWrite> result = retryWriteback(
                claimed,
                DbOperation.COMPLETE_TERMINAL_FAILED,
                () -> executeShortTx(
                        DbOperation.COMPLETE_TERMINAL_FAILED, claimed.taskId(), claimed.claimToken(), ctx -> {
                            var locked = taskRepository.lockByIdForUpdate(claimed.taskId());
                            if (locked.isEmpty()) {
                                ctx.setDetail("row-missing");
                                return TxDecision.refused();
                            }
                            DeferXTaskRepository.LockedTaskRow row = locked.get();
                            ctx.setTaskExecuteAt(row.executeAt());
                            Instant dbNow = taskRepository.queryWorkerDbNow();
                            ctx.setDbNowAfterLock(dbNow);
                            if (row.status() != DeferXTaskRepository.STATUS_PROCESSING
                                    || !claimed.claimToken().equals(row.claimToken())
                                    || row.leaseUntil() == null
                                    || !row.leaseUntil().isAfter(dbNow)) {
                                ctx.setDetail("ownership-lost");
                                log.warn("DeferX 最终失败回写未获执行权: " + claimed.taskId());
                                return TxDecision.refused();
                            }
                            ctx.markWriteStarted();
                            boolean written = taskRepository.markTerminalFailed(
                                    claimed.taskId(), claimed.claimToken(), lastError, dbNow);
                            if (!written) {
                                ctx.setDetail("update-zero-rows");
                                return TxDecision.refused();
                            }
                            return TxDecision.committed(new TerminalFailureWrite(dbNow));
                        }));
        if (result.outcome() != DbOutcomeKind.COMMITTED || result.value() == null) {
            if (result.outcome() != DbOutcomeKind.EXPLICIT_REFUSAL) {
                log.warn("DeferX 最终失败回写未确认成功: taskId=" + claimed.taskId()
                        + ", outcome=" + result.outcome(), result.error());
            }
            return;
        }
        emitTerminalFailureSafely(new TerminalFailureEvent(
                claimed.taskId(),
                claimed.claimToken(),
                claimed.eventType(),
                claimed.attempts(),
                claimed.maxAttempts(),
                category,
                subReason,
                lastError,
                result.value().finishedAt()));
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
     * 成功回写短事务：锁主键、新采样 DB 时间，仅当仍持有本轮执行权才写 SUCCESS。
     * 仅在 DB 确认 {@code COMMITTED} 后发射 {@link TaskSuccessEvent}，计划到终态时延严格基于纯 DB 时钟。
     */
    private void completeSuccess(ClaimedTask claimed) {
        TxResult<SuccessWrite> result = retryWriteback(
                claimed,
                DbOperation.COMPLETE_SUCCESS,
                () -> executeShortTx(
                        DbOperation.COMPLETE_SUCCESS, claimed.taskId(), claimed.claimToken(), ctx -> {
                            var locked = taskRepository.lockByIdForUpdate(claimed.taskId());
                            if (locked.isEmpty()) {
                                ctx.setDetail("row-missing");
                                return TxDecision.refused();
                            }
                            DeferXTaskRepository.LockedTaskRow row = locked.get();
                            ctx.setTaskExecuteAt(row.executeAt());
                            Instant dbNow = taskRepository.queryWorkerDbNow();
                            ctx.setDbNowAfterLock(dbNow);
                            if (row.status() != DeferXTaskRepository.STATUS_PROCESSING
                                    || !claimed.claimToken().equals(row.claimToken())
                                    || row.leaseUntil() == null
                                    || !row.leaseUntil().isAfter(dbNow)) {
                                ctx.setDetail("ownership-lost");
                                log.warn("DeferX 成功回写未获执行权: " + claimed.taskId());
                                return TxDecision.refused();
                            }
                            ctx.markWriteStarted();
                            boolean written = taskRepository.markSuccess(claimed.taskId(), claimed.claimToken(), dbNow);
                            if (!written) {
                                ctx.setDetail("update-zero-rows");
                                return TxDecision.refused();
                            }
                            return TxDecision.committed(new SuccessWrite(row.scheduledAt(), dbNow));
                        }));
        if (result.outcome() != DbOutcomeKind.COMMITTED || result.value() == null) {
            if (result.outcome() != DbOutcomeKind.EXPLICIT_REFUSAL) {
                log.warn("DeferX 成功回写未确认成功: taskId=" + claimed.taskId()
                        + ", outcome=" + result.outcome(), result.error());
            }
            return;
        }
        Instant scheduledAt = result.value().scheduledAt();
        Instant finishedAt = result.value().finishedAt();
        Long scheduledToFinishedMillis = (scheduledAt != null && finishedAt != null)
                ? Duration.between(scheduledAt, finishedAt).toMillis()
                : null;
        emitTaskSuccessSafely(new TaskSuccessEvent(
                claimed.taskId(),
                claimed.claimToken(),
                claimed.eventType(),
                claimed.attempts(),
                scheduledAt,
                finishedAt,
                scheduledToFinishedMillis));
    }

    /**
     * 有界同轮回写重试：仅对连接获取失败、锁/SQL 失败与提交未知在预算内使用同一 {@code claimToken}
     * 重试同一轮原结果，绝不重跑监听；遇 {@code COMMITTED} 或 {@code EXPLICIT_REFUSAL} 立即结束
     * （明确拒绝置 {@code ownershipLost=true}）。超出尝试次数或单调时钟窗口后退出，交由 DB 实际租约恢复。
     */
    private <T> TxResult<T> retryWriteback(
            ClaimedTask claimed, DbOperation op, Supplier<TxResult<T>> attempt) {
        long windowMs = Math.min(
                Math.max(leaseDuration.toMillis() / 2L, MIN_WRITEBACK_RETRY_WINDOW_MS),
                MAX_WRITEBACK_RETRY_WINDOW_MS);
        long deadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(windowMs);
        TxResult<T> result = null;
        for (int attemptIndex = 1; attemptIndex <= MAX_WRITEBACK_ATTEMPTS; attemptIndex++) {
            result = attempt.get();
            DbOutcomeKind outcome = result.outcome();
            emitWritebackSafely(new WritebackEvent(
                    claimed.taskId(),
                    claimed.claimToken(),
                    claimed.eventType(),
                    op,
                    attemptIndex,
                    outcome,
                    result.durationNanos(),
                    result.detail()));
            if (outcome == DbOutcomeKind.COMMITTED) {
                return result;
            }
            if (outcome == DbOutcomeKind.EXPLICIT_REFUSAL) {
                // DB 已明确拒收本轮回写，标记失权并立刻停止后续同轮重试与续租
                claimed.ownershipLost().set(true);
                return result;
            }
            if (claimed.ownershipLost().get()
                    || !isRetryableWritebackOutcome(outcome)
                    || attemptIndex >= MAX_WRITEBACK_ATTEMPTS) {
                return result;
            }
            long backoffMs = WRITEBACK_RETRY_BACKOFF_MS[attemptIndex - 1];
            long remainingNanos = deadlineNanos - System.nanoTime();
            if (remainingNanos <= TimeUnit.MILLISECONDS.toNanos(backoffMs)) {
                log.warn("DeferX 同轮回写重试预算耗尽: op=" + op
                        + ", taskId=" + claimed.taskId()
                        + ", attempts=" + attemptIndex
                        + ", lastOutcome=" + outcome);
                return result;
            }
            if (!awaitWritebackRetryBackoff(backoffMs)) {
                return result;
            }
            if (claimed.ownershipLost().get() || System.nanoTime() >= deadlineNanos) {
                return result;
            }
        }
        return result;
    }

    private static boolean isRetryableWritebackOutcome(DbOutcomeKind outcome) {
        return outcome == DbOutcomeKind.CONNECTION_ACQUISITION_FAILED
                || outcome == DbOutcomeKind.DB_LOCK_OR_SQL_FAILED
                || outcome == DbOutcomeKind.COMMIT_UNKNOWN;
    }

    private static boolean awaitWritebackRetryBackoff(long backoffMs) {
        CountDownLatch wait = new CountDownLatch(1);
        try {
            wait.await(backoffMs, TimeUnit.MILLISECONDS);
            return true;
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    /**
     * 显式短事务状态机：严格区分连接获取失败、事务内锁/SQL 失败、提交结果未知、明确拒绝与正常提交。
     */
    private <T> TxResult<T> executeShortTx(
            DbOperation op, UUID taskId, UUID claimToken, TxCallback<T> callback) {
        long startNanos = System.nanoTime();
        DefaultTransactionDefinition def =
                new DefaultTransactionDefinition(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        def.setTimeout(taskRepository.dbTimeouts().txTimeoutSeconds());
        TxPhase phase = TxPhase.ACQUIRING_CONNECTION;
        TransactionStatus status = null;
        DeferXDbTimeouts.DbTimeoutSnapshot snapshot = null;
        TxCallContext ctx = new TxCallContext();
        DbCallEvent event;
        TxResult<T> result;
        try {
            status = transactionManager.getTransaction(def);
            phase = TxPhase.IN_TRANSACTION;
            TxDecision<T> decision;
            try (DeferXTaskRepository.TxTimeoutScope scope = taskRepository.applyWorkerTxTimeouts()) {
                snapshot = scope.snapshot();
                decision = callback.execute(ctx);
            }
            phase = TxPhase.COMMITTING;
            transactionManager.commit(status);
            long committedAtNanos = System.nanoTime();
            long durationNanos = Math.max(0L, committedAtNanos - startNanos);
            phase = TxPhase.COMPLETED;
            boolean committed = decision != null && decision.committed();
            DbOutcomeKind outcome = committed ? DbOutcomeKind.COMMITTED : DbOutcomeKind.EXPLICIT_REFUSAL;
            event = new DbCallEvent(
                    op, taskId, claimToken, outcome, committed,
                    durationNanos, ctx.taskExecuteAt, ctx.dbNowAfterLock, snapshot, ctx.detail);
            result = committed
                    ? TxResult.committed(decision.value(), durationNanos, committedAtNanos,
                            ctx.eventType, ctx.taskExecuteAt, ctx.dbNowAfterLock, ctx.detail)
                    : TxResult.refused(durationNanos, ctx.eventType, ctx.taskExecuteAt, ctx.dbNowAfterLock, ctx.detail);
        } catch (Throwable ex) {
            long durationNanos = Math.max(0L, System.nanoTime() - startNanos);
            DbOutcomeKind outcome;
            boolean writeStarted;
            if (phase == TxPhase.ACQUIRING_CONNECTION) {
                // 仅真实连接异常或无 cause 的 CannotCreateTransactionException 视为连接获取失败；其余归为锁/SQL 失败
                if (isConnectionAcquisitionFailure(ex)
                        || (ex instanceof CannotCreateTransactionException && ex.getCause() == null)) {
                    outcome = DbOutcomeKind.CONNECTION_ACQUISITION_FAILED;
                } else {
                    outcome = DbOutcomeKind.DB_LOCK_OR_SQL_FAILED;
                }
                writeStarted = false;
            } else if (phase == TxPhase.IN_TRANSACTION) {
                // TxTimeoutScope 已先于此处退出并恢复 MySQL 会话变量，再安全回滚
                rollbackQuietly(status);
                if (!ctx.writeStarted && isConnectionAcquisitionFailure(ex)) {
                    // 兼容 LazyConnectionDataSourceProxy 等写前延迟取连接失败
                    outcome = DbOutcomeKind.CONNECTION_ACQUISITION_FAILED;
                    writeStarted = false;
                } else {
                    outcome = DbOutcomeKind.DB_LOCK_OR_SQL_FAILED;
                    writeStarted = ctx.writeStarted;
                }
            } else if (phase == TxPhase.COMMITTING) {
                if (ex instanceof UnexpectedRollbackException) {
                    outcome = DbOutcomeKind.DB_LOCK_OR_SQL_FAILED;
                } else {
                    outcome = DbOutcomeKind.COMMIT_UNKNOWN;
                }
                // 纯只读 EXPLICIT_REFUSAL 阶段 commit 失败不得误标 writeStarted=true
                writeStarted = ctx.writeStarted;
            } else {
                outcome = DbOutcomeKind.COMMIT_UNKNOWN;
                writeStarted = ctx.writeStarted;
            }
            String detail = ctx.detail != null ? ctx.detail : summarizeError(ex);
            event = new DbCallEvent(
                    op, taskId, claimToken, outcome, writeStarted,
                    durationNanos, ctx.taskExecuteAt, ctx.dbNowAfterLock, snapshot, detail);
            result = TxResult.failed(outcome, ex, durationNanos, ctx.eventType,
                    ctx.taskExecuteAt, ctx.dbNowAfterLock, detail);
        }
        // 诊断观察者回调置于事务 try/catch 之外，即使抛出 Error 也绝不反转事务结论
        notifyDbCallSafely(event);
        return result;
    }

    private void notifyDbCallSafely(DbCallEvent event) {
        try {
            diagnosticObserver.onDbCall(event);
        } catch (RuntimeException ex) {
            log.warn("DeferX 诊断观察者回调异常", ex);
        }
    }

    private void notifyBeforeHandoffSafely(ClaimedTask claimed) {
        try {
            diagnosticObserver.onBeforeHandoff(claimed.taskId(), claimed.claimToken(), claimed.eventType());
        } catch (RuntimeException ex) {
            log.warn("DeferX onBeforeHandoff 回调异常", ex);
        }
    }

    private void emitClaimStageSafely(ClaimStageEvent event) {
        observability.recordClaim(event);
        try {
            diagnosticObserver.onClaimStage(event);
        } catch (RuntimeException ex) {
            log.warn("DeferX onClaimStage 回调异常", ex);
        }
    }

    private void emitHandoffSafely(ClaimedTask claimed, HandoffOutcome outcome, Long durationNanos) {
        HandoffEvent event = new HandoffEvent(
                claimed.taskId(),
                claimed.claimToken(),
                claimed.eventType(),
                claimed.trace().discoverySource(),
                outcome,
                durationNanos);
        observability.recordHandoff(event);
        try {
            diagnosticObserver.onHandoff(event);
        } catch (RuntimeException ex) {
            log.warn("DeferX onHandoff 回调异常", ex);
        }
    }

    private void emitListenerSafely(ListenerEvent event) {
        observability.recordListener(event);
        try {
            diagnosticObserver.onListener(event);
        } catch (RuntimeException ex) {
            log.warn("DeferX onListener 回调异常", ex);
        }
    }

    private void emitWritebackSafely(WritebackEvent event) {
        observability.recordWriteback(event);
        try {
            diagnosticObserver.onWriteback(event);
        } catch (RuntimeException ex) {
            log.warn("DeferX onWriteback 回调异常", ex);
        }
    }

    private void emitTaskSuccessSafely(TaskSuccessEvent event) {
        observability.recordTaskSuccess(event);
        try {
            diagnosticObserver.onTaskSuccess(event);
        } catch (RuntimeException ex) {
            log.warn("DeferX onTaskSuccess 回调异常", ex);
        }
    }

    private void emitTerminalFailureSafely(TerminalFailureEvent event) {
        observability.recordTerminalFailure(event);
        try {
            diagnosticObserver.onTerminalFailure(event);
        } catch (RuntimeException ex) {
            log.warn("DeferX onTerminalFailure 回调异常", ex);
        }
        // 仅在 DB 确认 COMMITTED 后于收尾线程同步触发公开回调；逐个隔离异常，绝不阻塞槽位释放或影响终态
        List<DeferXTerminalFailureNotifier> notifiers = this.terminalFailureNotifiers;
        if (event == null || notifiers.isEmpty()) {
            return;
        }
        DeferXTerminalFailureEvent publicEvent = toPublicTerminalFailureEvent(event);
        if (publicEvent == null) {
            return;
        }
        for (DeferXTerminalFailureNotifier notifier : notifiers) {
            if (notifier == null) {
                continue;
            }
            try {
                notifier.onTerminalFailure(publicEvent);
            } catch (RuntimeException ex) {
                log.warn("DeferX 最终失败通知回调异常（已隔离）: taskId=" + publicEvent.taskId()
                        + ", eventType=" + publicEvent.eventType()
                        + ", notifier=" + notifier.getClass().getName(), ex);
            }
        }
    }

    private static DeferXTerminalFailureEvent toPublicTerminalFailureEvent(TerminalFailureEvent event) {
        if (event.taskId() == null || event.category() == null
                || event.subReason() == null || event.finishedAt() == null) {
            log.warn("DeferX 跳过公开最终失败通知：内部事件缺少必需字段, taskId=" + event.taskId());
            return null;
        }
        return new DeferXTerminalFailureEvent(
                event.taskId(),
                WorkerObservability.safeEventType(event.eventType()),
                event.attempts(),
                event.maxAttempts(),
                event.category(),
                event.subReason(),
                event.lastError(),
                event.finishedAt());
    }

    private void rollbackQuietly(TransactionStatus status) {
        if (status == null || status.isCompleted()) {
            return;
        }
        try {
            transactionManager.rollback(status);
        } catch (RuntimeException rollbackEx) {
            log.warn("DeferX 短事务回滚失败", rollbackEx);
        }
    }

    private static boolean isConnectionAcquisitionFailure(Throwable ex) {
        IdentityHashMap<Throwable, Boolean> visited = new IdentityHashMap<>();
        Throwable current = ex;
        while (current != null && visited.put(current, Boolean.TRUE) == null) {
            if (current instanceof CannotGetJdbcConnectionException
                    || current instanceof SQLTransientConnectionException) {
                return true;
            }
            if (current instanceof SQLException sqlEx) {
                String sqlState = sqlEx.getSQLState();
                if (sqlState != null && sqlState.startsWith("08")) {
                    return true;
                }
            }
            current = current.getCause();
        }
        return false;
    }

    private static String summarizeError(Throwable ex) {
        if (ex == null) {
            return null;
        }
        String message = ex.getMessage();
        String base = message == null || message.isBlank()
                ? ex.getClass().getSimpleName()
                : ex.getClass().getSimpleName() + ": " + message;
        SQLException sqlEx = findSqlException(ex);
        if (sqlEx != null) {
            return base + " [SQLState=" + sqlEx.getSQLState()
                    + ", errorCode=" + sqlEx.getErrorCode() + "]";
        }
        return base;
    }

    private static SQLException findSqlException(Throwable ex) {
        IdentityHashMap<Throwable, Boolean> visited = new IdentityHashMap<>();
        Throwable current = ex;
        while (current != null && visited.put(current, Boolean.TRUE) == null) {
            if (current instanceof SQLException sqlEx) {
                return sqlEx;
            }
            current = current.getCause();
        }
        return null;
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
            return new IdlePlan(scanInterval, null, false);
        }
        if (!redisDiscoveryAvailable) {
            return new IdlePlan(offlineScanInterval, null, false);
        }
        long baseMaxWait = Math.min(scanInterval.toMillis(),
                TimeUnit.NANOSECONDS.toMillis(nextDbFallbackNanos - System.nanoTime()));
        long maxWait = baseMaxWait;
        RedisHeadWait headWait = null;
        boolean headDueBounded = false;
        try {
            Long head = redisIndex.headEpochMillis();
            if (head != null) {
                long headWaitMs = Math.max(25L, head - System.currentTimeMillis());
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
        return new IdlePlan(Duration.ofMillis(Math.max(1, maxWait)), headWait, headDueBounded);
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

    private record IdlePlan(Duration timeout, RedisHeadWait headWait, boolean headDueBounded) {}

    private void awaitIdle(IdlePlan plan, long observedWake) {
        synchronized (monitor) {
            if (running && observedWake == redisWakeVersion) {
                long wakeBefore = redisWakeVersion;
                long plainWakeBefore = wakeSequence;
                long waitMillis = Math.max(1L, plan.timeout().toMillis());
                long waitStartNanos = System.nanoTime();
                if (redisIndex != null) {
                    redisPopsAtLastIdle = redisPops.get();
                    lastRedisHeadWait = plan.headWait();
                }
                notifyIdleWaitEnteredSafely(waitMillis, slots.availablePermits());
                boolean interrupted = false;
                try {
                    monitor.wait(waitMillis);
                } catch (InterruptedException ex) {
                    interrupted = true;
                    Thread.currentThread().interrupt();
                }
                long elapsedNanos = System.nanoTime() - waitStartNanos;
                boolean noExternalWake = redisWakeVersion == wakeBefore && wakeSequence == plainWakeBefore;
                String wakeReason;
                if (interrupted) {
                    wakeReason = "INTERRUPTED";
                } else if (!running) {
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
                notifyIdleWaitExitedSafely(wakeReason, elapsedNanos);
                if (redisIndex != null) {
                    boolean waitCompleted = elapsedNanos >= TimeUnit.MILLISECONDS.toNanos(waitMillis)
                            || (plan.headWait() != null && System.currentTimeMillis() >= plan.headWait().score());
                    if (!noExternalWake) {
                        pendingRedisDiscoverySource = DiscoverySource.REDIS_WAKE_OR_RECHECK;
                    } else if (plan.headDueBounded() && waitCompleted) {
                        // 仅由非空队头截断等待、无外部信号且真正等待完成时才标记 REDIS_HEAD_DUE
                        pendingRedisDiscoverySource = DiscoverySource.REDIS_HEAD_DUE;
                    } else {
                        pendingRedisDiscoverySource = DiscoverySource.UNKNOWN;
                    }
                }
            } else if (redisIndex != null && observedWake != redisWakeVersion) {
                pendingRedisDiscoverySource = DiscoverySource.REDIS_WAKE_OR_RECHECK;
            }
        }
    }

    private void notifyIdleWaitEnteredSafely(long waitMillis, int availableSlots) {
        try {
            diagnosticObserver.onIdleWaitEntered(waitMillis, availableSlots);
        } catch (RuntimeException ex) {
            log.warn("DeferX 诊断观察者 onIdleWaitEntered 异常，已忽略", ex);
        }
    }

    private void notifyIdleWaitExitedSafely(String wakeReason, long elapsedNanos) {
        try {
            diagnosticObserver.onIdleWaitExited(wakeReason, elapsedNanos);
        } catch (RuntimeException ex) {
            log.warn("DeferX 诊断观察者 onIdleWaitExited 异常，已忽略", ex);
        }
    }

    public void signalRedisWake() {
        synchronized (monitor) {
            redisWakeSignals.incrementAndGet();
            redisWakeVersion++;
            pendingRedisDiscoverySource = DiscoverySource.REDIS_WAKE_OR_RECHECK;
            monitor.notifyAll();
        }
    }

    public void signalRedisSubscribed() {
        synchronized (monitor) {
            redisSubscriptionAcks.incrementAndGet();
            redisWakeVersion++;
            pendingRedisDiscoverySource = DiscoverySource.REDIS_WAKE_OR_RECHECK;
            monitor.notifyAll();
        }
    }

    private void wake() {
        synchronized (monitor) {
            wakeSequence++;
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

    private enum TxPhase {
        ACQUIRING_CONNECTION,
        IN_TRANSACTION,
        COMMITTING,
        COMPLETED
    }

    @FunctionalInterface
    private interface TxCallback<T> {
        TxDecision<T> execute(TxCallContext ctx);
    }

    private static final class TxCallContext {
        private boolean writeStarted;
        private String eventType;
        private Instant taskExecuteAt;
        private Instant dbNowAfterLock;
        private String detail;

        void markWriteStarted() {
            this.writeStarted = true;
        }

        void setEventType(String eventType) {
            this.eventType = eventType;
        }

        void setTaskExecuteAt(Instant taskExecuteAt) {
            this.taskExecuteAt = taskExecuteAt;
        }

        void setDbNowAfterLock(Instant dbNowAfterLock) {
            this.dbNowAfterLock = dbNowAfterLock;
        }

        void setDetail(String detail) {
            this.detail = detail;
        }
    }

    private record DiscoveryBatch(List<UUID> ids, DiscoverySource source, Long discoveredAtNanos) {
    }

    private record RoundTrace(DiscoverySource discoverySource, Long discoveredAtNanos, Long claimCommittedAtNanos) {
        static final RoundTrace UNKNOWN = new RoundTrace(DiscoverySource.UNKNOWN, null, null);
    }

    private record TxDecision<T>(boolean committed, T value) {
        static <T> TxDecision<T> committed(T value) {
            return new TxDecision<>(true, value);
        }

        static <T> TxDecision<T> refused() {
            return new TxDecision<>(false, null);
        }
    }

    private record TxResult<T>(
            DbOutcomeKind outcome,
            T value,
            Throwable error,
            long durationNanos,
            Long committedAtNanos,
            String eventType,
            Instant taskExecuteAt,
            Instant dbNowAfterLock,
            String detail) {
        static <T> TxResult<T> committed(
                T value,
                long durationNanos,
                Long committedAtNanos,
                String eventType,
                Instant taskExecuteAt,
                Instant dbNowAfterLock,
                String detail) {
            return new TxResult<>(DbOutcomeKind.COMMITTED, value, null,
                    durationNanos, committedAtNanos, eventType, taskExecuteAt, dbNowAfterLock, detail);
        }

        static <T> TxResult<T> refused(
                long durationNanos,
                String eventType,
                Instant taskExecuteAt,
                Instant dbNowAfterLock,
                String detail) {
            return new TxResult<>(DbOutcomeKind.EXPLICIT_REFUSAL, null, null,
                    durationNanos, null, eventType, taskExecuteAt, dbNowAfterLock, detail);
        }

        static <T> TxResult<T> failed(
                DbOutcomeKind outcome,
                Throwable error,
                long durationNanos,
                String eventType,
                Instant taskExecuteAt,
                Instant dbNowAfterLock,
                String detail) {
            return new TxResult<>(outcome, null, error,
                    durationNanos, null, eventType, taskExecuteAt, dbNowAfterLock, detail);
        }
    }

    /**
     * 轻量续租句柄：仅持有任务标识、本轮领取标识、失权状态与在途定时 Future，
     * 绝不引用 {@link ClaimedTask} 或原始载荷，确保短任务完成后可立刻取消并释放堆内存。
     */
    private static final class RenewLeaseHandle {
        private final UUID taskId;
        private final UUID claimToken;
        private final AtomicBoolean ownershipLost;
        private final AtomicBoolean finished = new AtomicBoolean(false);
        private final AtomicReference<ScheduledFuture<?>> nextRenew = new AtomicReference<>();

        private RenewLeaseHandle(UUID taskId, UUID claimToken, AtomicBoolean ownershipLost) {
            this.taskId = taskId;
            this.claimToken = claimToken;
            this.ownershipLost = ownershipLost;
        }

        UUID taskId() {
            return taskId;
        }

        UUID claimToken() {
            return claimToken;
        }

        AtomicBoolean ownershipLost() {
            return ownershipLost;
        }

        boolean isActive() {
            return !finished.get() && !ownershipLost.get();
        }

        void track(ScheduledFuture<?> future) {
            ScheduledFuture<?> previous = nextRenew.getAndSet(future);
            if (previous != null && previous != future) {
                previous.cancel(false);
            }
            if (!isActive() && nextRenew.compareAndSet(future, null)) {
                future.cancel(false);
            }
        }

        void cancelCurrent(ScheduledFuture<?> future) {
            if (nextRenew.compareAndSet(future, null)) {
                future.cancel(false);
            }
        }

        void finish() {
            finished.set(true);
            ScheduledFuture<?> current = nextRenew.getAndSet(null);
            if (current != null) {
                current.cancel(false);
            }
        }
    }

    private record ClaimedTask(
            UUID taskId,
            UUID claimToken,
            String eventType,
            String payload,
            String businessKey,
            int attempts,
            int maxAttempts,
            AtomicBoolean ownershipLost,
            RoundTrace trace
    ) {
        // 保留 7 参构造兼容现有反射单测
        ClaimedTask(
                UUID taskId,
                UUID claimToken,
                String eventType,
                String payload,
                String businessKey,
                int attempts,
                int maxAttempts) {
            this(taskId, claimToken, eventType, payload, businessKey, attempts, maxAttempts,
                    new AtomicBoolean(false), RoundTrace.UNKNOWN);
        }

        ClaimedTask withTrace(RoundTrace newTrace) {
            return new ClaimedTask(taskId, claimToken, eventType, payload, businessKey,
                    attempts, maxAttempts, ownershipLost, newTrace);
        }
    }

    private record SuccessWrite(Instant scheduledAt, Instant finishedAt) {
    }

    private record TerminalFailureWrite(Instant finishedAt) {
    }

    private record RecoveryWrite(
            boolean written,
            UUID taskId,
            Instant executeAt,
            TerminalFailureEvent terminalFailure) {
        static final RecoveryWrite NONE = new RecoveryWrite(false, null, null, null);

        static RecoveryWrite pending(UUID taskId, Instant executeAt) {
            return new RecoveryWrite(true, taskId, executeAt, null);
        }

        static RecoveryWrite failed(
                UUID taskId,
                UUID claimToken,
                String eventType,
                int attempts,
                int maxAttempts,
                String lastError,
                TerminalFailureSubReason subReason,
                Instant finishedAt) {
            return new RecoveryWrite(true, taskId, null, new TerminalFailureEvent(
                    taskId,
                    claimToken,
                    eventType,
                    attempts,
                    maxAttempts,
                    TerminalFailureCategory.LEASE_EXPIRED_EXHAUSTED,
                    subReason,
                    lastError,
                    finishedAt));
        }
    }

    private record WorkerDeferXContext(UUID taskId, int attempt, int maxAttempts) implements DeferXContext {
    }
}
