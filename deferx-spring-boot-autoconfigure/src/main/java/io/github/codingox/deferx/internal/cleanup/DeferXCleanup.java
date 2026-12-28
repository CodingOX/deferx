package io.github.codingox.deferx.internal.cleanup;

import io.github.codingox.deferx.autoconfigure.DeferXProperties;
import io.github.codingox.deferx.internal.jdbc.DeferXJdbcResources;
import io.github.codingox.deferx.internal.jdbc.DeferXTaskRepository;
import io.github.codingox.deferx.internal.scheduler.DeferXTimeRules;
import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.boot.convert.DurationStyle;
import org.springframework.context.SmartLifecycle;

import java.time.DateTimeException;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 终态历史清理器：按状态用 DB 截止时间分批删除过期 SUCCESS / CANCELLED / FAILED，不碰活跃行。
 *
 * <p>独立于 Worker 开关。{@code failed-retention=never} 时本轮不查询失败行。
 * 候选查询与删除都复核同一 {@code status} 与 {@code finished_at < cutoff}；
 * 单批与单轮扫描工作量使用内部上限，跨终态逐批轮转避免单一终态饿死其余终态。</p>
 *
 * @author CodingOX
 * @since 2026-12-24
 */
public final class DeferXCleanup implements SmartLifecycle, DisposableBean {

    private static final Log log = LogFactory.getLog(DeferXCleanup.class);

    /** 内部单批删除上限：基于 #26 双库实测从 32 提升至 100，仍保持短事务按主键删行。 */
    public static final int INTERNAL_BATCH_LIMIT = 100;
    /** 单轮跨三个终态合计最多扫描 5,000 条候选（默认 1h 间隔下理论上限约 12 万行/天/副本）。 */
    public static final int INTERNAL_ROUND_LIMIT = 5_000;

    private static final Duration MIN_DURATION = Duration.ofMillis(1);
    private static final long MAX_SAFE_INTERVAL_SECONDS = Long.MAX_VALUE / 2000L;
    private static final long MAX_WAIT_SLICE_MS = 60_000L;
    private static final long STOP_JOIN_TIMEOUT_MS = 5_000L;

    private static final short[] TERMINAL_STATUSES = {
            DeferXTaskRepository.STATUS_SUCCESS,
            DeferXTaskRepository.STATUS_CANCELLED,
            DeferXTaskRepository.STATUS_FAILED
    };

    private final boolean enabled;
    private final Duration interval;
    private final Duration successRetention;
    private final Duration cancelledRetention;
    private final Optional<Duration> failedRetention;
    private final CleanupTaskStore taskStore;
    private final int batchLimit;
    private final int roundLimit;
    private final Object lifecycleLock = new Object();
    private final Object monitor = new Object();
    private final AtomicLong generationSeq = new AtomicLong();

    private volatile boolean running;
    private volatile long activeGeneration;
    private Thread loopThread;
    private volatile int lastDeletedCount;
    private volatile List<Integer> lastListLimits = List.of();
    private volatile List<Short> lastQueriedStatuses = List.of();

    /**
     * 使用默认批/轮预算与仓储实现构造清理组件。
     *
     * @param resources 已校验的 JDBC 资源
     * @param properties DeferX 配置属性
     */
    public DeferXCleanup(DeferXJdbcResources resources, DeferXProperties properties) {
        this(resources, properties, new DeferXTaskRepository(resources));
    }

    /**
     * 使用默认批/轮预算构造清理组件。
     *
     * @param resources 已校验的 JDBC 资源
     * @param properties DeferX 配置属性
     * @param taskRepository 任务仓储
     */
    public DeferXCleanup(
            DeferXJdbcResources resources, DeferXProperties properties, DeferXTaskRepository taskRepository) {
        this(resources, properties, taskRepository, INTERNAL_BATCH_LIMIT, INTERNAL_ROUND_LIMIT);
    }

    /**
     * 供内部测试覆写批/轮预算上限，不增加公开配置项。
     *
     * @param resources 已校验的 JDBC 资源
     * @param properties DeferX 配置属性
     * @param taskRepository 任务仓储
     * @param batchLimit 单批删除上限
     * @param roundLimit 单轮删除上限
     */
    public DeferXCleanup(
            DeferXJdbcResources resources,
            DeferXProperties properties,
            DeferXTaskRepository taskRepository,
            int batchLimit,
            int roundLimit) {
        this(properties, new JdbcCleanupTaskStore(resources, taskRepository), batchLimit, roundLimit);
    }

    /**
     * 包私有测试构造器：注入 {@link CleanupTaskStore} 窄接缝，支持无 JDBC 代理的纯内存行为验证。
     */
    DeferXCleanup(DeferXProperties properties, CleanupTaskStore taskStore) {
        this(properties, taskStore, INTERNAL_BATCH_LIMIT, INTERNAL_ROUND_LIMIT);
    }

    /**
     * 包私有完整构造器：注入 {@link CleanupTaskStore} 与自定义批/轮上限。
     */
    DeferXCleanup(DeferXProperties properties, CleanupTaskStore taskStore, int batchLimit, int roundLimit) {
        if (batchLimit < 1) {
            throw new IllegalArgumentException("batchLimit 必须大于等于 1，当前: " + batchLimit);
        }
        if (roundLimit < batchLimit) {
            throw new IllegalArgumentException(
                    "roundLimit 必须大于等于 batchLimit，当前: roundLimit=" + roundLimit + ", batchLimit=" + batchLimit);
        }
        DeferXProperties.Cleanup cleanup = properties.getCleanup();
        this.enabled = cleanup.isEnabled();
        this.interval = requireAtLeastOneMillis(cleanup.getInterval(), "deferx.cleanup.interval");
        this.successRetention = requireAtLeastOneMillis(
                cleanup.getSuccessRetention(), "deferx.cleanup.success-retention");
        this.cancelledRetention = requireAtLeastOneMillis(
                cleanup.getCancelledRetention(), "deferx.cleanup.cancelled-retention");
        this.failedRetention = parseFailedRetention(cleanup.getFailedRetention());
        this.taskStore = Objects.requireNonNull(taskStore, "taskStore 不能为空");
        this.batchLimit = batchLimit;
        this.roundLimit = roundLimit;
    }

    private static Duration requireAtLeastOneMillis(Duration value, String name) {
        if (value == null || value.compareTo(MIN_DURATION) < 0) {
            throw new IllegalStateException(name + " 必须至少为 1ms，当前: " + value);
        }
        return value;
    }

    /**
     * {@code never} 表示永久保留（返回 empty）；其余必须至少为 1ms。
     */
    static Optional<Duration> parseFailedRetention(String raw) {
        if (raw == null || raw.isBlank()) {
            throw new IllegalStateException("deferx.cleanup.failed-retention 不能为空");
        }
        String trimmed = raw.trim();
        if ("never".equalsIgnoreCase(trimmed)) {
            return Optional.empty();
        }
        Duration parsed;
        try {
            parsed = DurationStyle.detectAndParse(trimmed);
        } catch (RuntimeException ex) {
            throw new IllegalStateException(
                    "deferx.cleanup.failed-retention 必须为至少 1ms 的时长或 never，当前: " + raw, ex);
        }
        if (parsed.compareTo(MIN_DURATION) < 0) {
            throw new IllegalStateException(
                    "deferx.cleanup.failed-retention 必须为至少 1ms 的时长或 never，当前: " + raw);
        }
        return Optional.of(parsed);
    }

    /**
     * 计算双库一致的整毫秒截止时间；若下溢或早于 MySQL DATETIME(3) 安全下界则返回 empty 跳过本状态。
     */
    static Optional<Instant> computeSafeCutoff(Instant dbNow, Duration retention) {
        Instant raw;
        try {
            raw = dbNow.minus(retention);
        } catch (ArithmeticException | DateTimeException ex) {
            return Optional.empty();
        }
        Instant truncated = raw.truncatedTo(ChronoUnit.MILLIS);
        if (truncated.isBefore(DeferXTimeRules.MIN_SCHEDULED_AT)) {
            return Optional.empty();
        }
        return Optional.of(truncated);
    }

    private static long toSafeIntervalMillis(Duration duration) {
        if (duration.getSeconds() > MAX_SAFE_INTERVAL_SECONDS) {
            return Long.MAX_VALUE / 2L;
        }
        try {
            return Math.max(1L, duration.toMillis());
        } catch (ArithmeticException ex) {
            return Long.MAX_VALUE / 2L;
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
            long gen = generationSeq.incrementAndGet();
            activeGeneration = gen;
            running = true;
            Thread thread = new Thread(() -> runLoop(gen), "deferx-cleanup");
            thread.setDaemon(true);
            loopThread = thread;
            thread.start();
        }
    }

    @Override
    public void stop() {
        Thread thread;
        synchronized (lifecycleLock) {
            running = false;
            activeGeneration = generationSeq.incrementAndGet();
            synchronized (monitor) {
                monitor.notifyAll();
            }
            thread = loopThread;
        }
        if (thread != null) {
            thread.interrupt();
            try {
                thread.join(STOP_JOIN_TIMEOUT_MS);
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
            }
            synchronized (lifecycleLock) {
                if (loopThread == thread && !thread.isAlive()) {
                    loopThread = null;
                }
            }
        }
    }

    @Override
    public void destroy() {
        stop();
    }

    private boolean isActive(long gen) {
        return running && activeGeneration == gen && !Thread.currentThread().isInterrupted();
    }

    private void runLoop(long gen) {
        try {
            while (isActive(gen)) {
                try {
                    runOnceInternal(gen);
                    awaitInterval(gen);
                } catch (RuntimeException ex) {
                    if (!isActive(gen)) {
                        return;
                    }
                    log.warn("DeferX 终态清理本轮失败，将在间隔后重试: " + ex.getMessage(), ex);
                    awaitInterval(gen);
                }
            }
        } finally {
            synchronized (lifecycleLock) {
                if (loopThread == Thread.currentThread()) {
                    running = false;
                    loopThread = null;
                }
            }
        }
    }

    private void awaitInterval(long gen) {
        long remainingMs = toSafeIntervalMillis(interval);
        synchronized (monitor) {
            while (isActive(gen) && remainingMs > 0L) {
                long sliceMs = Math.min(remainingMs, MAX_WAIT_SLICE_MS);
                long beforeNanos = System.nanoTime();
                try {
                    monitor.wait(sliceMs);
                } catch (InterruptedException ex) {
                    Thread.currentThread().interrupt();
                    return;
                }
                long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - beforeNanos);
                remainingMs -= Math.max(1L, elapsedMs);
            }
        }
    }

    /**
     * 按 SUCCESS / CANCELLED / FAILED 逐批轮转查询并删除超过保留期的终态行。
     *
     * @return 本轮实际删除行数
     */
    public int runOnce() {
        return runOnceInternal(null);
    }

    private int runOnceInternal(Long expectedGeneration) {
        List<StatusPlan> plans = new ArrayList<>(3);
        plans.add(new StatusPlan(DeferXTaskRepository.STATUS_SUCCESS, successRetention));
        plans.add(new StatusPlan(DeferXTaskRepository.STATUS_CANCELLED, cancelledRetention));
        failedRetention.ifPresent(duration ->
                plans.add(new StatusPlan(DeferXTaskRepository.STATUS_FAILED, duration)));

        List<Integer> limits = new ArrayList<>();
        List<Short> queried = new ArrayList<>();
        boolean[] done = new boolean[plans.size()];
        int remainingBudget = roundLimit;
        int deleted = 0;

        while (remainingBudget > 0) {
            boolean anyActive = false;
            for (int i = 0; i < plans.size() && remainingBudget > 0; i++) {
                if (done[i]) {
                    continue;
                }
                if (expectedGeneration != null && !isActive(expectedGeneration)) {
                    publishRoundSnapshot(deleted, limits, queried);
                    return deleted;
                }
                anyActive = true;
                StatusPlan plan = plans.get(i);
                int want = Math.min(batchLimit, remainingBudget);
                try {
                    Instant dbNow = taskStore.queryDbNow();
                    Optional<Instant> cutoffOpt = computeSafeCutoff(dbNow, plan.retention());
                    if (cutoffOpt.isEmpty()) {
                        done[i] = true;
                        continue;
                    }
                    Instant cutoff = cutoffOpt.get();
                    queried.add(plan.status());
                    limits.add(want);
                    List<UUID> ids = taskStore.listFinishedIds(plan.status(), cutoff, want);
                    if (ids.isEmpty()) {
                        done[i] = true;
                        continue;
                    }
                    int n = taskStore.deleteFinishedBounded(ids, plan.status(), cutoff);
                    deleted += n;
                    // 无论实际删除几行，均按扫描候选数扣减单轮预算，防止并发零行删除突破上限或死循环
                    remainingBudget -= ids.size();
                    if (ids.size() < want) {
                        done[i] = true;
                    }
                } catch (RuntimeException ex) {
                    // 单终态异常隔离，继续尝试本轮其他终态
                    done[i] = true;
                    log.warn("DeferX 终态清理状态 " + plan.status() + " 失败，跳过本轮该状态: " + ex.getMessage(), ex);
                }
            }
            if (!anyActive) {
                break;
            }
        }
        publishRoundSnapshot(deleted, limits, queried);
        return deleted;
    }

    private void publishRoundSnapshot(int deleted, List<Integer> limits, List<Short> queried) {
        this.lastDeletedCount = deleted;
        this.lastListLimits = List.copyOf(limits);
        this.lastQueriedStatuses = List.copyOf(queried);
    }

    /**
     * 返回最近一轮累计删除的终态记录数。
     *
     * @return 删除记录数
     */
    public int lastDeletedCount() {
        return lastDeletedCount;
    }

    /**
     * 返回最近一轮各批次使用的查询上限快照。
     *
     * @return 查询上限只读列表
     */
    public List<Integer> lastListLimits() {
        return lastListLimits;
    }

    /**
     * 返回最近一轮实际查询过的终态状态码快照。
     *
     * @return 终态状态码只读列表
     */
    public List<Short> lastQueriedStatuses() {
        return lastQueriedStatuses;
    }

    /**
     * 返回受清理任务管理的全部终态状态码列表。
     *
     * @return 终态状态码列表
     */
    public List<Short> terminalStatuses() {
        List<Short> copy = new ArrayList<>(TERMINAL_STATUSES.length);
        for (short status : TERMINAL_STATUSES) {
            copy.add(status);
        }
        return copy;
    }

    private record StatusPlan(short status, Duration retention) {
    }
}
