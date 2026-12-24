package io.github.codingox.deferx.internal.cleanup;

import io.github.codingox.deferx.autoconfigure.DeferXProperties;
import io.github.codingox.deferx.internal.jdbc.DeferXJdbcResources;
import io.github.codingox.deferx.internal.jdbc.DeferXTaskRepository;
import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.boot.convert.DurationStyle;
import org.springframework.context.SmartLifecycle;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * 终态历史清理器：按状态用 DB 截止时间分批删除过期 SUCCESS / CANCELLED / FAILED，不碰活跃行。
 *
 * <p>独立于 Worker 开关。{@code failed-retention=never} 时本轮不查询失败行。
 * 候选查询与删除都复核同一 {@code status} 与 {@code finished_at < cutoff}；
 * 单批与单轮条数使用内部上限，不公开配置。</p>
 *
 * @author CodingOX
 * @since 2026-12-24
 */
public final class DeferXCleanup implements SmartLifecycle, DisposableBean {

    private static final Log log = LogFactory.getLog(DeferXCleanup.class);

    /** 与 Worker 候选上限对齐：单批最多取 32 条再删除复核。 */
    public static final int INTERNAL_BATCH_LIMIT = 32;
    /** 单轮跨三个终态合计最多删除 256 条，剩余留给下一间隔。 */
    public static final int INTERNAL_ROUND_LIMIT = 256;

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
    private final DeferXTaskRepository taskRepository;
    private final Object lifecycleLock = new Object();
    private final Object monitor = new Object();
    private final CopyOnWriteArrayList<Integer> lastListLimits = new CopyOnWriteArrayList<>();
    private final CopyOnWriteArrayList<Short> lastQueriedStatuses = new CopyOnWriteArrayList<>();

    private volatile boolean running;
    private Thread loopThread;
    private volatile int lastDeletedCount;

    public DeferXCleanup(DeferXJdbcResources resources, DeferXProperties properties) {
        this(resources, properties, new DeferXTaskRepository(resources));
    }

    public DeferXCleanup(
            DeferXJdbcResources resources,
            DeferXProperties properties,
            DeferXTaskRepository taskRepository) {
        DeferXProperties.Cleanup cleanup = properties.getCleanup();
        this.enabled = cleanup.isEnabled();
        this.interval = requirePositive(cleanup.getInterval(), "deferx.cleanup.interval");
        this.successRetention = requirePositive(
                cleanup.getSuccessRetention(), "deferx.cleanup.success-retention");
        this.cancelledRetention = requirePositive(
                cleanup.getCancelledRetention(), "deferx.cleanup.cancelled-retention");
        this.failedRetention = parseFailedRetention(cleanup.getFailedRetention());
        this.taskRepository = taskRepository;
    }

    private static Duration requirePositive(Duration value, String name) {
        if (value == null || value.isZero() || value.isNegative()) {
            throw new IllegalStateException(name + " 必须为正时长，当前: " + value);
        }
        return value;
    }

    /**
     * {@code never} 表示永久保留（返回 empty）；其余必须是正时长。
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
                    "deferx.cleanup.failed-retention 必须为正时长或 never，当前: " + raw, ex);
        }
        if (parsed.isZero() || parsed.isNegative()) {
            throw new IllegalStateException(
                    "deferx.cleanup.failed-retention 必须为正时长或 never，当前: " + raw);
        }
        return Optional.of(parsed);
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
            Thread thread = new Thread(this::runLoop, "deferx-cleanup");
            thread.setDaemon(true);
            loopThread = thread;
            thread.start();
        }
    }

    @Override
    public void stop() {
        synchronized (lifecycleLock) {
            running = false;
            synchronized (monitor) {
                monitor.notifyAll();
            }
            Thread thread = loopThread;
            loopThread = null;
            if (thread != null) {
                try {
                    thread.join(Duration.ofSeconds(5).toMillis());
                } catch (InterruptedException ex) {
                    Thread.currentThread().interrupt();
                }
            }
        }
    }

    @Override
    public void destroy() {
        stop();
    }

    private void runLoop() {
        while (running) {
            try {
                runOnce();
            } catch (RuntimeException ex) {
                log.warn("DeferX 终态清理本轮失败，将在间隔后重试: " + ex.getMessage(), ex);
            }
            awaitInterval();
        }
    }

    private void awaitInterval() {
        long deadlineNanos = System.nanoTime() + interval.toNanos();
        synchronized (monitor) {
            while (running) {
                long remainingMs = (deadlineNanos - System.nanoTime()) / 1_000_000L;
                if (remainingMs <= 0L) {
                    return;
                }
                try {
                    monitor.wait(remainingMs);
                } catch (InterruptedException ex) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
        }
    }

    /**
     * 按 SUCCESS → CANCELLED → FAILED 分别查询并删除超过保留期的终态行。
     *
     * @return 本轮实际删除行数
     */
    public int runOnce() {
        lastListLimits.clear();
        lastQueriedStatuses.clear();
        int deleted = 0;
        deleted += drainStatus(DeferXTaskRepository.STATUS_SUCCESS, Optional.of(successRetention), deleted);
        deleted += drainStatus(DeferXTaskRepository.STATUS_CANCELLED, Optional.of(cancelledRetention), deleted);
        deleted += drainStatus(DeferXTaskRepository.STATUS_FAILED, failedRetention, deleted);
        lastDeletedCount = deleted;
        return deleted;
    }

    /**
     * 对单一终态排空：每批用当前 DB 时间重算 cutoff，删除复核同一状态与截止时间。
     */
    private int drainStatus(short status, Optional<Duration> retention, int alreadyDeleted) {
        if (retention.isEmpty()) {
            return 0;
        }
        int deleted = 0;
        while (alreadyDeleted + deleted < INTERNAL_ROUND_LIMIT) {
            int want = Math.min(INTERNAL_BATCH_LIMIT, INTERNAL_ROUND_LIMIT - alreadyDeleted - deleted);
            Instant dbNow = taskRepository.queryDbNow();
            Instant cutoff = dbNow.minus(retention.get());
            lastQueriedStatuses.add(status);
            lastListLimits.add(want);
            List<UUID> ids = taskRepository.listFinishedIds(status, cutoff, want);
            if (ids.isEmpty()) {
                break;
            }
            int n = taskRepository.deleteFinished(ids, status, cutoff);
            deleted += n;
            if (ids.size() < want) {
                break;
            }
        }
        return deleted;
    }

    public int lastDeletedCount() {
        return lastDeletedCount;
    }

    public List<Integer> lastListLimits() {
        return List.copyOf(lastListLimits);
    }

    public List<Short> lastQueriedStatuses() {
        return List.copyOf(lastQueriedStatuses);
    }

    public List<Short> terminalStatuses() {
        List<Short> copy = new ArrayList<>(TERMINAL_STATUSES.length);
        for (short status : TERMINAL_STATUSES) {
            copy.add(status);
        }
        return copy;
    }
}
