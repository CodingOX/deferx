package io.github.codingox.deferx.bench;

import io.github.codingox.deferx.DeferXTerminalFailureEvent;
import io.github.codingox.deferx.DeferXTerminalFailureNotifier;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.stereotype.Component;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.RejectedExecutionHandler;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 压测靶场最终失败通知回调实现（ADR-0019）。
 *
 * <p>严格遵守回调契约：{@link #onTerminalFailure} 仅向有界异步队列投递任务，
 * <strong>绝不阻塞 Worker 收尾线程</strong>；队列满时丢弃最旧待处理记录并累加丢弃计数。
 * 内存中仅保留最近 20 条脱敏事件摘要，不包含载荷或业务键。</p>
 *
 * @author CodingOX
 * @since 2026-12-26
 */
@Component
public class BenchTerminalFailureNotifier implements DeferXTerminalFailureNotifier, DisposableBean {

    private static final Logger log = LoggerFactory.getLogger(BenchTerminalFailureNotifier.class);
    private static final int QUEUE_CAPACITY = 256;
    private static final int MAX_RECENT_EVENTS = 20;

    private final MeterRegistry meterRegistry;
    private final AtomicLong totalCount = new AtomicLong();
    private final AtomicLong droppedCount = new AtomicLong();
    private final Deque<NotifiedFailureRecord> recentEvents = new ArrayDeque<>(MAX_RECENT_EVENTS);
    private final ThreadPoolExecutor executor;

    public BenchTerminalFailureNotifier(ObjectProvider<MeterRegistry> meterRegistryProvider) {
        this.meterRegistry = meterRegistryProvider.getIfUnique();
        ThreadFactory threadFactory = runnable -> {
            Thread thread = new Thread(runnable, "bench-failure-notifier");
            thread.setDaemon(true);
            return thread;
        };
        // 类似 DiscardOldestPolicy，但避免递归 execute 并精确记录丢弃计数
        RejectedExecutionHandler discardOldestCounting = (runnable, pool) -> {
            if (pool.isShutdown()) {
                droppedCount.incrementAndGet();
                return;
            }
            if (pool.getQueue().poll() != null) {
                droppedCount.incrementAndGet();
            }
            if (!pool.getQueue().offer(runnable)) {
                droppedCount.incrementAndGet();
            }
        };
        this.executor = new ThreadPoolExecutor(
                1,
                1,
                0L,
                TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(QUEUE_CAPACITY),
                threadFactory,
                discardOldestCounting
        );
    }

    @Override
    public void onTerminalFailure(DeferXTerminalFailureEvent event) {
        if (event == null) {
            return;
        }
        NotifiedFailureRecord record = new NotifiedFailureRecord(
                event.taskId().toString(),
                event.eventType(),
                event.attempts(),
                event.maxAttempts(),
                event.category().name(),
                event.subReason().name(),
                event.sanitizedLastError(),
                event.finishedAt().toString()
        );
        // 异步投递，确保 Worker 收尾线程零阻塞
        executor.execute(() -> recordAsync(record));
    }

    private void recordAsync(NotifiedFailureRecord record) {
        totalCount.incrementAndGet();
        synchronized (recentEvents) {
            if (recentEvents.size() >= MAX_RECENT_EVENTS) {
                recentEvents.removeFirst();
            }
            recentEvents.addLast(record);
        }
        if (meterRegistry != null) {
            Counter.builder("bench.terminal_failure.notified")
                    .tag("event_type", record.eventType())
                    .tag("category", record.category())
                    .register(meterRegistry)
                    .increment();
        }
    }

    /**
     * 获取当前脱敏通知统计快照。
     */
    public NotifiedFailureStats snapshot() {
        List<NotifiedFailureRecord> copy;
        synchronized (recentEvents) {
            copy = new ArrayList<>(recentEvents);
        }
        return new NotifiedFailureStats(totalCount.get(), droppedCount.get(), copy);
    }

    /**
     * 重置内存通知统计（Micrometer Counter 保持单调递增语义不重建）。
     */
    public void resetMemoryCounters() {
        totalCount.set(0L);
        droppedCount.set(0L);
        synchronized (recentEvents) {
            recentEvents.clear();
        }
    }

    @Override
    public void destroy() {
        executor.shutdown();
        try {
            if (!executor.awaitTermination(3L, TimeUnit.SECONDS)) {
                executor.shutdownNow();
            }
        } catch (InterruptedException ex) {
            executor.shutdownNow();
            Thread.currentThread().interrupt();
            log.warn("关闭最终失败通知异步线程池时被中断");
        }
    }

    /**
     * 脱敏后的单条最终失败通知摘要（不含 payload、businessKey、claimToken）。
     */
    public record NotifiedFailureRecord(
            String taskId,
            String eventType,
            int attempts,
            int maxAttempts,
            String category,
            String subReason,
            String sanitizedLastError,
            String finishedAt
    ) {
    }

    /**
     * 最终失败通知汇总视图。
     */
    public record NotifiedFailureStats(
            long totalCount,
            long droppedCount,
            List<NotifiedFailureRecord> recentEvents
    ) {
    }
}
