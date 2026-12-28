package io.github.codingox.deferx.internal.worker;

import io.github.codingox.deferx.DeferXTerminalFailureEvent;
import io.github.codingox.deferx.DeferXTerminalFailureNotifier;
import io.github.codingox.deferx.TerminalFailureCategory;
import io.github.codingox.deferx.TerminalFailureSubReason;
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

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Consumer;

/**
 * Worker 内部线程安全低基数运行观测聚合器与最终失败结构化日志发射器。
 *
 * <p>零新增运行时依赖、零公开 SPI；严禁在任何计数维度中包含 taskId、businessKey、claimToken、
 * 异常原文、payload 或 remark。所有记录与日志出口均独立 {@code try/catch (RuntimeException)} 隔离，
 * 出口异常绝不向外传播、绝不改变任务状态、绝不阻塞执行槽释放。</p>
 *
 * @author CodingOX
 * @since 2026-12-24
 */
public final class WorkerObservability {

    private static final Log log = LogFactory.getLog(WorkerObservability.class);

    public record ClaimCounterKey(String eventType, DiscoverySource discoverySource, DbOutcomeKind outcome) {
    }

    public record HandoffCounterKey(String eventType, HandoffOutcome outcome) {
    }

    public record ListenerCounterKey(String eventType, ListenerOutcome outcome) {
    }

    public record WritebackCounterKey(String eventType, DbOperation operation, DbOutcomeKind outcome) {
    }

    public record TerminalFailureCounterKey(
            String eventType,
            TerminalFailureCategory category,
            TerminalFailureSubReason subReason) {
    }

    public record DurationStats(long count, long totalNanos, long minNanos, long maxNanos) {
        public static final DurationStats EMPTY = new DurationStats(0L, 0L, 0L, 0L);
    }

    public record LatencyStats(long count, long totalMillis, long minMillis, long maxMillis) {
        public static final LatencyStats EMPTY = new LatencyStats(0L, 0L, 0L, 0L);
    }

    /**
     * 内部事件驱动指标桥接钩子（供可选 Micrometer 桥接实现，默认 {@link #NO_OP}）。
     *
     * <p>每次观测事件发生时增量调用，避免基于 {@link #snapshot()} 轮询造成计数翻倍或漏计。</p>
     */
    public interface MetricsSink {

        MetricsSink NO_OP = new MetricsSink() {
        };

        default void recordDiscovery(DiscoverySource source) {
        }

        default void recordClaim(String eventType, DiscoverySource source, DbOutcomeKind outcome) {
        }

        default void recordHandoff(String eventType, HandoffOutcome outcome) {
        }

        default void recordListener(String eventType, ListenerOutcome outcome, long durationNanos) {
        }

        default void recordWriteback(String eventType, DbOperation operation, DbOutcomeKind outcome) {
        }

        default void recordTaskSuccess(String eventType, Long scheduledToFinishedMillis) {
        }

        default void recordTerminalFailure(
                String eventType,
                TerminalFailureCategory category,
                TerminalFailureSubReason subReason) {
        }
    }

    public record Snapshot(
            Map<DiscoverySource, Long> discoveryCounts,
            Map<ClaimCounterKey, Long> claimCounts,
            Map<HandoffCounterKey, Long> handoffCounts,
            Map<ListenerCounterKey, Long> listenerCounts,
            DurationStats listenerDurationStats,
            Map<WritebackCounterKey, Long> writebackCounts,
            Map<String, Long> successCounts,
            LatencyStats scheduledToFinishedStats,
            Map<TerminalFailureCounterKey, Long> terminalFailureCounts,
            Map<String, LatencyStats> scheduledToFinishedStatsByEventType) {
    }

    private final ConcurrentMap<DiscoverySource, LongAdder> discoveryCounts = new ConcurrentHashMap<>();
    private final ConcurrentMap<ClaimCounterKey, LongAdder> claimCounts = new ConcurrentHashMap<>();
    private final ConcurrentMap<HandoffCounterKey, LongAdder> handoffCounts = new ConcurrentHashMap<>();
    private final ConcurrentMap<ListenerCounterKey, LongAdder> listenerCounts = new ConcurrentHashMap<>();
    private final ConcurrentMap<WritebackCounterKey, LongAdder> writebackCounts = new ConcurrentHashMap<>();
    private final ConcurrentMap<String, LongAdder> successCounts = new ConcurrentHashMap<>();
    private final ConcurrentMap<TerminalFailureCounterKey, LongAdder> terminalFailureCounts = new ConcurrentHashMap<>();

    private final Object listenerStatsLock = new Object();
    private long listenerCount;
    private long listenerTotalNanos;
    private long listenerMinNanos = Long.MAX_VALUE;
    private long listenerMaxNanos = Long.MIN_VALUE;

    private final Object successLatencyLock = new Object();
    private long successLatencyCount;
    private long successLatencyTotalMillis;
    private long successLatencyMinMillis = Long.MAX_VALUE;
    private long successLatencyMaxMillis = Long.MIN_VALUE;
    private final ConcurrentMap<String, LatencyAccumulator> successLatencyByEventType = new ConcurrentHashMap<>();

    private volatile Consumer<String> terminalFailureLogSink = log::error;
    private volatile MetricsSink metricsSink = MetricsSink.NO_OP;
    private volatile WorkerDiagnosticObserver diagnosticObserver = WorkerDiagnostics.NO_OP;
    private volatile List<DeferXTerminalFailureNotifier> terminalFailureNotifiers = List.of();

    void setTerminalFailureLogSink(Consumer<String> sink) {
        this.terminalFailureLogSink = sink != null ? sink : log::error;
    }

    /**
     * 注册内部事件驱动指标桥接出口（传入 {@code null} 时回退为 {@link MetricsSink#NO_OP}）。
     */
    public void setMetricsSink(MetricsSink sink) {
        this.metricsSink = sink != null ? sink : MetricsSink.NO_OP;
    }

    /**
     * 注册内部诊断观察者（传入 {@code null} 时回退为 {@link WorkerDiagnostics#NO_OP}）。
     */
    void setDiagnosticObserver(WorkerDiagnosticObserver observer) {
        this.diagnosticObserver = observer != null ? observer : WorkerDiagnostics.NO_OP;
    }

    /**
     * 注册公开「尽力而为」最终失败通知回调列表（传入 {@code null} 时视为空列表，并过滤 {@code null} 元素）。
     */
    void setTerminalFailureNotifiers(List<DeferXTerminalFailureNotifier> notifiers) {
        if (notifiers == null || notifiers.isEmpty()) {
            this.terminalFailureNotifiers = List.of();
            return;
        }
        List<DeferXTerminalFailureNotifier> sanitized = new ArrayList<>(notifiers.size());
        for (DeferXTerminalFailureNotifier notifier : notifiers) {
            if (notifier != null) {
                sanitized.add(notifier);
            }
        }
        this.terminalFailureNotifiers = List.copyOf(sanitized);
    }

    /**
     * 统一发射发现阶段事件：写入低基数聚合、指标桥接与内部诊断观察者，逐路异常隔离。
     */
    void emitDiscovery(DiscoveryEvent event) {
        if (event == null) {
            return;
        }
        DiscoverySource normalized = event.discoverySource() != null
                ? event.discoverySource() : DiscoverySource.UNKNOWN;
        recordDiscovery(normalized);
        DiscoveryEvent normalizedEvent = event.discoverySource() == normalized
                ? event
                : new DiscoveryEvent(
                        event.source(),
                        event.availableSlotsBeforeReserve(),
                        event.reservedSlots(),
                        event.candidateRequestLimit(),
                        event.returnedCount(),
                        event.candidateIds() == null ? List.of() : List.copyOf(event.candidateIds()),
                        normalized,
                        event.discoveredAtNanos());
        runObserverSafely("onDiscovery", () -> diagnosticObserver.onDiscovery(normalizedEvent));
    }

    void emitClaimStage(ClaimStageEvent event) {
        recordClaim(event);
        runObserverSafely("onClaimStage", () -> diagnosticObserver.onClaimStage(event));
    }

    void emitHandoff(HandoffEvent event) {
        recordHandoff(event);
        runObserverSafely("onHandoff", () -> diagnosticObserver.onHandoff(event));
    }

    void emitListener(ListenerEvent event) {
        recordListener(event);
        runObserverSafely("onListener", () -> diagnosticObserver.onListener(event));
    }

    void emitWriteback(WritebackEvent event) {
        recordWriteback(event);
        runObserverSafely("onWriteback", () -> diagnosticObserver.onWriteback(event));
    }

    void emitTaskSuccess(TaskSuccessEvent event) {
        recordTaskSuccess(event);
        runObserverSafely("onTaskSuccess", () -> diagnosticObserver.onTaskSuccess(event));
    }

    /**
     * 统一发射已确认落库的最终失败事件：依次驱动低基数聚合、脱敏单行日志、指标桥接、
     * 内部诊断观察者，以及注册顺序同步触发的公开 {@link DeferXTerminalFailureNotifier} 列表；
     * 每路出口与每个通知回调彼此独立隔离，绝不向外传播异常或阻塞槽位释放。
     */
    void emitTerminalFailure(TerminalFailureEvent event) {
        recordTerminalFailure(event);
        runObserverSafely("onTerminalFailure", () -> diagnosticObserver.onTerminalFailure(event));
        notifyTerminalFailureListeners(event);
    }

    void notifyBeforeDiscover(String source, int reserved) {
        runObserverSafely("onBeforeDiscover", () -> diagnosticObserver.onBeforeDiscover(source, reserved));
    }

    void notifyDbCall(DbCallEvent event) {
        runObserverSafely("onDbCall", () -> diagnosticObserver.onDbCall(event));
    }

    void notifyBeforeHandoff(UUID taskId, UUID claimToken, String eventType) {
        runObserverSafely("onBeforeHandoff", () -> diagnosticObserver.onBeforeHandoff(taskId, claimToken, eventType));
    }

    void notifyIdleWaitEntered(long waitMillis, int availableSlots) {
        runObserverSafely("onIdleWaitEntered", () -> diagnosticObserver.onIdleWaitEntered(waitMillis, availableSlots));
    }

    void notifyIdleWaitExited(String wakeReason, long elapsedNanos) {
        runObserverSafely("onIdleWaitExited", () -> diagnosticObserver.onIdleWaitExited(wakeReason, elapsedNanos));
    }

    private void notifyTerminalFailureListeners(TerminalFailureEvent event) {
        List<DeferXTerminalFailureNotifier> notifiers = this.terminalFailureNotifiers;
        if (event == null || notifiers.isEmpty()) {
            return;
        }
        DeferXTerminalFailureEvent publicEvent = toPublicTerminalFailureEvent(event);
        if (publicEvent == null) {
            return;
        }
        for (DeferXTerminalFailureNotifier notifier : notifiers) {
            try {
                notifier.onTerminalFailure(publicEvent);
            } catch (RuntimeException ex) {
                try {
                    // 仅输出任务元信息、通知实现类名与异常类名，严禁打印异常消息或堆栈
                    log.warn("DeferX 最终失败通知回调异常（已隔离）: taskId=" + publicEvent.taskId()
                            + ", eventType=" + publicEvent.eventType()
                            + ", notifier=" + notifier.getClass().getName()
                            + ", errorType=" + ex.getClass().getName());
                } catch (RuntimeException ignored) {
                    // 极端情况下日志后端自身故障也不得反噬 Worker 线程
                }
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
                safeEventType(event.eventType()),
                event.attempts(),
                event.maxAttempts(),
                event.category(),
                event.subReason(),
                event.lastError(),
                event.finishedAt());
    }

    private static void runObserverSafely(String stage, Runnable action) {
        try {
            action.run();
        } catch (RuntimeException ex) {
            warnIsolation("observer." + stage, ex);
        }
    }

    private void recordDiscovery(DiscoverySource source) {
        DiscoverySource normalized = source != null ? source : DiscoverySource.UNKNOWN;
        try {
            increment(discoveryCounts, normalized);
        } catch (RuntimeException ex) {
            warnIsolation("recordDiscovery", ex);
        }
        try {
            metricsSink.recordDiscovery(normalized);
        } catch (RuntimeException ex) {
            warnIsolation("metricsSink.recordDiscovery", ex);
        }
    }

    private void recordClaim(ClaimStageEvent event) {
        if (event == null) {
            return;
        }
        String eventType = safeEventType(event.eventType());
        DiscoverySource source = event.discoverySource() != null
                ? event.discoverySource() : DiscoverySource.UNKNOWN;
        try {
            increment(claimCounts, new ClaimCounterKey(eventType, source, event.outcome()));
        } catch (RuntimeException ex) {
            warnIsolation("recordClaim", ex);
        }
        try {
            metricsSink.recordClaim(eventType, source, event.outcome());
        } catch (RuntimeException ex) {
            warnIsolation("metricsSink.recordClaim", ex);
        }
    }

    private void recordHandoff(HandoffEvent event) {
        if (event == null) {
            return;
        }
        String eventType = safeEventType(event.eventType());
        try {
            increment(handoffCounts, new HandoffCounterKey(eventType, event.outcome()));
        } catch (RuntimeException ex) {
            warnIsolation("recordHandoff", ex);
        }
        try {
            metricsSink.recordHandoff(eventType, event.outcome());
        } catch (RuntimeException ex) {
            warnIsolation("metricsSink.recordHandoff", ex);
        }
    }

    private void recordListener(ListenerEvent event) {
        if (event == null) {
            return;
        }
        String eventType = safeEventType(event.eventType());
        long nanos = Math.max(0L, event.durationNanos());
        try {
            increment(listenerCounts, new ListenerCounterKey(eventType, event.outcome()));
            synchronized (listenerStatsLock) {
                listenerCount++;
                listenerTotalNanos += nanos;
                if (nanos < listenerMinNanos) {
                    listenerMinNanos = nanos;
                }
                if (nanos > listenerMaxNanos) {
                    listenerMaxNanos = nanos;
                }
            }
        } catch (RuntimeException ex) {
            warnIsolation("recordListener", ex);
        }
        try {
            metricsSink.recordListener(eventType, event.outcome(), nanos);
        } catch (RuntimeException ex) {
            warnIsolation("metricsSink.recordListener", ex);
        }
    }

    private void recordWriteback(WritebackEvent event) {
        if (event == null) {
            return;
        }
        String eventType = safeEventType(event.eventType());
        try {
            increment(writebackCounts, new WritebackCounterKey(eventType, event.operation(), event.outcome()));
        } catch (RuntimeException ex) {
            warnIsolation("recordWriteback", ex);
        }
        try {
            metricsSink.recordWriteback(eventType, event.operation(), event.outcome());
        } catch (RuntimeException ex) {
            warnIsolation("metricsSink.recordWriteback", ex);
        }
    }

    private void recordTaskSuccess(TaskSuccessEvent event) {
        if (event == null) {
            return;
        }
        String eventType = safeEventType(event.eventType());
        Long millis = event.scheduledToFinishedMillis();
        try {
            increment(successCounts, eventType);
            if (millis != null) {
                synchronized (successLatencyLock) {
                    successLatencyCount++;
                    successLatencyTotalMillis += millis;
                    if (millis < successLatencyMinMillis) {
                        successLatencyMinMillis = millis;
                    }
                    if (millis > successLatencyMaxMillis) {
                        successLatencyMaxMillis = millis;
                    }
                }
                successLatencyByEventType
                        .computeIfAbsent(eventType, ignored -> new LatencyAccumulator())
                        .record(millis);
            }
        } catch (RuntimeException ex) {
            warnIsolation("recordTaskSuccess", ex);
        }
        try {
            metricsSink.recordTaskSuccess(eventType, millis);
        } catch (RuntimeException ex) {
            warnIsolation("metricsSink.recordTaskSuccess", ex);
        }
    }

    private void recordTerminalFailure(TerminalFailureEvent event) {
        if (event == null) {
            return;
        }
        String eventType = safeEventType(event.eventType());
        try {
            increment(terminalFailureCounts,
                    new TerminalFailureCounterKey(eventType, event.category(), event.subReason()));
        } catch (RuntimeException ex) {
            warnIsolation("recordTerminalFailure.counter", ex);
        }
        try {
            String line = formatTerminalFailureLog(event);
            terminalFailureLogSink.accept(line);
        } catch (RuntimeException ex) {
            // 日志出口故障绝不向外抛出，不得影响任务终态或槽位释放
            warnIsolation("recordTerminalFailure.log", ex);
        }
        try {
            metricsSink.recordTerminalFailure(eventType, event.category(), event.subReason());
        } catch (RuntimeException ex) {
            warnIsolation("metricsSink.recordTerminalFailure", ex);
        }
    }

    /**
     * 构造单行脱敏结构化最终失败日志（严禁输出原始异常消息、堆栈、payload、businessKey、remark）。
     */
    static String formatTerminalFailureLog(TerminalFailureEvent event) {
        return "event=deferx.task.terminal_failed"
                + " taskId=" + sanitizeToken(event.taskId())
                + " eventType=" + sanitizeToken(safeEventType(event.eventType()))
                + " attempts=" + event.attempts()
                + " maxAttempts=" + event.maxAttempts()
                + " category=" + sanitizeToken(event.category())
                + " subReason=" + sanitizeToken(event.subReason())
                + " lastError=" + sanitizeToken(event.lastError())
                + " finishedAt=" + sanitizeToken(event.finishedAt());
    }

    public Snapshot snapshot() {
        DurationStats listenerStats;
        synchronized (listenerStatsLock) {
            listenerStats = listenerCount == 0L
                    ? DurationStats.EMPTY
                    : new DurationStats(listenerCount, listenerTotalNanos, listenerMinNanos, listenerMaxNanos);
        }
        LatencyStats latencyStats;
        synchronized (successLatencyLock) {
            latencyStats = successLatencyCount == 0L
                    ? LatencyStats.EMPTY
                    : new LatencyStats(
                            successLatencyCount,
                            successLatencyTotalMillis,
                            successLatencyMinMillis,
                            successLatencyMaxMillis);
        }
        Map<String, LatencyStats> latencyByEventType = new HashMap<>(successLatencyByEventType.size());
        successLatencyByEventType.forEach((eventType, acc) -> latencyByEventType.put(eventType, acc.snapshot()));
        return new Snapshot(
                copyCounts(discoveryCounts),
                copyCounts(claimCounts),
                copyCounts(handoffCounts),
                copyCounts(listenerCounts),
                listenerStats,
                copyCounts(writebackCounts),
                copyCounts(successCounts),
                latencyStats,
                copyCounts(terminalFailureCounts),
                Map.copyOf(latencyByEventType));
    }

    private static final class LatencyAccumulator {
        private long count;
        private long totalMillis;
        private long minMillis = Long.MAX_VALUE;
        private long maxMillis = Long.MIN_VALUE;

        synchronized void record(long millis) {
            count++;
            totalMillis += millis;
            if (millis < minMillis) {
                minMillis = millis;
            }
            if (millis > maxMillis) {
                maxMillis = millis;
            }
        }

        synchronized LatencyStats snapshot() {
            return count == 0L ? LatencyStats.EMPTY : new LatencyStats(count, totalMillis, minMillis, maxMillis);
        }
    }

    private static <K> void increment(ConcurrentMap<K, LongAdder> map, K key) {
        map.computeIfAbsent(key, ignored -> new LongAdder()).increment();
    }

    private static <K> Map<K, Long> copyCounts(ConcurrentMap<K, LongAdder> source) {
        Map<K, Long> copy = new HashMap<>(source.size());
        source.forEach((k, v) -> copy.put(k, v.sum()));
        return Map.copyOf(copy);
    }

    static String safeEventType(String eventType) {
        return eventType == null || eventType.isBlank() ? "UNKNOWN" : eventType;
    }

    private static String sanitizeToken(Object value) {
        if (value == null) {
            return "null";
        }
        String raw = value.toString();
        StringBuilder sb = new StringBuilder(raw.length());
        for (int i = 0; i < raw.length(); ) {
            int cp = raw.codePointAt(i);
            i += Character.charCount(cp);
            // 统一将控制字符、Unicode 行/段分隔符、空白字符及 '=' 替换为 '_'，防止日志换行或伪造键值字段注入
            if (Character.isISOControl(cp)
                    || cp == 0x0085
                    || cp == 0x2028
                    || cp == 0x2029
                    || Character.isWhitespace(cp)
                    || cp == '=') {
                sb.append('_');
            } else {
                sb.appendCodePoint(cp);
            }
        }
        return sb.toString();
    }

    private static void warnIsolation(String stage, RuntimeException ex) {
        try {
            log.warn("DeferX 运行观测出口异常（已隔离）: stage=" + stage, ex);
        } catch (RuntimeException ignored) {
            // 极端情况下日志后端自身故障也不得反噬 Worker 线程
        }
    }
}
