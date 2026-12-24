package io.github.codingox.deferx.internal.worker;

import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.ClaimStageEvent;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.DbOperation;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.DbOutcomeKind;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.DiscoverySource;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.HandoffEvent;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.HandoffOutcome;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.ListenerEvent;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.ListenerOutcome;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.TaskSuccessEvent;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.TerminalFailureCategory;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.TerminalFailureEvent;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.TerminalFailureSubReason;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.WritebackEvent;
import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;

import java.util.HashMap;
import java.util.Map;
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

    public record Snapshot(
            Map<DiscoverySource, Long> discoveryCounts,
            Map<ClaimCounterKey, Long> claimCounts,
            Map<HandoffCounterKey, Long> handoffCounts,
            Map<ListenerCounterKey, Long> listenerCounts,
            DurationStats listenerDurationStats,
            Map<WritebackCounterKey, Long> writebackCounts,
            Map<String, Long> successCounts,
            LatencyStats scheduledToFinishedStats,
            Map<TerminalFailureCounterKey, Long> terminalFailureCounts) {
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

    private volatile Consumer<String> terminalFailureLogSink = log::error;

    void setTerminalFailureLogSink(Consumer<String> sink) {
        this.terminalFailureLogSink = sink != null ? sink : log::error;
    }

    void recordDiscovery(DiscoverySource source) {
        try {
            DiscoverySource normalized = source != null ? source : DiscoverySource.UNKNOWN;
            increment(discoveryCounts, normalized);
        } catch (RuntimeException ex) {
            warnIsolation("recordDiscovery", ex);
        }
    }

    void recordClaim(ClaimStageEvent event) {
        if (event == null) {
            return;
        }
        try {
            String eventType = safeEventType(event.eventType());
            DiscoverySource source = event.discoverySource() != null
                    ? event.discoverySource() : DiscoverySource.UNKNOWN;
            increment(claimCounts, new ClaimCounterKey(eventType, source, event.outcome()));
        } catch (RuntimeException ex) {
            warnIsolation("recordClaim", ex);
        }
    }

    void recordHandoff(HandoffEvent event) {
        if (event == null) {
            return;
        }
        try {
            String eventType = safeEventType(event.eventType());
            increment(handoffCounts, new HandoffCounterKey(eventType, event.outcome()));
        } catch (RuntimeException ex) {
            warnIsolation("recordHandoff", ex);
        }
    }

    void recordListener(ListenerEvent event) {
        if (event == null) {
            return;
        }
        try {
            String eventType = safeEventType(event.eventType());
            increment(listenerCounts, new ListenerCounterKey(eventType, event.outcome()));
            long nanos = Math.max(0L, event.durationNanos());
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
    }

    void recordWriteback(WritebackEvent event) {
        if (event == null) {
            return;
        }
        try {
            String eventType = safeEventType(event.eventType());
            increment(writebackCounts, new WritebackCounterKey(eventType, event.operation(), event.outcome()));
        } catch (RuntimeException ex) {
            warnIsolation("recordWriteback", ex);
        }
    }

    void recordTaskSuccess(TaskSuccessEvent event) {
        if (event == null) {
            return;
        }
        try {
            String eventType = safeEventType(event.eventType());
            increment(successCounts, eventType);
            Long millis = event.scheduledToFinishedMillis();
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
            }
        } catch (RuntimeException ex) {
            warnIsolation("recordTaskSuccess", ex);
        }
    }

    void recordTerminalFailure(TerminalFailureEvent event) {
        if (event == null) {
            return;
        }
        try {
            String eventType = safeEventType(event.eventType());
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
                + " lastError=" + sanitizeToken(event.sanitizedLastError())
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
        return new Snapshot(
                copyCounts(discoveryCounts),
                copyCounts(claimCounts),
                copyCounts(handoffCounts),
                copyCounts(listenerCounts),
                listenerStats,
                copyCounts(writebackCounts),
                copyCounts(successCounts),
                latencyStats,
                copyCounts(terminalFailureCounts));
    }

    private static <K> void increment(ConcurrentMap<K, LongAdder> map, K key) {
        map.computeIfAbsent(key, ignored -> new LongAdder()).increment();
    }

    private static <K> Map<K, Long> copyCounts(ConcurrentMap<K, LongAdder> source) {
        Map<K, Long> copy = new HashMap<>(source.size());
        source.forEach((k, v) -> copy.put(k, v.sum()));
        return Map.copyOf(copy);
    }

    private static String safeEventType(String eventType) {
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
