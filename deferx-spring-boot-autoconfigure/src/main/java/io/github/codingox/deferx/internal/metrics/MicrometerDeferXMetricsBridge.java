package io.github.codingox.deferx.internal.metrics;

import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.DbOperation;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.DbOutcomeKind;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.DiscoverySource;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.HandoffOutcome;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.ListenerOutcome;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.TerminalFailureCategory;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.TerminalFailureSubReason;
import io.github.codingox.deferx.internal.worker.WorkerObservability;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;

import java.util.Objects;
import java.util.concurrent.TimeUnit;

/**
 * 可选 Micrometer 指标桥接实现（ADR-0019）。
 *
 * <p>独立于 {@code internal.worker} 包，确保类路径缺少 {@code micrometer-core} 时 JVM 不会解析
 * {@link MeterRegistry}。所有指标仅使用低基数稳定标签，严禁携带 taskId、businessKey、
 * claimToken、异常原文、payload 或 remark。</p>
 *
 * @author CodingOX
 * @since 2026-12-25
 */
public final class MicrometerDeferXMetricsBridge implements WorkerObservability.MetricsSink {

    private static final String UNKNOWN = "UNKNOWN";

    private final MeterRegistry registry;

    public MicrometerDeferXMetricsBridge(MeterRegistry registry) {
        this.registry = Objects.requireNonNull(registry, "MeterRegistry 不能为空");
    }

    @Override
    public void recordDiscovery(DiscoverySource source) {
        Counter.builder("deferx.worker.discovery")
                .tag("source", enumName(source))
                .register(registry)
                .increment();
    }

    @Override
    public void recordClaim(String eventType, DiscoverySource source, DbOutcomeKind outcome) {
        Counter.builder("deferx.worker.claim")
                .tag("event_type", safeEventType(eventType))
                .tag("source", enumName(source))
                .tag("outcome", enumName(outcome))
                .register(registry)
                .increment();
    }

    @Override
    public void recordHandoff(String eventType, HandoffOutcome outcome) {
        Counter.builder("deferx.worker.handoff")
                .tag("event_type", safeEventType(eventType))
                .tag("outcome", enumName(outcome))
                .register(registry)
                .increment();
    }

    @Override
    public void recordListener(String eventType, ListenerOutcome outcome, long durationNanos) {
        Timer.builder("deferx.worker.listener")
                .tag("event_type", safeEventType(eventType))
                .tag("outcome", enumName(outcome))
                .register(registry)
                .record(Math.max(0L, durationNanos), TimeUnit.NANOSECONDS);
    }

    @Override
    public void recordWriteback(String eventType, DbOperation operation, DbOutcomeKind outcome) {
        Counter.builder("deferx.worker.writeback")
                .tag("event_type", safeEventType(eventType))
                .tag("operation", enumName(operation))
                .tag("outcome", enumName(outcome))
                .register(registry)
                .increment();
    }

    @Override
    public void recordTaskSuccess(String eventType, Long scheduledToFinishedMillis) {
        String normalizedType = safeEventType(eventType);
        Counter.builder("deferx.task.success")
                .tag("event_type", normalizedType)
                .register(registry)
                .increment();
        if (scheduledToFinishedMillis != null) {
            // Micrometer Timer 会忽略负耗时导致 count 与成功计数不一致；
            // 极端 DB 时钟回拨出现负值时截断为 0ms 以保持计数口径一致。
            Timer.builder("deferx.task.scheduled_to_finished")
                    .tag("event_type", normalizedType)
                    .register(registry)
                    .record(Math.max(0L, scheduledToFinishedMillis), TimeUnit.MILLISECONDS);
        }
    }

    @Override
    public void recordTerminalFailure(
            String eventType,
            TerminalFailureCategory category,
            TerminalFailureSubReason subReason) {
        Counter.builder("deferx.task.terminal_failed")
                .tag("event_type", safeEventType(eventType))
                .tag("category", enumName(category))
                .tag("sub_reason", enumName(subReason))
                .register(registry)
                .increment();
    }

    private static String safeEventType(String eventType) {
        return eventType == null || eventType.isBlank() ? UNKNOWN : eventType;
    }

    private static String enumName(Enum<?> value) {
        return value == null ? UNKNOWN : value.name();
    }
}
