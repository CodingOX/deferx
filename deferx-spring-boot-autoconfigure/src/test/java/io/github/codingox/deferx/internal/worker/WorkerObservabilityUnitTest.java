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
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link WorkerObservability} 统一分发器纯内存行为单测：
 * 无反射直测低基数聚合、脱敏结构化日志、{@link WorkerObservability.MetricsSink}、
 * {@link WorkerDiagnosticObserver} 与 {@link DeferXTerminalFailureNotifier} 五路分发及全通道异常隔离。
 *
 * @author CodingOX
 * @since 2026-12-28
 */
class WorkerObservabilityUnitTest {

    @Test
    void shouldSplitSuccessLatencyByEventTypeKeepGlobalStatsAndIsolateSinkAndObserverFailures() {
        WorkerObservability obs = new WorkerObservability();
        obs.setMetricsSink(new WorkerObservability.MetricsSink() {
            @Override
            public void recordTaskSuccess(String eventType, Long scheduledToFinishedMillis) {
                throw new RuntimeException("metrics boom");
            }

            @Override
            public void recordTerminalFailure(
                    String eventType,
                    TerminalFailureCategory category,
                    TerminalFailureSubReason subReason) {
                throw new RuntimeException("terminal metrics boom");
            }
        });
        obs.setDiagnosticObserver(new WorkerDiagnosticObserver() {
            @Override
            public void onTaskSuccess(TaskSuccessEvent event) {
                throw new RuntimeException("observer success boom");
            }

            @Override
            public void onTerminalFailure(TerminalFailureEvent event) {
                throw new RuntimeException("observer terminal boom");
            }
        });

        Instant now = Instant.parse("2026-12-28T07:00:00Z");
        obs.emitTaskSuccess(new TaskSuccessEvent(
                UUID.randomUUID(), UUID.randomUUID(), "ALPHA", 1, now.minusMillis(100), now, 100L));
        obs.emitTaskSuccess(new TaskSuccessEvent(
                UUID.randomUUID(), UUID.randomUUID(), "ALPHA", 1, now.minusMillis(300), now, 300L));
        obs.emitTaskSuccess(new TaskSuccessEvent(
                UUID.randomUUID(), UUID.randomUUID(), "BETA", 1, now.minusMillis(50), now, 50L));

        WorkerObservability.Snapshot snap = obs.snapshot();
        assertThat(snap.scheduledToFinishedStats()).isEqualTo(
                new WorkerObservability.LatencyStats(3L, 450L, 50L, 300L));
        assertThat(snap.scheduledToFinishedStatsByEventType().get("ALPHA")).isEqualTo(
                new WorkerObservability.LatencyStats(2L, 400L, 100L, 300L));
        assertThat(snap.scheduledToFinishedStatsByEventType().get("BETA")).isEqualTo(
                new WorkerObservability.LatencyStats(1L, 50L, 50L, 50L));

        obs.emitTerminalFailure(new TerminalFailureEvent(
                UUID.randomUUID(), UUID.randomUUID(), "ALPHA", 2, 2,
                TerminalFailureCategory.NON_RETRYABLE,
                TerminalFailureSubReason.LISTENER,
                "LISTENER:Boom", now));

        assertThat(obs.snapshot().terminalFailureCounts().get(
                new WorkerObservability.TerminalFailureCounterKey(
                        "ALPHA",
                        TerminalFailureCategory.NON_RETRYABLE,
                        TerminalFailureSubReason.LISTENER)))
                .isEqualTo(1L);
    }

    @Test
    void shouldDispatchAllStageAndDiagnosticHooksAndIsolateObserverExceptions() {
        WorkerObservability obs = new WorkerObservability();
        List<String> sinkCalls = new ArrayList<>();
        obs.setMetricsSink(new WorkerObservability.MetricsSink() {
            @Override
            public void recordDiscovery(DiscoverySource source) {
                sinkCalls.add("discovery:" + source);
            }

            @Override
            public void recordClaim(String eventType, DiscoverySource source, DbOutcomeKind outcome) {
                sinkCalls.add("claim:" + eventType + ":" + source + ":" + outcome);
            }

            @Override
            public void recordHandoff(String eventType, HandoffOutcome outcome) {
                sinkCalls.add("handoff:" + eventType + ":" + outcome);
            }

            @Override
            public void recordListener(String eventType, ListenerOutcome outcome, long durationNanos) {
                sinkCalls.add("listener:" + eventType + ":" + outcome + ":" + durationNanos);
            }

            @Override
            public void recordWriteback(String eventType, DbOperation operation, DbOutcomeKind outcome) {
                sinkCalls.add("writeback:" + eventType + ":" + operation + ":" + outcome);
            }
        });

        AtomicInteger observerInvocations = new AtomicInteger();
        obs.setDiagnosticObserver(new WorkerDiagnosticObserver() {
            @Override
            public void onBeforeDiscover(String source, int reserved) {
                observerInvocations.incrementAndGet();
                throw new RuntimeException("boom");
            }

            @Override
            public void onDiscovery(DiscoveryEvent event) {
                observerInvocations.incrementAndGet();
                throw new RuntimeException("boom");
            }

            @Override
            public void onDbCall(DbCallEvent event) {
                observerInvocations.incrementAndGet();
                throw new RuntimeException("boom");
            }

            @Override
            public void onBeforeHandoff(UUID taskId, UUID claimToken, String eventType) {
                observerInvocations.incrementAndGet();
                throw new RuntimeException("boom");
            }

            @Override
            public void onClaimStage(ClaimStageEvent event) {
                observerInvocations.incrementAndGet();
                throw new RuntimeException("boom");
            }

            @Override
            public void onHandoff(HandoffEvent event) {
                observerInvocations.incrementAndGet();
                throw new RuntimeException("boom");
            }

            @Override
            public void onListener(ListenerEvent event) {
                observerInvocations.incrementAndGet();
                throw new RuntimeException("boom");
            }

            @Override
            public void onWriteback(WritebackEvent event) {
                observerInvocations.incrementAndGet();
                throw new RuntimeException("boom");
            }

            @Override
            public void onIdleWaitEntered(long waitMillis, int availableSlots) {
                observerInvocations.incrementAndGet();
                throw new RuntimeException("boom");
            }

            @Override
            public void onIdleWaitExited(String wakeReason, long elapsedNanos) {
                observerInvocations.incrementAndGet();
                throw new RuntimeException("boom");
            }
        });

        UUID taskId = UUID.randomUUID();
        UUID token = UUID.randomUUID();
        obs.notifyBeforeDiscover("db", 2);
        obs.emitDiscovery(new DiscoveryEvent("db", 2, 2, 2, 1, List.of(taskId), DiscoverySource.DB, 100L));
        obs.notifyDbCall(new DbCallEvent(
                DbOperation.CLAIM, taskId, token, DbOutcomeKind.COMMITTED, true, 50L, null, null, null, null));
        obs.emitClaimStage(new ClaimStageEvent(
                taskId, token, "ORDER_CLOSE", DiscoverySource.DB, 100L, 20L,
                DbOutcomeKind.COMMITTED, 50L, null, null, null, null));
        obs.notifyBeforeHandoff(taskId, token, "ORDER_CLOSE");
        obs.emitHandoff(new HandoffEvent(
                taskId, token, "ORDER_CLOSE", DiscoverySource.DB, HandoffOutcome.ENTERED, 30L));
        obs.emitListener(new ListenerEvent(
                taskId, token, "ORDER_CLOSE", 1, 3, ListenerOutcome.SUCCESS, 40L));
        obs.emitWriteback(new WritebackEvent(
                taskId, token, "ORDER_CLOSE", DbOperation.COMPLETE_SUCCESS, 1, DbOutcomeKind.COMMITTED, 10L, null));
        obs.notifyIdleWaitEntered(100L, 2);
        obs.notifyIdleWaitExited("TIMEOUT", 100_000_000L);

        assertThat(observerInvocations.get()).isEqualTo(10);
        assertThat(sinkCalls).containsExactly(
                "discovery:DB",
                "claim:ORDER_CLOSE:DB:COMMITTED",
                "handoff:ORDER_CLOSE:ENTERED",
                "listener:ORDER_CLOSE:SUCCESS:40",
                "writeback:ORDER_CLOSE:COMPLETE_SUCCESS:COMMITTED");
        WorkerObservability.Snapshot snap = obs.snapshot();
        assertThat(snap.discoveryCounts().get(DiscoverySource.DB)).isEqualTo(1L);
        assertThat(snap.listenerDurationStats()).isEqualTo(new WorkerObservability.DurationStats(1L, 40L, 40L, 40L));
    }

    @Test
    void shouldDispatchTerminalFailureToLogMetricsObserverAndNotifiersInOrderWithFullIsolation() {
        WorkerObservability obs = new WorkerObservability();
        List<String> logs = new CopyOnWriteArrayList<>();
        obs.setTerminalFailureLogSink(line -> {
            logs.add(line);
            throw new RuntimeException("log sink boom");
        });

        List<String> sinkRecords = new CopyOnWriteArrayList<>();
        obs.setMetricsSink(new WorkerObservability.MetricsSink() {
            @Override
            public void recordTerminalFailure(
                    String eventType,
                    TerminalFailureCategory category,
                    TerminalFailureSubReason subReason) {
                sinkRecords.add(eventType + ":" + category + ":" + subReason);
            }
        });

        List<String> order = new CopyOnWriteArrayList<>();
        AtomicReference<Thread> callerThread = new AtomicReference<>();
        AtomicReference<DeferXTerminalFailureEvent> captured = new AtomicReference<>();

        DeferXTerminalFailureNotifier firstThrows = event -> {
            order.add("first");
            throw new RuntimeException("notifier 1 secret=TOP_SECRET");
        };
        DeferXTerminalFailureNotifier secondReceives = event -> {
            order.add("second");
            callerThread.set(Thread.currentThread());
            captured.set(event);
        };
        // 包含 null 元素与顺序多监听器（使用可变 List 传入以验证防御性拷贝与 null 过滤）
        List<DeferXTerminalFailureNotifier> rawList = new ArrayList<>();
        rawList.add(firstThrows);
        rawList.add(null);
        rawList.add(secondReceives);
        obs.setTerminalFailureNotifiers(rawList);

        UUID taskId = UUID.randomUUID();
        UUID claimToken = UUID.randomUUID();
        Instant finishedAt = Instant.parse("2026-12-28T07:05:00Z");

        obs.emitTerminalFailure(new TerminalFailureEvent(
                taskId,
                claimToken,
                "ORDER_CLOSE",
                5,
                5,
                TerminalFailureCategory.LEASE_EXPIRED_EXHAUSTED,
                TerminalFailureSubReason.LEASE_EXPIRED,
                "LEASE:expired",
                finishedAt));

        assertThat(order).containsExactly("first", "second");
        assertThat(callerThread.get()).isSameAs(Thread.currentThread());
        assertThat(captured.get()).isEqualTo(new DeferXTerminalFailureEvent(
                taskId,
                "ORDER_CLOSE",
                5,
                5,
                TerminalFailureCategory.LEASE_EXPIRED_EXHAUSTED,
                TerminalFailureSubReason.LEASE_EXPIRED,
                "LEASE:expired",
                finishedAt));
        assertThat(sinkRecords).containsExactly("ORDER_CLOSE:LEASE_EXPIRED_EXHAUSTED:LEASE_EXPIRED");
        assertThat(logs).singleElement().satisfies(line -> {
            assertThat(line).contains("event=deferx.task.terminal_failed", "taskId=" + taskId, "eventType=ORDER_CLOSE");
            assertThat(line).doesNotContain(claimToken.toString());
        });

        // 空白 eventType 归一为 UNKNOWN，lastError 可为 null
        captured.set(null);
        obs.emitTerminalFailure(new TerminalFailureEvent(
                taskId,
                claimToken,
                "   ",
                1,
                1,
                TerminalFailureCategory.NON_RETRYABLE,
                TerminalFailureSubReason.LISTENER,
                null,
                finishedAt));
        assertThat(captured.get()).isNotNull();
        assertThat(captured.get().eventType()).isEqualTo("UNKNOWN");
        assertThat(captured.get().lastError()).isNull();

        // 缺少必需字段（如 finishedAt == null）时安全跳过公开通知，不抛异常
        captured.set(null);
        obs.emitTerminalFailure(new TerminalFailureEvent(
                taskId,
                claimToken,
                "ORDER_CLOSE",
                1,
                1,
                TerminalFailureCategory.NON_RETRYABLE,
                TerminalFailureSubReason.LISTENER,
                "LISTENER:Boom",
                null));
        assertThat(captured.get()).isNull();
    }
}
