package io.github.codingox.deferx.internal.worker;

import io.github.codingox.deferx.TerminalFailureCategory;
import io.github.codingox.deferx.TerminalFailureSubReason;
import io.github.codingox.deferx.autoconfigure.DeferXProperties;
import io.github.codingox.deferx.internal.event.DeferXEventCodec;
import io.github.codingox.deferx.internal.event.DeferXEventMetadata;
import io.github.codingox.deferx.internal.event.DeferXEventRegistry;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.DbOperation;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.TerminalFailureEvent;
import io.github.codingox.deferx.internal.worker.WorkerLeaseStore.ClaimedRow;
import io.github.codingox.deferx.internal.worker.WorkerLeaseStore.RecoveryDecision;
import io.github.codingox.deferx.internal.worker.WorkerLeaseStore.RecoveryWrite;
import io.github.codingox.deferx.internal.worker.WorkerLeaseStore.TerminalFailureWrite;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Method;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 工单 #14 切片 2 L1 单元测试：验证三类最终失败子原因（DECODE / ROUTE_MISSING / LEASE_EXPIRED）、
 * 脱敏单行日志、日志与观察者异常隔离。
 *
 * @author CodingOX
 * @since 2026-12-24
 */
class DeferXWorkerTerminalFailureDiagnosticsUnitTest {

    @Test
    void shouldEmitDecodeAndRouteMissingTerminalSubReasonsWithSanitizedLogsAndIsolateSinkErrors() throws Exception {
        // 1. ROUTE_MISSING + 额度耗尽 (attempts == maxAttempts == 1)
        UUID routeTaskId = UUID.randomUUID();
        AtomicBoolean routeClaimed = new AtomicBoolean(false);
        CountDownLatch routeTerminalEmitted = new CountDownLatch(1);
        List<TerminalFailureEvent> events = new CopyOnWriteArrayList<>();
        List<String> logs = new CopyOnWriteArrayList<>();

        FakeWorkerLeaseStore routeStore = new FakeWorkerLeaseStore()
                .onListDueIds(limit -> routeClaimed.get() ? List.of() : List.of(routeTaskId))
                .onClaim((id, token, lease, max) -> {
                    if (!routeClaimed.compareAndSet(false, true)) {
                        return FakeWorkerLeaseStore.refused(DbOperation.CLAIM, id, token, "NO_ROUTE_EVENT", "claimed");
                    }
                    return FakeWorkerLeaseStore.committed(DbOperation.CLAIM, id, token,
                            new ClaimedRow(id, token, "NO_ROUTE_EVENT", "{\"s\":\"SECRET_PAYLOAD\"}",
                                    "BIZ_KEY_SECRET", 1, 1),
                            "NO_ROUTE_EVENT");
                })
                .onMarkTerminalFailed((id, token, lastError) -> FakeWorkerLeaseStore.committed(
                        DbOperation.COMPLETE_TERMINAL_FAILED, id, token,
                        new TerminalFailureWrite(Instant.parse("2026-12-24T00:00:00Z")), "NO_ROUTE_EVENT"));

        DeferXWorker worker = newWorker(routeStore, new DeferXEventRegistry());
        worker.setTerminalFailureLogSink(logs::add);
        worker.setDiagnosticObserver(new WorkerDiagnostics.WorkerDiagnosticObserver() {
            @Override
            public void onTerminalFailure(TerminalFailureEvent event) {
                events.add(event);
                routeTerminalEmitted.countDown();
            }
        });

        worker.start();
        try {
            assertThat(routeTerminalEmitted.await(5, TimeUnit.SECONDS)).isTrue();
        } finally {
            worker.stop();
        }

        assertThat(events).singleElement().satisfies(e -> {
            assertThat(e.category()).isEqualTo(TerminalFailureCategory.ATTEMPTS_EXHAUSTED);
            assertThat(e.subReason()).isEqualTo(TerminalFailureSubReason.ROUTE_MISSING);
            assertThat(e.lastError()).isEqualTo("ROUTE:missing");
        });
        assertThat(logs).singleElement().satisfies(line -> {
            assertThat(line).contains("event=deferx.task.terminal_failed")
                    .contains("category=ATTEMPTS_EXHAUSTED")
                    .contains("subReason=ROUTE_MISSING")
                    .contains("lastError=ROUTE:missing")
                    .doesNotContain("\n").doesNotContain("\r").doesNotContain("\u0000")
                    .doesNotContain("SECRET_PAYLOAD")
                    .doesNotContain("BIZ_KEY_SECRET");
        });
        assertThat(worker.observabilitySnapshot().terminalFailureCounts().get(
                new WorkerObservability.TerminalFailureCounterKey(
                        "NO_ROUTE_EVENT",
                        TerminalFailureCategory.ATTEMPTS_EXHAUSTED,
                        TerminalFailureSubReason.ROUTE_MISSING)))
                .isEqualTo(1L);

        // 2. DECODE + 额度耗尽 + 观察者与日志出口同时抛异常（绝不传播）
        UUID decodeTaskId = UUID.randomUUID();
        AtomicBoolean decodeClaimed = new AtomicBoolean(false);
        CountDownLatch decodeTerminalEmitted = new CountDownLatch(1);
        DeferXEventRegistry registry = new DeferXEventRegistry();
        Method handler = SampleListener.class.getDeclaredMethod("onEvent", SampleEvent.class);
        registry.register(new DeferXEventMetadata(
                "SAMPLE_DECODE_FAIL",
                SampleEvent.class,
                null,
                new SampleListener(),
                "sampleListener",
                handler,
                false,
                2,
                Duration.ofSeconds(1),
                Duration.ofSeconds(5)));

        FakeWorkerLeaseStore decodeStore = new FakeWorkerLeaseStore()
                .onListDueIds(limit -> decodeClaimed.get() ? List.of() : List.of(decodeTaskId))
                .onClaim((id, token, lease, max) -> {
                    if (!decodeClaimed.compareAndSet(false, true)) {
                        return FakeWorkerLeaseStore.refused(
                                DbOperation.CLAIM, id, token, "SAMPLE_DECODE_FAIL", "claimed");
                    }
                    return FakeWorkerLeaseStore.committed(DbOperation.CLAIM, id, token,
                            new ClaimedRow(id, token, "SAMPLE_DECODE_FAIL", "{RAW_EX_MSG_SECRET", null, 2, 2),
                            "SAMPLE_DECODE_FAIL");
                })
                .onMarkTerminalFailed((id, token, lastError) -> FakeWorkerLeaseStore.committed(
                        DbOperation.COMPLETE_TERMINAL_FAILED, id, token,
                        new TerminalFailureWrite(Instant.parse("2026-12-24T00:00:00Z")), "SAMPLE_DECODE_FAIL"));

        DeferXWorker decodeWorker = newWorker(decodeStore, registry);
        List<TerminalFailureEvent> decodeEvents = new CopyOnWriteArrayList<>();
        decodeWorker.setTerminalFailureLogSink(line -> {
            throw new RuntimeException("sink boom");
        });
        decodeWorker.setDiagnosticObserver(new WorkerDiagnostics.WorkerDiagnosticObserver() {
            @Override
            public void onTerminalFailure(TerminalFailureEvent event) {
                decodeEvents.add(event);
                decodeTerminalEmitted.countDown();
                throw new RuntimeException("observer boom");
            }
        });

        decodeWorker.start();
        try {
            assertThat(decodeTerminalEmitted.await(5, TimeUnit.SECONDS)).isTrue();
        } finally {
            decodeWorker.stop();
        }

        assertThat(decodeEvents).singleElement().satisfies(e -> {
            assertThat(e.category()).isEqualTo(TerminalFailureCategory.ATTEMPTS_EXHAUSTED);
            assertThat(e.subReason()).isEqualTo(TerminalFailureSubReason.DECODE);
            assertThat(e.lastError()).startsWith("DECODE:").doesNotContain("RAW_EX_MSG_SECRET");
        });
        assertThat(decodeWorker.observabilitySnapshot().terminalFailureCounts().get(
                new WorkerObservability.TerminalFailureCounterKey(
                        "SAMPLE_DECODE_FAIL",
                        TerminalFailureCategory.ATTEMPTS_EXHAUSTED,
                        TerminalFailureSubReason.DECODE)))
                .isEqualTo(1L);
    }

    @Test
    void shouldSanitizeControlCharsInTerminalFailureLog() {
        TerminalFailureEvent evt = new TerminalFailureEvent(
                UUID.randomUUID(), UUID.randomUUID(),
                "ORDER_X\r\ncategory=NON_RETRYABLE\u0000\u001B\u2028\u2029\u0085 END", 1, 1,
                TerminalFailureCategory.NON_RETRYABLE, TerminalFailureSubReason.LISTENER,
                "LISTENER:Boom\nkey=val\t\u001Bline2", Instant.parse("2026-12-24T00:00:00Z"));
        String line = WorkerObservability.formatTerminalFailureLog(evt);
        assertThat(line)
                .doesNotContain("\r").doesNotContain("\n").doesNotContain("\u0000")
                .doesNotContain("\u001B").doesNotContain("\u2028").doesNotContain("\u2029").doesNotContain("\u0085")
                .doesNotContain("eventType=ORDER_X\r\n")
                .contains("event=deferx.task.terminal_failed")
                .contains("eventType=ORDER_X__category_NON_RETRYABLE______END")
                .contains("lastError=LISTENER:Boom_key_val__line2");
        // 确保整个单行日志中不会额外多出伪造的 category= 字段
        assertThat(line.split("category=")).hasSize(2);
    }

    @Test
    void shouldEmitLeaseExpiredExhaustedWithRouteMissingOnUnroutedRecovery() throws Exception {
        UUID taskId = UUID.randomUUID();
        UUID token = UUID.randomUUID();
        AtomicBoolean recovered = new AtomicBoolean(false);
        CountDownLatch terminalEmitted = new CountDownLatch(1);
        List<TerminalFailureEvent> events = new CopyOnWriteArrayList<>();
        List<String> logs = new CopyOnWriteArrayList<>();

        FakeWorkerLeaseStore store = new FakeWorkerLeaseStore()
                .onListExpiredIds(limit -> recovered.get() ? List.of() : List.of(taskId))
                .onRecoverExpired((id, policy) -> {
                    if (!recovered.compareAndSet(false, true)) {
                        return FakeWorkerLeaseStore.refused(DbOperation.RECOVER, id, null, null, "recovered");
                    }
                    // 直接调用 Worker 传入的纯内存 RecoveryPolicy 决策（无路由且 attempts==maxAttempts==3）
                    RecoveryDecision decision = policy.decide("UNROUTED_EXPIRED_EVENT", 3, 3);
                    assertThat(decision.terminalFailed()).isTrue();
                    return FakeWorkerLeaseStore.committed(DbOperation.RECOVER, id, null,
                            RecoveryWrite.failed(id, token, "UNROUTED_EXPIRED_EVENT", 3, 3,
                                    decision.lastError(), decision.terminalSubReason(),
                                    Instant.parse("2026-12-24T00:00:00Z")),
                            "UNROUTED_EXPIRED_EVENT");
                });

        DeferXWorker worker = newWorker(store, new DeferXEventRegistry());
        worker.setTerminalFailureLogSink(logs::add);
        worker.setDiagnosticObserver(new WorkerDiagnostics.WorkerDiagnosticObserver() {
            @Override
            public void onTerminalFailure(TerminalFailureEvent event) {
                events.add(event);
                terminalEmitted.countDown();
            }
        });

        worker.start();
        try {
            assertThat(terminalEmitted.await(5, TimeUnit.SECONDS)).isTrue();
        } finally {
            worker.stop();
        }

        assertThat(events).singleElement().satisfies(e -> {
            assertThat(e.category()).isEqualTo(TerminalFailureCategory.LEASE_EXPIRED_EXHAUSTED);
            assertThat(e.subReason()).isEqualTo(TerminalFailureSubReason.ROUTE_MISSING);
            assertThat(e.lastError()).isEqualTo("ROUTE:missing");
        });
        assertThat(logs).singleElement().satisfies(line -> assertThat(line)
                .contains("category=LEASE_EXPIRED_EXHAUSTED")
                .contains("subReason=ROUTE_MISSING")
                .contains("lastError=ROUTE:missing"));
    }

    record SampleEvent(String name) {
    }

    static class SampleListener {
        public void onEvent(SampleEvent event) {
        }
    }

    private static DeferXWorker newWorker(WorkerLeaseStore store, DeferXEventRegistry registry) {
        DeferXProperties props = new DeferXProperties();
        props.getWorker().setEnabled(true);
        props.getWorker().setConcurrency(1);
        props.getWorker().setScanInterval(Duration.ofMillis(30));
        props.getWorker().setRecoveryInterval(Duration.ofMillis(30));
        props.getWorker().setShutdownTimeout(Duration.ofSeconds(1));
        props.getExecution().setLeaseDuration(Duration.ofSeconds(30));
        props.getExecution().setRenewInterval(Duration.ofSeconds(10));
        props.getExecution().setMaxDuration(Duration.ofMinutes(5));
        return new DeferXWorker(store, registry, props, new DeferXEventCodec(), null);
    }
}
