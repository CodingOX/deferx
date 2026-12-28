package io.github.codingox.deferx.internal.worker;

import io.github.codingox.deferx.DeferXContext;
import io.github.codingox.deferx.DeferXListener;
import io.github.codingox.deferx.DeferXType;
import io.github.codingox.deferx.NonRetryableDeferXException;
import io.github.codingox.deferx.TerminalFailureCategory;
import io.github.codingox.deferx.TerminalFailureSubReason;
import io.github.codingox.deferx.internal.event.DeferXEventCodec;
import io.github.codingox.deferx.internal.event.DeferXEventMetadata;
import io.github.codingox.deferx.internal.event.DeferXEventRegistry;
import io.github.codingox.deferx.internal.redis.DeferXRedisIndex;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.DbOperation;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.DbOutcomeKind;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.DiscoverySource;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.HandoffEvent;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.HandoffOutcome;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.TaskSuccessEvent;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.TerminalFailureEvent;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.WorkerDiagnosticObserver;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.WritebackEvent;
import io.github.codingox.deferx.internal.worker.WorkerLeaseStore.RetryWrite;
import io.github.codingox.deferx.internal.worker.WorkerLeaseStore.SuccessWrite;
import io.github.codingox.deferx.internal.worker.WorkerLeaseStore.TerminalFailureWrite;
import io.github.codingox.deferx.internal.worker.WorkerTaskExecutor.ClaimedTask;
import io.github.codingox.deferx.internal.worker.WorkerTaskExecutor.RoundTrace;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Method;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link WorkerTaskExecutor} 确定性行为单元测试：通过注入单调时钟与退避等待器，
 * 零 {@code Thread.sleep} 验证有界同轮回写重试、预算钳位、失权早停、路由/解码失败、
 * 交接前世代/失权拦截，以及独立续租取消与队列清理。
 *
 * @author CodingOX
 * @since 2026-12-28
 */
class WorkerTaskExecutorUnitTest {

    private static final String EVENT_TYPE = "EXECUTOR_TEST_EVENT";

    @Test
    void shouldRetryWritebackUpToMaxAttemptsWithDeterministicBackoffsAndEmitSuccessOnlyOnCommit() throws Exception {
        AtomicLong fakeNanos = new AtomicLong(1_000_000_000L);
        List<Long> recordedBackoffs = new ArrayList<>();
        AtomicInteger listenerCalls = new AtomicInteger();
        AtomicInteger writebackCalls = new AtomicInteger();
        List<WritebackEvent> writebackEvents = new ArrayList<>();
        List<TaskSuccessEvent> successEvents = new ArrayList<>();

        Instant scheduledAt = Instant.parse("2026-12-28T00:00:00Z");
        Instant finishedAt = Instant.parse("2026-12-28T00:00:01.500Z");

        FakeWorkerLeaseStore store = new FakeWorkerLeaseStore()
                .onCompleteSuccess((id, token) -> {
                    int call = writebackCalls.incrementAndGet();
                    if (call == 1) {
                        return FakeWorkerLeaseStore.failed(
                                DbOperation.COMPLETE_SUCCESS, id, token,
                                DbOutcomeKind.CONNECTION_ACQUISITION_FAILED, false,
                                new IllegalStateException("pool timeout"), EVENT_TYPE);
                    }
                    if (call == 2) {
                        return FakeWorkerLeaseStore.failed(
                                DbOperation.COMPLETE_SUCCESS, id, token,
                                DbOutcomeKind.COMMIT_UNKNOWN, true,
                                new IllegalStateException("commit unknown"), EVENT_TYPE);
                    }
                    return FakeWorkerLeaseStore.committed(
                            DbOperation.COMPLETE_SUCCESS, id, token,
                            new SuccessWrite(scheduledAt, finishedAt), EVENT_TYPE);
                });

        WorkerObservability observability = new WorkerObservability();
        observability.setDiagnosticObserver(new WorkerDiagnosticObserver() {
            @Override
            public void onWriteback(WritebackEvent event) {
                writebackEvents.add(event);
            }

            @Override
            public void onTaskSuccess(TaskSuccessEvent event) {
                successEvents.add(event);
            }
        });

        WorkerTaskExecutor executor = newExecutor(
                store,
                registryFor((event, ctx) -> listenerCalls.incrementAndGet()),
                null,
                observability,
                Duration.ofSeconds(30),
                Duration.ofSeconds(10),
                () -> { },
                fakeNanos::get,
                backoffMs -> {
                    recordedBackoffs.add(backoffMs);
                    fakeNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(backoffMs));
                    return true;
                });

        ClaimedTask claimed = claimedTask(EVENT_TYPE, "{\"value\":\"ok\"}", 1, 3, fakeNanos.get());
        executor.execute(claimed, () -> false);

        assertThat(listenerCalls.get()).as("同轮回写重试绝不得重跑监听").isEqualTo(1);
        assertThat(store.successCalls()).hasSize(3);
        assertThat(recordedBackoffs).containsExactly(150L, 300L);
        assertThat(writebackEvents)
                .extracting(WritebackEvent::attemptIndex, WritebackEvent::outcome)
                .containsExactly(
                        org.assertj.core.groups.Tuple.tuple(1, DbOutcomeKind.CONNECTION_ACQUISITION_FAILED),
                        org.assertj.core.groups.Tuple.tuple(2, DbOutcomeKind.COMMIT_UNKNOWN),
                        org.assertj.core.groups.Tuple.tuple(3, DbOutcomeKind.COMMITTED));
        assertThat(successEvents).hasSize(1);
        assertThat(successEvents.get(0).scheduledToFinishedMillis()).isEqualTo(1_500L);
        assertThat(executor.inFlightCount()).isZero();
    }

    @Test
    void shouldStopWritebackRetryImmediatelyOnExplicitRefusalAndMarkOwnershipLost() throws Exception {
        AtomicLong fakeNanos = new AtomicLong(1_000_000_000L);
        List<Long> recordedBackoffs = new ArrayList<>();
        List<TaskSuccessEvent> successEvents = new ArrayList<>();

        FakeWorkerLeaseStore store = new FakeWorkerLeaseStore()
                .onCompleteSuccess((id, token) -> FakeWorkerLeaseStore.refused(
                        DbOperation.COMPLETE_SUCCESS, id, token, EVENT_TYPE, "token_mismatch"));

        WorkerObservability observability = new WorkerObservability();
        observability.setDiagnosticObserver(new WorkerDiagnosticObserver() {
            @Override
            public void onTaskSuccess(TaskSuccessEvent event) {
                successEvents.add(event);
            }
        });

        WorkerTaskExecutor executor = newExecutor(
                store,
                registryFor((event, ctx) -> { }),
                null,
                observability,
                Duration.ofSeconds(30),
                Duration.ofSeconds(10),
                () -> { },
                fakeNanos::get,
                backoffMs -> {
                    recordedBackoffs.add(backoffMs);
                    return true;
                });

        ClaimedTask claimed = claimedTask(EVENT_TYPE, "{\"value\":\"refused\"}", 1, 3, fakeNanos.get());
        executor.execute(claimed, () -> false);

        assertThat(claimed.ownershipLost().get()).isTrue();
        assertThat(store.successCalls()).hasSize(1);
        assertThat(recordedBackoffs).isEmpty();
        assertThat(successEvents).isEmpty();
    }

    @Test
    void shouldClampWritebackWindowAndStopWhenRemainingBudgetCannotFitNextBackoff() throws Exception {
        // 场景 A：leaseDuration=500ms -> 窗口下限钳位到 1000ms；第 1 次尝试耗时 900ms，剩余 100ms <= 150ms -> 立刻停止
        AtomicLong clockA = new AtomicLong(10_000_000_000L);
        List<Long> backoffsA = new ArrayList<>();
        FakeWorkerLeaseStore storeA = new FakeWorkerLeaseStore()
                .onCompleteSuccess((id, token) -> {
                    clockA.addAndGet(TimeUnit.MILLISECONDS.toNanos(900L));
                    return FakeWorkerLeaseStore.failed(
                            DbOperation.COMPLETE_SUCCESS, id, token,
                            DbOutcomeKind.DB_LOCK_OR_SQL_FAILED, false,
                            new IllegalStateException("lock timeout"), EVENT_TYPE);
                });

        WorkerTaskExecutor executorA = newExecutor(
                storeA,
                registryFor((event, ctx) -> { }),
                null,
                new WorkerObservability(),
                Duration.ofMillis(500),
                Duration.ofSeconds(10),
                () -> { },
                clockA::get,
                backoffMs -> {
                    backoffsA.add(backoffMs);
                    clockA.addAndGet(TimeUnit.MILLISECONDS.toNanos(backoffMs));
                    return true;
                });

        executorA.execute(claimedTask(EVENT_TYPE, "{\"value\":\"a\"}", 1, 3, clockA.get()), () -> false);
        assertThat(storeA.successCalls()).hasSize(1);
        assertThat(backoffsA).isEmpty();

        // 场景 B：leaseDuration=6000ms -> 窗口 3000ms；第 1 次耗时 2800ms（剩 200ms > 150ms，允许第 1 次退避），
        // 退避 150ms 后剩余 50ms，第 2 次失败后剩余 50ms <= 300ms -> 停止
        AtomicLong clockB = new AtomicLong(20_000_000_000L);
        List<Long> backoffsB = new ArrayList<>();
        AtomicInteger callsB = new AtomicInteger();
        FakeWorkerLeaseStore storeB = new FakeWorkerLeaseStore()
                .onCompleteSuccess((id, token) -> {
                    if (callsB.incrementAndGet() == 1) {
                        clockB.addAndGet(TimeUnit.MILLISECONDS.toNanos(2_800L));
                    }
                    return FakeWorkerLeaseStore.failed(
                            DbOperation.COMPLETE_SUCCESS, id, token,
                            DbOutcomeKind.DB_LOCK_OR_SQL_FAILED, false,
                            new IllegalStateException("lock timeout"), EVENT_TYPE);
                });

        WorkerTaskExecutor executorB = newExecutor(
                storeB,
                registryFor((event, ctx) -> { }),
                null,
                new WorkerObservability(),
                Duration.ofSeconds(6),
                Duration.ofSeconds(10),
                () -> { },
                clockB::get,
                backoffMs -> {
                    backoffsB.add(backoffMs);
                    clockB.addAndGet(TimeUnit.MILLISECONDS.toNanos(backoffMs));
                    return true;
                });

        executorB.execute(claimedTask(EVENT_TYPE, "{\"value\":\"b\"}", 1, 3, clockB.get()), () -> false);
        assertThat(storeB.successCalls()).hasSize(2);
        assertThat(backoffsB).containsExactly(150L);
    }

    @Test
    void shouldStopWritebackRetryWhenOwnershipLostDuringBackoffOrWaitInterrupted() throws Exception {
        // 场景 A：退避等待期间续租线程置位 ownershipLost=true，醒来后不得再发起下一次回写
        AtomicLong clockA = new AtomicLong(1_000_000_000L);
        FakeWorkerLeaseStore storeA = new FakeWorkerLeaseStore()
                .onCompleteSuccess((id, token) -> FakeWorkerLeaseStore.failed(
                        DbOperation.COMPLETE_SUCCESS, id, token,
                        DbOutcomeKind.COMMIT_UNKNOWN, true,
                        new IllegalStateException("unknown"), EVENT_TYPE));
        ClaimedTask taskA = claimedTask(EVENT_TYPE, "{\"value\":\"lost\"}", 1, 3, clockA.get());

        WorkerTaskExecutor executorA = newExecutor(
                storeA,
                registryFor((event, ctx) -> { }),
                null,
                new WorkerObservability(),
                Duration.ofSeconds(30),
                Duration.ofSeconds(10),
                () -> { },
                clockA::get,
                backoffMs -> {
                    taskA.ownershipLost().set(true);
                    return true;
                });
        executorA.execute(taskA, () -> false);
        assertThat(storeA.successCalls()).hasSize(1);

        // 场景 B：退避等待器返回 false（模拟线程被中断），立即停止
        AtomicLong clockB = new AtomicLong(1_000_000_000L);
        FakeWorkerLeaseStore storeB = new FakeWorkerLeaseStore()
                .onCompleteSuccess((id, token) -> FakeWorkerLeaseStore.failed(
                        DbOperation.COMPLETE_SUCCESS, id, token,
                        DbOutcomeKind.CONNECTION_ACQUISITION_FAILED, false,
                        new IllegalStateException("conn"), EVENT_TYPE));

        WorkerTaskExecutor executorB = newExecutor(
                storeB,
                registryFor((event, ctx) -> { }),
                null,
                new WorkerObservability(),
                Duration.ofSeconds(30),
                Duration.ofSeconds(10),
                () -> { },
                clockB::get,
                backoffMs -> false);
        executorB.execute(claimedTask(EVENT_TYPE, "{\"value\":\"interrupted\"}", 1, 3, clockB.get()), () -> false);
        assertThat(storeB.successCalls()).hasSize(1);
    }

    @Test
    void shouldStopAfterMaxWritebackAttemptsWithoutEmittingSuccess() throws Exception {
        AtomicLong fakeNanos = new AtomicLong(1_000_000_000L);
        List<Long> backoffs = new ArrayList<>();
        List<TaskSuccessEvent> successEvents = new ArrayList<>();
        FakeWorkerLeaseStore store = new FakeWorkerLeaseStore()
                .onCompleteSuccess((id, token) -> FakeWorkerLeaseStore.failed(
                        DbOperation.COMPLETE_SUCCESS, id, token,
                        DbOutcomeKind.DB_LOCK_OR_SQL_FAILED, false,
                        new IllegalStateException("persistent lock timeout"), EVENT_TYPE));

        WorkerObservability observability = new WorkerObservability();
        observability.setDiagnosticObserver(new WorkerDiagnosticObserver() {
            @Override
            public void onTaskSuccess(TaskSuccessEvent event) {
                successEvents.add(event);
            }
        });

        WorkerTaskExecutor executor = newExecutor(
                store,
                registryFor((event, ctx) -> { }),
                null,
                observability,
                Duration.ofSeconds(30),
                Duration.ofSeconds(10),
                () -> { },
                fakeNanos::get,
                backoffMs -> {
                    backoffs.add(backoffMs);
                    fakeNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(backoffMs));
                    return true;
                });

        executor.execute(claimedTask(EVENT_TYPE, "{\"value\":\"fail\"}", 1, 3, fakeNanos.get()), () -> false);

        assertThat(store.successCalls()).hasSize(WorkerTaskExecutor.MAX_WRITEBACK_ATTEMPTS);
        assertThat(backoffs).containsExactly(150L, 300L);
        assertThat(successEvents).isEmpty();
    }

    @Test
    void shouldEnqueueRedisAndInvokeCallbackOnRetryableListenerFailureEvenWhenRedisFails() throws Exception {
        Instant nextExecuteAt = Instant.parse("2026-12-28T00:05:00Z");
        FakeWorkerLeaseStore store = new FakeWorkerLeaseStore()
                .onScheduleRetry((id, token, backoff, err) -> FakeWorkerLeaseStore.committed(
                        DbOperation.COMPLETE_RETRY_PENDING, id, token,
                        new RetryWrite(id, nextExecuteAt), EVENT_TYPE));

        List<String> enqueued = new ArrayList<>();
        AtomicBoolean redisShouldThrow = new AtomicBoolean(false);
        DeferXRedisIndex redisIndex = new DeferXRedisIndex() {
            @Override
            public void enqueue(UUID taskId, long executeAtEpochMillis) {
                if (redisShouldThrow.get()) {
                    throw new IllegalStateException("redis down");
                }
                enqueued.add(taskId + "@" + executeAtEpochMillis);
            }

            @Override
            public List<UUID> popDue(long cutoffEpochMillis, int batch) {
                return List.of();
            }

            @Override
            public void remove(UUID taskId) {
            }

            @Override
            public Long headEpochMillis() {
                return null;
            }
        };

        AtomicInteger wakeCallbacks = new AtomicInteger();
        WorkerTaskExecutor executor = newExecutor(
                store,
                registryFor((event, ctx) -> {
                    throw new IllegalStateException("transient boom");
                }),
                redisIndex,
                new WorkerObservability(),
                Duration.ofSeconds(30),
                Duration.ofSeconds(10),
                wakeCallbacks::incrementAndGet,
                System::nanoTime,
                backoffMs -> true);

        ClaimedTask task1 = claimedTask(EVENT_TYPE, "{\"value\":\"r1\"}", 1, 3, 0L);
        executor.execute(task1, () -> false);

        assertThat(enqueued).containsExactly(task1.taskId() + "@" + nextExecuteAt.toEpochMilli());
        assertThat(wakeCallbacks.get()).isEqualTo(1);

        redisShouldThrow.set(true);
        ClaimedTask task2 = claimedTask(EVENT_TYPE, "{\"value\":\"r2\"}", 1, 3, 0L);
        executor.execute(task2, () -> false);
        assertThat(wakeCallbacks.get()).as("Redis 入队失败时不得阻断 onRetryScheduled 唤醒回调").isEqualTo(2);
    }

    @Test
    void shouldEmitTerminalFailureOnlyAfterCommitOnNonRetryableException() throws Exception {
        Instant finishedAt = Instant.parse("2026-12-28T00:01:00Z");
        AtomicBoolean refuseTerminal = new AtomicBoolean(false);
        FakeWorkerLeaseStore store = new FakeWorkerLeaseStore()
                .onMarkTerminalFailed((id, token, err) -> {
                    if (refuseTerminal.get()) {
                        return FakeWorkerLeaseStore.refused(
                                DbOperation.COMPLETE_TERMINAL_FAILED, id, token, EVENT_TYPE, "expired");
                    }
                    return FakeWorkerLeaseStore.committed(
                            DbOperation.COMPLETE_TERMINAL_FAILED, id, token,
                            new TerminalFailureWrite(finishedAt), EVENT_TYPE);
                });

        List<TerminalFailureEvent> terminalEvents = new ArrayList<>();
        WorkerObservability observability = new WorkerObservability();
        observability.setDiagnosticObserver(new WorkerDiagnosticObserver() {
            @Override
            public void onTerminalFailure(TerminalFailureEvent event) {
                terminalEvents.add(event);
            }
        });

        WorkerTaskExecutor executor = newExecutor(
                store,
                registryFor((event, ctx) -> {
                    throw new NonRetryableDeferXException("bad_business_state");
                }),
                null,
                observability,
                Duration.ofSeconds(30),
                Duration.ofSeconds(10),
                () -> { },
                System::nanoTime,
                backoffMs -> true);

        ClaimedTask committedTask = claimedTask(EVENT_TYPE, "{\"value\":\"nr1\"}", 1, 3, 0L);
        executor.execute(committedTask, () -> false);
        assertThat(terminalEvents).hasSize(1);
        assertThat(terminalEvents.get(0).category()).isEqualTo(TerminalFailureCategory.NON_RETRYABLE);
        assertThat(terminalEvents.get(0).subReason()).isEqualTo(TerminalFailureSubReason.LISTENER);
        assertThat(terminalEvents.get(0).finishedAt()).isEqualTo(finishedAt);

        refuseTerminal.set(true);
        ClaimedTask refusedTask = claimedTask(EVENT_TYPE, "{\"value\":\"nr2\"}", 1, 3, 0L);
        executor.execute(refusedTask, () -> false);
        assertThat(terminalEvents).as("DB 拒绝终态回写时不得发射最终失败事件").hasSize(1);
        assertThat(refusedTask.ownershipLost().get()).isTrue();
    }

    @Test
    void shouldHandleMissingRouteAndDecodeFailureWithoutInvokingListenerAndClearInFlight() throws Exception {
        AtomicInteger listenerCalls = new AtomicInteger();
        AtomicInteger wakeCallbacks = new AtomicInteger();
        List<HandoffEvent> handoffEvents = new ArrayList<>();
        List<TerminalFailureEvent> terminalEvents = new ArrayList<>();

        FakeWorkerLeaseStore store = new FakeWorkerLeaseStore();
        WorkerObservability observability = new WorkerObservability();
        observability.setDiagnosticObserver(new WorkerDiagnosticObserver() {
            @Override
            public void onHandoff(HandoffEvent event) {
                handoffEvents.add(event);
            }

            @Override
            public void onTerminalFailure(TerminalFailureEvent event) {
                terminalEvents.add(event);
            }
        });

        WorkerTaskExecutor executor = newExecutor(
                store,
                registryFor((event, ctx) -> listenerCalls.incrementAndGet()),
                null,
                observability,
                Duration.ofSeconds(30),
                Duration.ofSeconds(10),
                wakeCallbacks::incrementAndGet,
                System::nanoTime,
                backoffMs -> true);

        // 1) 无路由（attempts=1, maxAttempts=3 -> 走重试或终态取决于策略；这里给 attempts=maxAttempts 验证终态路径）
        executor.execute(claimedTask("UNKNOWN_EVENT", "{\"value\":\"x\"}", 3, 3, 0L), () -> false);
        assertThat(listenerCalls.get()).isZero();
        assertThat(handoffEvents).extracting(HandoffEvent::outcome)
                .containsExactly(HandoffOutcome.SKIPPED_ROUTE_MISSING);
        assertThat(terminalEvents).hasSize(1);
        assertThat(terminalEvents.get(0).subReason()).isEqualTo(TerminalFailureSubReason.ROUTE_MISSING);

        // 2) 非法 JSON 载荷解码失败（还有重试额度时写重试并唤醒）
        executor.execute(claimedTask(EVENT_TYPE, "{not-valid-json", 1, 3, 0L), () -> false);
        assertThat(listenerCalls.get()).isZero();
        assertThat(handoffEvents).extracting(HandoffEvent::outcome)
                .containsExactly(HandoffOutcome.SKIPPED_ROUTE_MISSING, HandoffOutcome.SKIPPED_DECODE_FAILED);
        assertThat(store.retryCalls()).hasSize(1);
        assertThat(wakeCallbacks.get()).isEqualTo(1);
        assertThat(executor.inFlightCount()).isZero();
    }

    @Test
    void shouldSkipListenerEntryWhenGenerationClosedOrOwnershipLostBeforeHandoff() throws Exception {
        AtomicInteger listenerCalls = new AtomicInteger();
        List<HandoffEvent> handoffEvents = new ArrayList<>();
        AtomicBoolean generationClosed = new AtomicBoolean(false);
        AtomicReference<Runnable> beforeHandoffAction = new AtomicReference<>(() -> { });

        FakeWorkerLeaseStore store = new FakeWorkerLeaseStore();
        WorkerObservability observability = new WorkerObservability();
        observability.setDiagnosticObserver(new WorkerDiagnosticObserver() {
            @Override
            public void onBeforeHandoff(UUID taskId, UUID claimToken, String eventType) {
                beforeHandoffAction.get().run();
            }

            @Override
            public void onHandoff(HandoffEvent event) {
                handoffEvents.add(event);
            }
        });

        WorkerTaskExecutor executor = newExecutor(
                store,
                registryFor((event, ctx) -> listenerCalls.incrementAndGet()),
                null,
                observability,
                Duration.ofSeconds(30),
                Duration.ofSeconds(10),
                () -> { },
                System::nanoTime,
                backoffMs -> true);

        // 1) 执行入口前即关闭世代
        generationClosed.set(true);
        executor.execute(claimedTask(EVENT_TYPE, "{\"value\":\"s1\"}", 1, 3, 0L), generationClosed::get);

        // 2) onBeforeHandoff 期间被标记失权
        generationClosed.set(false);
        ClaimedTask lostBeforeHandoff = claimedTask(EVENT_TYPE, "{\"value\":\"s2\"}", 1, 3, 0L);
        beforeHandoffAction.set(() -> lostBeforeHandoff.ownershipLost().set(true));
        executor.execute(lostBeforeHandoff, generationClosed::get);

        // 3) onBeforeHandoff 期间关闭世代
        beforeHandoffAction.set(() -> generationClosed.set(true));
        executor.execute(claimedTask(EVENT_TYPE, "{\"value\":\"s3\"}", 1, 3, 0L), generationClosed::get);

        assertThat(listenerCalls.get()).isZero();
        assertThat(handoffEvents).extracting(HandoffEvent::outcome)
                .containsExactly(
                        HandoffOutcome.SKIPPED_SHUTDOWN,
                        HandoffOutcome.SKIPPED_OWNERSHIP_LOST,
                        HandoffOutcome.SKIPPED_SHUTDOWN);
        assertThat(executor.inFlightCount()).isZero();
    }

    @Test
    void shouldMarkOwnershipLostAndStopRenewingOnExplicitRefusalAndCleanQueueOnFinish() throws Exception {
        CountDownLatch renewRefused = new CountDownLatch(1);
        List<UUID> renewTokens = new CopyOnWriteArrayList<>();

        FakeWorkerLeaseStore store = new FakeWorkerLeaseStore()
                .onRenewLease((id, token, lease) -> {
                    renewTokens.add(token);
                    renewRefused.countDown();
                    return FakeWorkerLeaseStore.refused(DbOperation.RENEW, id, token, EVENT_TYPE, "expired");
                });

        ClaimedTask claimed = claimedTask(EVENT_TYPE, "{\"value\":\"renew\"}", 1, 3, System.nanoTime());
        WorkerTaskExecutor executor = newExecutor(
                store,
                registryFor((event, ctx) -> {
                    try {
                        assertThat(renewRefused.await(3, TimeUnit.SECONDS)).isTrue();
                        // countDown 位于 onRenewLease 返回前，需等待续租线程完成 EXPLICIT_REFUSAL 后的失权标记
                        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
                        while (!claimed.ownershipLost().get() && System.nanoTime() < deadline) {
                            java.util.concurrent.locks.LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(1));
                        }
                    } catch (InterruptedException ex) {
                        Thread.currentThread().interrupt();
                    }
                }),
                null,
                new WorkerObservability(),
                Duration.ofSeconds(30),
                Duration.ofMillis(20),
                () -> { },
                System::nanoTime,
                backoffMs -> true);

        executor.start();
        try {
            assertThat(executor.isRenewRemoveOnCancelEnabled()).isTrue();
            executor.execute(claimed, () -> false);

            assertThat(claimed.ownershipLost().get())
                    .as("续租收到 EXPLICIT_REFUSAL 后必须立即标记失权并停止后续续租")
                    .isTrue();
            assertThat(renewTokens).containsExactly(claimed.claimToken());
            assertThat(executor.inFlightCount()).isZero();
            assertThat(executor.isRenewQueueEmpty()).isTrue();
        } finally {
            executor.stop(System.nanoTime() + TimeUnit.SECONDS.toNanos(2));
        }
    }

    private static WorkerTaskExecutor newExecutor(
            WorkerLeaseStore store,
            DeferXEventRegistry registry,
            DeferXRedisIndex redisIndex,
            WorkerObservability observability,
            Duration leaseDuration,
            Duration renewInterval,
            Runnable onRetryScheduled,
            java.util.function.LongSupplier nanoClock,
            java.util.function.LongPredicate backoffWaiter) {
        WorkerFailurePolicy failurePolicy = new WorkerFailurePolicy(
                registry, Duration.ofSeconds(1), Duration.ofMinutes(1));
        return new WorkerTaskExecutor(
                1,
                leaseDuration,
                renewInterval,
                store,
                registry,
                new DeferXEventCodec(),
                failurePolicy,
                redisIndex,
                observability,
                onRetryScheduled,
                nanoClock,
                backoffWaiter);
    }

    private static ClaimedTask claimedTask(
            String eventType, String payload, int attempts, int maxAttempts, long committedAtNanos) {
        return new ClaimedTask(
                UUID.randomUUID(),
                UUID.randomUUID(),
                eventType,
                payload,
                null,
                attempts,
                maxAttempts,
                new AtomicBoolean(false),
                new RoundTrace(DiscoverySource.DB, committedAtNanos, committedAtNanos));
    }

    private static DeferXEventRegistry registryFor(BiConsumer<ExecutorTestEvent, DeferXContext> handler)
            throws Exception {
        TestListener bean = new TestListener(handler);
        Method method = TestListener.class.getMethod("onEvent", ExecutorTestEvent.class, DeferXContext.class);
        DeferXEventRegistry registry = new DeferXEventRegistry();
        registry.register(DeferXEventMetadata.bind(
                EVENT_TYPE,
                ExecutorTestEvent.class,
                bean,
                "executorTestListener",
                method,
                true,
                3,
                Duration.ofMillis(200),
                Duration.ofSeconds(1)));
        return registry;
    }

    @DeferXType(EVENT_TYPE)
    public record ExecutorTestEvent(String value) {
    }

    static final class TestListener {
        private final BiConsumer<ExecutorTestEvent, DeferXContext> handler;

        TestListener(BiConsumer<ExecutorTestEvent, DeferXContext> handler) {
            this.handler = handler;
        }

        @DeferXListener
        public void onEvent(ExecutorTestEvent event, DeferXContext ctx) {
            handler.accept(event, ctx);
        }
    }
}
