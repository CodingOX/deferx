package io.github.codingox.deferx.internal.worker;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationContext;
import com.fasterxml.jackson.databind.JsonDeserializer;
import com.fasterxml.jackson.databind.annotation.JsonDeserialize;
import io.github.codingox.deferx.DeferXKey;
import io.github.codingox.deferx.DeferXListener;
import io.github.codingox.deferx.DeferXType;
import io.github.codingox.deferx.NonRetryableDeferXException;
import io.github.codingox.deferx.autoconfigure.DeferXProperties;
import io.github.codingox.deferx.internal.event.DeferXEventCodec;
import io.github.codingox.deferx.internal.event.DeferXEventMetadata;
import io.github.codingox.deferx.internal.event.DeferXEventRegistry;
import io.github.codingox.deferx.internal.event.DeferXKeyDescriptor;
import io.github.codingox.deferx.internal.event.DeferXKeyType;
import io.github.codingox.deferx.internal.redis.DeferXRedisIndex;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.DbCallEvent;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.DbOperation;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.DbOutcomeKind;
import io.github.codingox.deferx.internal.worker.WorkerLeaseStore.ClaimedRow;
import io.github.codingox.deferx.internal.worker.WorkerLeaseStore.RetryWrite;
import io.github.codingox.deferx.internal.worker.WorkerLeaseStore.SuccessWrite;
import io.github.codingox.deferx.internal.worker.WorkerLeaseStore.TerminalFailureWrite;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.lang.reflect.Method;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link DeferXWorker} L1 行为单元测试（通过 {@link FakeWorkerLeaseStore} 接缝验证）：
 * 覆盖观察者隔离、续租与失权决策、有界同轮回写重试、指数退避舍入、全失败不空转、
 * Redis 持续流量下独立 DB 兜底、Redis 退避半开恢复、关停有界等待、世代隔离、
 * 业务键解码复核、旧解码晚完成不覆盖新领取、并行续租、环形异常与竞争打散。
 *
 * @author CodingOX
 * @since 2026-12-23
 */
class DeferXWorkerUnitTest {

    @Test
    void shouldRedactListenerAndNotifierWarningsWithoutLosingFailureContext() throws Exception {
        UUID taskId = UUID.randomUUID();
        AtomicBoolean claimed = new AtomicBoolean();
        CountDownLatch notified = new CountDownLatch(1);
        DeferXEventCodec codec = new DeferXEventCodec();
        String payload = codec.encode(new TestEvent("PRIVATE_PAYLOAD"), null);
        FakeWorkerLeaseStore store = new FakeWorkerLeaseStore()
                .onListDueIds(limit -> claimed.get() ? List.of() : List.of(taskId))
                .onClaim((id, token, lease, max) -> {
                    claimed.set(true);
                    return FakeWorkerLeaseStore.committed(DbOperation.CLAIM, id, token,
                            new ClaimedRow(id, token, "TEST_UNIT", payload, null, 1, 5), "TEST_UNIT");
                })
                .onMarkTerminalFailed((id, token, lastError) -> FakeWorkerLeaseStore.committed(
                        DbOperation.COMPLETE_TERMINAL_FAILED, id, token,
                        new TerminalFailureWrite(Instant.now()), "TEST_UNIT"));
        DeferXWorker worker = new DeferXWorker(store, registryForTestEvent(event -> {
            throw new NonRetryableDeferXException("PRIVATE_LISTENER");
        }), newProperties(1, Duration.ofMillis(30), Duration.ofSeconds(2)), codec, null);
        worker.setTerminalFailureNotifiers(List.of(event -> {
            throw new IllegalStateException("PRIVATE_NOTIFIER", new RuntimeException("PRIVATE_CAUSE"));
        }, event -> notified.countDown()));

        Logger logger = (Logger) LoggerFactory.getLogger(DeferXWorker.class);
        ListAppender<ILoggingEvent> logs = new ListAppender<>();
        logs.start();
        logger.addAppender(logs);
        try {
            worker.start();
            assertThat(notified.await(5, TimeUnit.SECONDS)).isTrue();
        } finally {
            worker.stop();
            logger.detachAppender(logs);
            logs.stop();
        }
        assertThat(logs.list).filteredOn(e -> e.getLevel() == Level.WARN)
                .allSatisfy(e -> {
                    assertThat(e.getThrowableProxy()).isNull();
                    assertThat(e.getFormattedMessage()).contains(taskId.toString(), "TEST_UNIT")
                            .doesNotContain("PRIVATE_");
                })
                .extracting(ILoggingEvent::getFormattedMessage)
                .satisfiesExactly(
                        m -> assertThat(m).contains("监听执行失败", "NonRetryableDeferXException"),
                        m -> assertThat(m).contains("最终失败通知回调异常", "IllegalStateException"));
    }

    @Test
    void shouldIsolateObserverRuntimeExceptionWithoutFlippingOutcomeOrRetrying() throws Exception {
        UUID taskId = UUID.randomUUID();
        AtomicBoolean claimed = new AtomicBoolean(false);
        CountDownLatch successDone = new CountDownLatch(1);
        CountDownLatch renewRefused = new CountDownLatch(1);
        CountDownLatch holdRenewListener = new CountDownLatch(1);
        DeferXEventCodec codec = new DeferXEventCodec();
        String payload = codec.encode(new TestEvent("ok"), null);

        // 1. CLAIM + COMPLETE_SUCCESS 提交成功后，即使 onDbCall 抛异常也不得触发误重试
        FakeWorkerLeaseStore successStore = new FakeWorkerLeaseStore()
                .onListDueIds(limit -> claimed.get() ? List.of() : List.of(taskId))
                .onClaim((id, token, lease, max) -> {
                    if (!claimed.compareAndSet(false, true)) {
                        return FakeWorkerLeaseStore.refused(DbOperation.CLAIM, id, token, "TEST_UNIT", "claimed");
                    }
                    return FakeWorkerLeaseStore.committed(DbOperation.CLAIM, id, token,
                            new ClaimedRow(id, token, "TEST_UNIT", payload, null, 1, 5), "TEST_UNIT");
                })
                .onCompleteSuccess((id, token) -> {
                    successDone.countDown();
                    return FakeWorkerLeaseStore.committed(DbOperation.COMPLETE_SUCCESS, id, token,
                            new SuccessWrite(Instant.parse("2026-12-28T00:00:00Z"), Instant.parse("2026-12-28T00:00:01Z")),
                            "TEST_UNIT");
                });

        DeferXWorker worker = new DeferXWorker(
                successStore,
                registryForTestEvent(event -> {}),
                newProperties(1, Duration.ofMillis(30), Duration.ofSeconds(1)),
                codec,
                null);
        worker.setDiagnosticObserver(new WorkerDiagnostics.WorkerDiagnosticObserver() {
            @Override
            public void onDbCall(DbCallEvent event) {
                throw new RuntimeException("observer boom on " + event.operation());
            }
        });
        worker.start();
        try {
            assertThat(successDone.await(5, TimeUnit.SECONDS)).isTrue();
            new CountDownLatch(1).await(120, TimeUnit.MILLISECONDS);
        } finally {
            worker.stop();
        }
        assertThat(successStore.claimCalls()).hasSize(1);
        assertThat(successStore.successCalls())
                .as("COMPLETE_SUCCESS 真实提交成功后，观察者异常不得引发重试")
                .hasSize(1);

        // 2. RENEW 明确拒绝时，观察者抛异常仍必须停止后续续租
        AtomicBoolean renewClaimed = new AtomicBoolean(false);
        FakeWorkerLeaseStore renewStore = new FakeWorkerLeaseStore()
                .onListDueIds(limit -> renewClaimed.get() ? List.of() : List.of(taskId))
                .onClaim((id, token, lease, max) -> {
                    if (!renewClaimed.compareAndSet(false, true)) {
                        return FakeWorkerLeaseStore.refused(DbOperation.CLAIM, id, token, "TEST_UNIT", "claimed");
                    }
                    return FakeWorkerLeaseStore.committed(DbOperation.CLAIM, id, token,
                            new ClaimedRow(id, token, "TEST_UNIT", payload, null, 1, 5), "TEST_UNIT");
                })
                .onRenewLease((id, token, lease) -> {
                    renewRefused.countDown();
                    return FakeWorkerLeaseStore.refused(DbOperation.RENEW, id, token, "TEST_UNIT", "token-mismatch");
                });
        DeferXProperties renewProps = newProperties(1, Duration.ofMillis(30), Duration.ofSeconds(1));
        renewProps.getExecution().setRenewInterval(Duration.ofMillis(30));
        DeferXWorker renewWorker = new DeferXWorker(
                renewStore,
                registryForTestEvent(event -> {
                    try {
                        holdRenewListener.await(5, TimeUnit.SECONDS);
                    } catch (InterruptedException ex) {
                        Thread.currentThread().interrupt();
                    }
                }),
                renewProps,
                codec,
                null);
        renewWorker.setDiagnosticObserver(new WorkerDiagnostics.WorkerDiagnosticObserver() {
            @Override
            public void onDbCall(DbCallEvent event) {
                throw new RuntimeException("observer boom on renew");
            }
        });
        renewWorker.start();
        try {
            assertThat(renewRefused.await(5, TimeUnit.SECONDS)).isTrue();
            new CountDownLatch(1).await(150, TimeUnit.MILLISECONDS);
            assertThat(renewStore.renewCalls())
                    .as("RENEW 明确拒绝后即使观察者抛异常，也必须停止后续续租")
                    .hasSize(1);
        } finally {
            holdRenewListener.countDown();
            renewWorker.stop();
        }
        // null 观察者安全回退为 NO_OP
        renewWorker.setDiagnosticObserver(null);
    }

    @Test
    void shouldKeepRenewingAfterLockFailureAndStopAfterExplicitRefusal() throws Exception {
        UUID taskId = UUID.randomUUID();
        AtomicBoolean claimed = new AtomicBoolean(false);
        AtomicInteger renewAttempts = new AtomicInteger();
        CountDownLatch twoRenewsObserved = new CountDownLatch(2);
        CountDownLatch holdListener = new CountDownLatch(1);
        List<DbCallEvent> renewEvents = new CopyOnWriteArrayList<>();
        DeferXEventCodec codec = new DeferXEventCodec();
        String payload = codec.encode(new TestEvent("ok"), null);

        FakeWorkerLeaseStore store = new FakeWorkerLeaseStore()
                .onListDueIds(limit -> claimed.get() ? List.of() : List.of(taskId))
                .onClaim((id, token, lease, max) -> {
                    if (!claimed.compareAndSet(false, true)) {
                        return FakeWorkerLeaseStore.refused(DbOperation.CLAIM, id, token, "TEST_UNIT", "claimed");
                    }
                    return FakeWorkerLeaseStore.committed(DbOperation.CLAIM, id, token,
                            new ClaimedRow(id, token, "TEST_UNIT", payload, null, 1, 5), "TEST_UNIT");
                })
                .onRenewLease((id, token, lease) -> {
                    int attempt = renewAttempts.incrementAndGet();
                    if (attempt == 1) {
                        return FakeWorkerLeaseStore.failed(
                                DbOperation.RENEW, id, token, DbOutcomeKind.DB_LOCK_OR_SQL_FAILED,
                                false, new IllegalStateException("simulated lock timeout"), "TEST_UNIT");
                    }
                    return FakeWorkerLeaseStore.refused(DbOperation.RENEW, id, token, "TEST_UNIT", "token-mismatch");
                });

        DeferXProperties props = newProperties(1, Duration.ofMillis(30), Duration.ofSeconds(1));
        props.getExecution().setRenewInterval(Duration.ofMillis(35));
        props.getExecution().setLeaseDuration(Duration.ofSeconds(20));
        DeferXWorker worker = new DeferXWorker(
                store,
                registryForTestEvent(event -> {
                    try {
                        holdListener.await(5, TimeUnit.SECONDS);
                    } catch (InterruptedException ex) {
                        Thread.currentThread().interrupt();
                    }
                }),
                props,
                codec,
                null);
        worker.setDiagnosticObserver(new WorkerDiagnostics.WorkerDiagnosticObserver() {
            @Override
            public void onDbCall(DbCallEvent event) {
                if (event.operation() == DbOperation.RENEW) {
                    renewEvents.add(event);
                    twoRenewsObserved.countDown();
                }
            }
        });

        worker.start();
        try {
            assertThat(twoRenewsObserved.await(5, TimeUnit.SECONDS)).isTrue();
            new CountDownLatch(1).await(160, TimeUnit.MILLISECONDS);
        } finally {
            holdListener.countDown();
            worker.stop();
        }

        assertThat(renewEvents).hasSize(2);
        assertThat(renewEvents.get(0).outcome())
                .as("第 1 次锁/SQL 失败不得置明确失权，必须继续触发下一次续租")
                .isEqualTo(DbOutcomeKind.DB_LOCK_OR_SQL_FAILED);
        assertThat(renewEvents.get(1).outcome())
                .as("第 2 次 DB 明确拒绝必须置失权并彻底停止后续续租")
                .isEqualTo(DbOutcomeKind.EXPLICIT_REFUSAL);
    }

    @Test
    void shouldBoundWritebackRetriesToThreeAttemptsAndStopOnExplicitRefusalOrBudget() throws Exception {
        DeferXEventCodec codec = new DeferXEventCodec();
        String payload = codec.encode(new TestEvent("ok"), null);

        // 1. 持续 COMMIT_UNKNOWN -> 最多尝试 3 次（首次 + 2 次重试），退避 150ms + 300ms >= 400ms，复用同一 claimToken
        UUID taskId = UUID.randomUUID();
        AtomicBoolean claimed1 = new AtomicBoolean(false);
        AtomicReference<UUID> claimedToken1 = new AtomicReference<>();
        CountDownLatch thirdAttemptObserved = new CountDownLatch(3);
        List<DbCallEvent> events1 = new CopyOnWriteArrayList<>();

        FakeWorkerLeaseStore alwaysUnknownStore = new FakeWorkerLeaseStore()
                .onListDueIds(limit -> claimed1.get() ? List.of() : List.of(taskId))
                .onClaim((id, token, lease, max) -> {
                    if (!claimed1.compareAndSet(false, true)) {
                        return FakeWorkerLeaseStore.refused(DbOperation.CLAIM, id, token, "TEST_UNIT", "claimed");
                    }
                    claimedToken1.set(token);
                    return FakeWorkerLeaseStore.committed(DbOperation.CLAIM, id, token,
                            new ClaimedRow(id, token, "TEST_UNIT", payload, null, 1, 5), "TEST_UNIT");
                })
                .onCompleteSuccess((id, token) -> FakeWorkerLeaseStore.failed(
                        DbOperation.COMPLETE_SUCCESS, id, token, DbOutcomeKind.COMMIT_UNKNOWN,
                        true, new IllegalStateException("simulated commit ack lost"), "TEST_UNIT"));

        DeferXProperties props = newProperties(1, Duration.ofMillis(30), Duration.ofSeconds(2));
        props.getExecution().setLeaseDuration(Duration.ofSeconds(2));
        DeferXWorker worker1 = new DeferXWorker(
                alwaysUnknownStore, registryForTestEvent(event -> {}), props, codec, null);
        worker1.setDiagnosticObserver(new WorkerDiagnostics.WorkerDiagnosticObserver() {
            @Override
            public void onDbCall(DbCallEvent event) {
                if (event.operation() == DbOperation.COMPLETE_SUCCESS) {
                    events1.add(event);
                    thirdAttemptObserved.countDown();
                }
            }
        });
        long startNanos = System.nanoTime();
        worker1.start();
        try {
            assertThat(thirdAttemptObserved.await(5, TimeUnit.SECONDS)).isTrue();
            long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
            assertThat(elapsedMs).as("两次退避 150ms + 300ms 应不少于 400ms").isGreaterThanOrEqualTo(400L);
            new CountDownLatch(1).await(120, TimeUnit.MILLISECONDS);
        } finally {
            worker1.stop();
        }
        assertThat(alwaysUnknownStore.successCalls()).as("最多尝试 3 次（首次 + 2 次重试）").hasSize(3);
        assertThat(events1).hasSize(3).allSatisfy(e -> {
            assertThat(e.operation()).isEqualTo(DbOperation.COMPLETE_SUCCESS);
            assertThat(e.claimToken()).isEqualTo(claimedToken1.get());
            assertThat(e.outcome()).isEqualTo(DbOutcomeKind.COMMIT_UNKNOWN);
        });

        // 2. 预算耗尽（lease=2s -> window=1s，首次耗时 1050ms 后不发起第 2 次）
        AtomicBoolean claimed2 = new AtomicBoolean(false);
        CountDownLatch slowAttemptDone = new CountDownLatch(1);
        List<DbCallEvent> events2 = new CopyOnWriteArrayList<>();
        FakeWorkerLeaseStore slowStore = new FakeWorkerLeaseStore()
                .onListDueIds(limit -> claimed2.get() ? List.of() : List.of(taskId))
                .onClaim((id, token, lease, max) -> {
                    if (!claimed2.compareAndSet(false, true)) {
                        return FakeWorkerLeaseStore.refused(DbOperation.CLAIM, id, token, "TEST_UNIT", "claimed");
                    }
                    return FakeWorkerLeaseStore.committed(DbOperation.CLAIM, id, token,
                            new ClaimedRow(id, token, "TEST_UNIT", payload, null, 1, 5), "TEST_UNIT");
                })
                .onCompleteSuccess((id, token) -> {
                    try {
                        new CountDownLatch(1).await(1050L, TimeUnit.MILLISECONDS);
                    } catch (InterruptedException ex) {
                        Thread.currentThread().interrupt();
                    }
                    return FakeWorkerLeaseStore.failed(
                            DbOperation.COMPLETE_SUCCESS, id, token, DbOutcomeKind.COMMIT_UNKNOWN,
                            true, new IllegalStateException("slow commit unknown"), "TEST_UNIT");
                });
        DeferXWorker worker2 = new DeferXWorker(
                slowStore, registryForTestEvent(event -> {}), props, codec, null);
        worker2.setDiagnosticObserver(new WorkerDiagnostics.WorkerDiagnosticObserver() {
            @Override
            public void onDbCall(DbCallEvent event) {
                if (event.operation() == DbOperation.COMPLETE_SUCCESS) {
                    events2.add(event);
                    slowAttemptDone.countDown();
                }
            }
        });
        worker2.start();
        try {
            assertThat(slowAttemptDone.await(5, TimeUnit.SECONDS)).isTrue();
            new CountDownLatch(1).await(250, TimeUnit.MILLISECONDS);
        } finally {
            worker2.stop();
        }
        assertThat(slowStore.successCalls()).as("单调时钟预算耗尽后不得发起第 2 次重试").hasSize(1);
        assertThat(events2).singleElement().satisfies(e ->
                assertThat(e.outcome()).isEqualTo(DbOutcomeKind.COMMIT_UNKNOWN));

        // 3. COMPLETE_SUCCESS 遇 EXPLICIT_REFUSAL 立即停止，不再发起第 3 次尝试
        AtomicBoolean claimed3 = new AtomicBoolean(false);
        AtomicInteger completeAttempts = new AtomicInteger();
        CountDownLatch refusedAttemptDone = new CountDownLatch(2);
        List<DbCallEvent> events3 = new CopyOnWriteArrayList<>();
        FakeWorkerLeaseStore refusingStore = new FakeWorkerLeaseStore()
                .onListDueIds(limit -> claimed3.get() ? List.of() : List.of(taskId))
                .onClaim((id, token, lease, max) -> {
                    if (!claimed3.compareAndSet(false, true)) {
                        return FakeWorkerLeaseStore.refused(DbOperation.CLAIM, id, token, "TEST_UNIT", "claimed");
                    }
                    return FakeWorkerLeaseStore.committed(DbOperation.CLAIM, id, token,
                            new ClaimedRow(id, token, "TEST_UNIT", payload, null, 1, 5), "TEST_UNIT");
                })
                .onCompleteSuccess((id, token) -> {
                    if (completeAttempts.incrementAndGet() == 1) {
                        return FakeWorkerLeaseStore.failed(
                                DbOperation.COMPLETE_SUCCESS, id, token, DbOutcomeKind.COMMIT_UNKNOWN,
                                true, new IllegalStateException("ack lost"), "TEST_UNIT");
                    }
                    return FakeWorkerLeaseStore.refused(
                            DbOperation.COMPLETE_SUCCESS, id, token, "TEST_UNIT", "ownership-lost");
                });
        DeferXWorker worker3 = new DeferXWorker(
                refusingStore, registryForTestEvent(event -> {}), props, codec, null);
        worker3.setDiagnosticObserver(new WorkerDiagnostics.WorkerDiagnosticObserver() {
            @Override
            public void onDbCall(DbCallEvent event) {
                if (event.operation() == DbOperation.COMPLETE_SUCCESS) {
                    events3.add(event);
                    refusedAttemptDone.countDown();
                }
            }
        });
        worker3.start();
        try {
            assertThat(refusedAttemptDone.await(5, TimeUnit.SECONDS)).isTrue();
            new CountDownLatch(1).await(250, TimeUnit.MILLISECONDS);
        } finally {
            worker3.stop();
        }
        assertThat(events3).hasSize(2);
        assertThat(events3.get(0).outcome()).isEqualTo(DbOutcomeKind.COMMIT_UNKNOWN);
        assertThat(events3.get(1).outcome()).isEqualTo(DbOutcomeKind.EXPLICIT_REFUSAL);
    }

    @Test
    void shouldRetryCompleteRetryPendingAndTerminalFailureWithSameToken() throws Exception {
        DeferXEventCodec codec = new DeferXEventCodec();
        String payload = codec.encode(new TestEvent("ok"), null);
        DeferXProperties props = newProperties(1, Duration.ofMillis(30), Duration.ofSeconds(2));
        props.getExecution().setLeaseDuration(Duration.ofSeconds(5));

        // 1. 普通失败回写：首次 COMMIT_UNKNOWN -> 第二次同 token 重试 COMMITTED
        UUID task1 = UUID.randomUUID();
        AtomicBoolean claimed1 = new AtomicBoolean(false);
        AtomicReference<UUID> token1 = new AtomicReference<>();
        AtomicInteger retryCalls1 = new AtomicInteger();
        CountDownLatch retryCommitted = new CountDownLatch(2);
        List<DbCallEvent> retryEvents = new CopyOnWriteArrayList<>();

        FakeWorkerLeaseStore retryStore = new FakeWorkerLeaseStore()
                .onListDueIds(limit -> claimed1.get() ? List.of() : List.of(task1))
                .onClaim((id, token, lease, max) -> {
                    if (!claimed1.compareAndSet(false, true)) {
                        return FakeWorkerLeaseStore.refused(DbOperation.CLAIM, id, token, "TEST_UNIT", "claimed");
                    }
                    token1.set(token);
                    return FakeWorkerLeaseStore.committed(DbOperation.CLAIM, id, token,
                            new ClaimedRow(id, token, "TEST_UNIT", payload, null, 1, 5), "TEST_UNIT");
                })
                .onScheduleRetry((id, token, backoff, lastError) -> {
                    if (retryCalls1.incrementAndGet() == 1) {
                        return FakeWorkerLeaseStore.failed(
                                DbOperation.COMPLETE_RETRY_PENDING, id, token, DbOutcomeKind.COMMIT_UNKNOWN,
                                true, new IllegalStateException("retry pending ack lost"), "TEST_UNIT");
                    }
                    return FakeWorkerLeaseStore.committed(DbOperation.COMPLETE_RETRY_PENDING, id, token,
                            new RetryWrite(id, Instant.parse("2026-12-28T00:00:10Z")), "TEST_UNIT");
                });

        DeferXWorker retryWorker = new DeferXWorker(
                retryStore,
                registryForTestEvent(event -> {
                    throw new RuntimeException("ordinary boom");
                }),
                props,
                codec,
                null);
        retryWorker.setDiagnosticObserver(new WorkerDiagnostics.WorkerDiagnosticObserver() {
            @Override
            public void onDbCall(DbCallEvent event) {
                if (event.operation() == DbOperation.COMPLETE_RETRY_PENDING) {
                    retryEvents.add(event);
                    retryCommitted.countDown();
                }
            }
        });
        retryWorker.start();
        try {
            assertThat(retryCommitted.await(5, TimeUnit.SECONDS)).isTrue();
        } finally {
            retryWorker.stop();
        }
        assertThat(retryEvents).hasSize(2);
        assertThat(retryEvents.get(0).outcome()).isEqualTo(DbOutcomeKind.COMMIT_UNKNOWN);
        assertThat(retryEvents.get(1).outcome()).isEqualTo(DbOutcomeKind.COMMITTED);
        assertThat(retryEvents.get(0).claimToken()).isEqualTo(token1.get());
        assertThat(retryEvents.get(1).claimToken()).isEqualTo(token1.get());

        // 2. 最终失败回写：首次 COMMIT_UNKNOWN -> 第二次同 token 重试 COMMITTED
        UUID task2 = UUID.randomUUID();
        AtomicBoolean claimed2 = new AtomicBoolean(false);
        AtomicReference<UUID> token2 = new AtomicReference<>();
        AtomicInteger termCalls = new AtomicInteger();
        CountDownLatch termCommitted = new CountDownLatch(2);
        List<DbCallEvent> termEvents = new CopyOnWriteArrayList<>();

        FakeWorkerLeaseStore termStore = new FakeWorkerLeaseStore()
                .onListDueIds(limit -> claimed2.get() ? List.of() : List.of(task2))
                .onClaim((id, token, lease, max) -> {
                    if (!claimed2.compareAndSet(false, true)) {
                        return FakeWorkerLeaseStore.refused(DbOperation.CLAIM, id, token, "TEST_UNIT", "claimed");
                    }
                    token2.set(token);
                    return FakeWorkerLeaseStore.committed(DbOperation.CLAIM, id, token,
                            new ClaimedRow(id, token, "TEST_UNIT", payload, null, 1, 5), "TEST_UNIT");
                })
                .onMarkTerminalFailed((id, token, lastError) -> {
                    if (termCalls.incrementAndGet() == 1) {
                        return FakeWorkerLeaseStore.failed(
                                DbOperation.COMPLETE_TERMINAL_FAILED, id, token, DbOutcomeKind.COMMIT_UNKNOWN,
                                true, new IllegalStateException("terminal ack lost"), "TEST_UNIT");
                    }
                    return FakeWorkerLeaseStore.committed(DbOperation.COMPLETE_TERMINAL_FAILED, id, token,
                            new TerminalFailureWrite(Instant.parse("2026-12-28T00:00:10Z")), "TEST_UNIT");
                });

        DeferXWorker termWorker = new DeferXWorker(
                termStore,
                registryForTestEvent(event -> {
                    throw new NonRetryableDeferXException("non-retryable boom");
                }),
                props,
                codec,
                null);
        termWorker.setDiagnosticObserver(new WorkerDiagnostics.WorkerDiagnosticObserver() {
            @Override
            public void onDbCall(DbCallEvent event) {
                if (event.operation() == DbOperation.COMPLETE_TERMINAL_FAILED) {
                    termEvents.add(event);
                    termCommitted.countDown();
                }
            }
        });
        termWorker.start();
        try {
            assertThat(termCommitted.await(5, TimeUnit.SECONDS)).isTrue();
        } finally {
            termWorker.stop();
        }
        assertThat(termEvents).hasSize(2);
        assertThat(termEvents.get(0).outcome()).isEqualTo(DbOutcomeKind.COMMIT_UNKNOWN);
        assertThat(termEvents.get(1).outcome()).isEqualTo(DbOutcomeKind.COMMITTED);
        assertThat(termEvents.get(0).claimToken()).isEqualTo(token2.get());
        assertThat(termEvents.get(1).claimToken()).isEqualTo(token2.get());

        // 3. 续租线程已将本轮标记明确失权后，监听退出触发终态回写失败不得继续重试
        UUID task3 = UUID.randomUUID();
        AtomicBoolean claimed3 = new AtomicBoolean(false);
        CountDownLatch renewRefused = new CountDownLatch(1);
        CountDownLatch terminalAttempted = new CountDownLatch(1);
        List<DbCallEvent> lostEvents = new CopyOnWriteArrayList<>();

        FakeWorkerLeaseStore lostStore = new FakeWorkerLeaseStore()
                .onListDueIds(limit -> claimed3.get() ? List.of() : List.of(task3))
                .onClaim((id, token, lease, max) -> {
                    if (!claimed3.compareAndSet(false, true)) {
                        return FakeWorkerLeaseStore.refused(DbOperation.CLAIM, id, token, "TEST_UNIT", "claimed");
                    }
                    return FakeWorkerLeaseStore.committed(DbOperation.CLAIM, id, token,
                            new ClaimedRow(id, token, "TEST_UNIT", payload, null, 1, 5), "TEST_UNIT");
                })
                .onRenewLease((id, token, lease) -> {
                    renewRefused.countDown();
                    return FakeWorkerLeaseStore.refused(DbOperation.RENEW, id, token, "TEST_UNIT", "token-mismatch");
                })
                .onMarkTerminalFailed((id, token, lastError) -> FakeWorkerLeaseStore.failed(
                        DbOperation.COMPLETE_TERMINAL_FAILED, id, token, DbOutcomeKind.COMMIT_UNKNOWN,
                        true, new IllegalStateException("lost ownership"), "TEST_UNIT"));

        DeferXProperties lostProps = newProperties(1, Duration.ofMillis(30), Duration.ofSeconds(2));
        lostProps.getExecution().setLeaseDuration(Duration.ofSeconds(5));
        lostProps.getExecution().setRenewInterval(Duration.ofMillis(25));
        DeferXWorker lostWorker = new DeferXWorker(
                lostStore,
                registryForTestEvent(event -> {
                    try {
                        // 等续租明确失权后再抛出不可重试异常，验证回写失败后不再重试
                        renewRefused.await(5, TimeUnit.SECONDS);
                    } catch (InterruptedException ex) {
                        Thread.currentThread().interrupt();
                    }
                    throw new NonRetryableDeferXException("fail after lost");
                }),
                lostProps,
                codec,
                null);
        lostWorker.setDiagnosticObserver(new WorkerDiagnostics.WorkerDiagnosticObserver() {
            @Override
            public void onDbCall(DbCallEvent event) {
                if (event.operation() == DbOperation.COMPLETE_TERMINAL_FAILED) {
                    lostEvents.add(event);
                    terminalAttempted.countDown();
                }
            }
        });
        lostWorker.start();
        try {
            assertThat(terminalAttempted.await(5, TimeUnit.SECONDS)).isTrue();
            new CountDownLatch(1).await(250, TimeUnit.MILLISECONDS);
        } finally {
            lostWorker.stop();
        }
        assertThat(lostEvents).singleElement().satisfies(e ->
                assertThat(e.outcome()).isEqualTo(DbOutcomeKind.COMMIT_UNKNOWN));
    }

    /** 退避先指数倍增再封顶，最后才向上对齐到双库共同支持的毫秒刻度（经由 scheduleRetry 接缝验证）。 */
    @Test
    void shouldDoubleBeforeRoundingBackoffToDatabaseMillis() throws Exception {
        Duration half = Duration.ofNanos(500_000);
        Duration minute = Duration.ofMinutes(1);
        assertThat(captureRetryBackoff(2, half, minute))
                .as("0.5ms × 2 不得截断为零")
                .isEqualTo(Duration.ofMillis(1));
        assertThat(captureRetryBackoff(1, half, minute)).isEqualTo(Duration.ofMillis(1));
        assertThat(captureRetryBackoff(3, half, minute)).isEqualTo(Duration.ofMillis(2));
        assertThat(captureRetryBackoff(3, Duration.ofNanos(750_000), Duration.ofNanos(1_500_000)))
                .as("先封顶 1.5ms，再向上对齐")
                .isEqualTo(Duration.ofMillis(2));
        assertThat(captureRetryBackoff(5, Duration.ofSeconds(10), minute)).isEqualTo(minute);
        assertThat(captureRetryBackoff(Integer.MAX_VALUE - 1, half, minute)).isEqualTo(minute);
    }

    private static Duration captureRetryBackoff(int attempts, Duration initial, Duration max) throws Exception {
        UUID taskId = UUID.randomUUID();
        AtomicBoolean claimed = new AtomicBoolean(false);
        CountDownLatch retryCalled = new CountDownLatch(1);
        DeferXEventCodec codec = new DeferXEventCodec();
        String payload = codec.encode(new TestEvent("backoff"), null);

        FakeWorkerLeaseStore store = new FakeWorkerLeaseStore()
                .onListDueIds(limit -> claimed.get() ? List.of() : List.of(taskId))
                .onClaim((id, token, lease, maxDur) -> {
                    if (!claimed.compareAndSet(false, true)) {
                        return FakeWorkerLeaseStore.refused(DbOperation.CLAIM, id, token, "TEST_UNIT", "claimed");
                    }
                    return FakeWorkerLeaseStore.committed(DbOperation.CLAIM, id, token,
                            new ClaimedRow(id, token, "TEST_UNIT", payload, null, attempts, Integer.MAX_VALUE),
                            "TEST_UNIT");
                })
                .onScheduleRetry((id, token, backoff, lastError) -> {
                    retryCalled.countDown();
                    return FakeWorkerLeaseStore.committed(DbOperation.COMPLETE_RETRY_PENDING, id, token,
                            new RetryWrite(id, Instant.parse("2026-12-28T00:00:01Z")), "TEST_UNIT");
                });

        DeferXEventRegistry registry = new DeferXEventRegistry();
        TestEventListener listener = new TestEventListener(event -> {
            throw new RuntimeException("trigger retry");
        });
        registry.register(new DeferXEventMetadata(
                "TEST_UNIT", TestEvent.class, null, listener, "backoffListener",
                TestEventListener.class.getMethod("onEvent", TestEvent.class), false,
                Integer.MAX_VALUE, initial, max));

        DeferXWorker worker = new DeferXWorker(
                store, registry, newProperties(1, Duration.ofMillis(20), Duration.ofSeconds(1)), codec, null);
        worker.start();
        try {
            assertThat(retryCalled.await(5, TimeUnit.SECONDS)).isTrue();
        } finally {
            worker.stop();
        }
        return store.retryCalls().get(0).backoff();
    }

    @Test
    void shouldNotBusySpinWhenAllCandidatesFailToClaim() throws InterruptedException {
        UUID candidateId = UUID.randomUUID();
        FakeWorkerLeaseStore store = new FakeWorkerLeaseStore()
                .onListDueIds(limit -> List.of(candidateId))
                .onClaim((id, token, lease, max) -> FakeWorkerLeaseStore.failed(
                        DbOperation.CLAIM, id, token, DbOutcomeKind.DB_LOCK_OR_SQL_FAILED,
                        false, new IllegalStateException("simulated lock wait timeout"), "TEST_UNIT"));

        DeferXProperties props = newProperties(1, Duration.ofMillis(100), Duration.ofSeconds(1));
        DeferXWorker worker = new DeferXWorker(
                store, new DeferXEventRegistry(), props, new DeferXEventCodec(), null);
        worker.start();
        try {
            new CountDownLatch(1).await(320, TimeUnit.MILLISECONDS);
        } finally {
            worker.stop();
        }

        assertThat(store.claimCalls().size())
                .as("领取失败不应 0ms 热空转，320ms / 100ms 扫描周期下调用次数应有界")
                .isBetween(1, 8);
        assertThat(store.dueLimits().size()).isBetween(1, 8);
    }

    @Test
    void shouldRunIndependentDbFallbackEvenWhenRedisContinuouslyReturnsCandidates() throws InterruptedException {
        UUID redisCandidate = UUID.randomUUID();
        FakeWorkerLeaseStore store = new FakeWorkerLeaseStore()
                .onListDueIds(limit -> List.of())
                .onClaim((id, token, lease, max) ->
                        FakeWorkerLeaseStore.refused(DbOperation.CLAIM, id, token, "TEST_UNIT", "refused"));
        DeferXRedisIndex alwaysDueRedis = new DeferXRedisIndex() {
            @Override
            public void enqueue(UUID taskId, long executeAtEpochMillis) {
            }

            @Override
            public List<UUID> popDue(long cutoffEpochMillis, int batch) {
                return List.of(redisCandidate);
            }

            @Override
            public void remove(UUID taskId) {
            }
        };

        DeferXProperties props = newProperties(1, Duration.ofMillis(50), Duration.ofSeconds(1));
        DeferXWorker worker = new DeferXWorker(
                store, new DeferXEventRegistry(), props, new DeferXEventCodec(), alwaysDueRedis);
        worker.start();
        try {
            long deadline = System.nanoTime() + Duration.ofSeconds(2).toNanos();
            while (System.nanoTime() < deadline && worker.dbFallbackScanCount() < 1) {
                new CountDownLatch(1).await(20, TimeUnit.MILLISECONDS);
            }
        } finally {
            worker.stop();
        }

        assertThat(worker.redisPopCount())
                .as("Redis 路径应持续弹出候选")
                .isGreaterThanOrEqualTo(1);
        assertThat(worker.dbFallbackScanCount())
                .as("持续 Redis 流量不得饿死独立 DB 兜底扫描")
                .isGreaterThanOrEqualTo(1);
        assertThat(store.dueLimits().size()).isGreaterThanOrEqualTo(1);
    }

    @Test
    void shouldBackOffRedisDiscoveryAndRetryAfterFailureWindow() throws Exception {
        UUID redisCandidate = UUID.randomUUID();
        AtomicInteger redisPopCalls = new AtomicInteger();
        CountDownLatch firstPopFailed = new CountDownLatch(1);
        CountDownLatch halfOpenRetried = new CountDownLatch(1);

        FakeWorkerLeaseStore store = new FakeWorkerLeaseStore()
                .onListDueIds(limit -> List.of())
                .onClaim((id, token, lease, max) ->
                        FakeWorkerLeaseStore.refused(DbOperation.CLAIM, id, token, "TEST_UNIT", "refused"));
        DeferXRedisIndex recoveringRedis = new DeferXRedisIndex() {
            @Override
            public void enqueue(UUID taskId, long executeAtEpochMillis) {
            }

            @Override
            public List<UUID> popDue(long cutoffEpochMillis, int batch) {
                int call = redisPopCalls.incrementAndGet();
                if (call == 1) {
                    firstPopFailed.countDown();
                    throw new IllegalStateException("simulated Redis blackout");
                }
                halfOpenRetried.countDown();
                return List.of(redisCandidate);
            }

            @Override
            public void remove(UUID taskId) {
            }
        };

        // scanInterval=null（Redis 模式默认 10s，offline 回退 1s），确保首次失败后进入 1000ms 退避窗口
        DeferXProperties props = newProperties(1, null, Duration.ZERO);
        DeferXWorker worker = new DeferXWorker(
                store, new DeferXEventRegistry(), props, new DeferXEventCodec(), recoveringRedis);
        worker.start();
        try {
            assertThat(firstPopFailed.await(3, TimeUnit.SECONDS)).isTrue();
            // 退避窗口内主动唤醒，验证 Redis 仍处于退避状态不被高频调用，同时 DB 兜底继续工作
            new CountDownLatch(1).await(200, TimeUnit.MILLISECONDS);
            worker.signalRedisWake();
            new CountDownLatch(1).await(200, TimeUnit.MILLISECONDS);
            assertThat(redisPopCalls.get())
                    .as("Redis 发现失败窗口内不得反复探测 Redis")
                    .isEqualTo(1);
            assertThat(store.dueLimits().size())
                    .as("Redis 退避期间必须持续走 DB 兜底发现")
                    .isGreaterThanOrEqualTo(2);

            // 等待超过 1000ms 退避窗口后应自动半开重试 Redis
            assertThat(halfOpenRetried.await(3, TimeUnit.SECONDS))
                    .as("退避窗口到期后必须进行半开重试恢复 Redis 发现")
                    .isTrue();
            assertThat(redisPopCalls.get()).isGreaterThanOrEqualTo(2);
        } finally {
            worker.stop();
        }
    }

    @Test
    void shouldWaitForInFlightExecutionWithinShutdownTimeoutOnStop() throws Exception {
        UUID taskId = UUID.randomUUID();
        AtomicBoolean claimedOnce = new AtomicBoolean(false);
        AtomicBoolean listenerCompleted = new AtomicBoolean(false);
        CountDownLatch listenerEntered = new CountDownLatch(1);
        DeferXEventCodec codec = new DeferXEventCodec();
        String payload = codec.encode(new TestEvent("ok"), null);

        FakeWorkerLeaseStore store = new FakeWorkerLeaseStore()
                .onListDueIds(limit -> claimedOnce.get() ? List.of() : List.of(taskId))
                .onClaim((id, token, lease, max) -> {
                    if (!claimedOnce.compareAndSet(false, true)) {
                        return FakeWorkerLeaseStore.refused(DbOperation.CLAIM, id, token, "TEST_UNIT", "claimed");
                    }
                    return FakeWorkerLeaseStore.committed(DbOperation.CLAIM, id, token,
                            new ClaimedRow(id, token, "TEST_UNIT", payload, null, 1, 5), "TEST_UNIT");
                });

        SlowListener listener = new SlowListener(listenerEntered, listenerCompleted);
        Method method = SlowListener.class.getMethod("onEvent", TestEvent.class);
        DeferXEventRegistry registry = new DeferXEventRegistry();
        registry.register(new DeferXEventMetadata(
                "TEST_UNIT", TestEvent.class, null, listener, "slowListener", method, false,
                5, Duration.ofSeconds(10), Duration.ofMinutes(1)));

        DeferXProperties props = newProperties(1, Duration.ofSeconds(1), Duration.ofSeconds(2));
        DeferXWorker worker = new DeferXWorker(store, registry, props, codec, null);
        worker.start();

        assertThat(listenerEntered.await(3, TimeUnit.SECONDS))
                .as("等待测试监听进入")
                .isTrue();
        worker.stop();

        assertThat(listenerCompleted.get())
                .as("stop() 必须在 shutdownTimeout 内等待在途执行线程完成")
                .isTrue();
    }

    @Test
    void shouldNotEnterListenerWhenDecodedKeyDoesNotMatchPersistedBusinessKey() throws Exception {
        UUID taskId = UUID.randomUUID();
        AtomicBoolean claimedOnce = new AtomicBoolean(false);
        CountDownLatch claimed = new CountDownLatch(1);
        CountDownLatch listenerEntered = new CountDownLatch(1);
        DeferXEventCodec codec = new DeferXEventCodec();
        DeferXKeyDescriptor key = DeferXKeyDescriptor.forRecordComponent(
                KeyedEvent.class.getRecordComponents()[0], DeferXKeyType.LONG);
        String payload = codec.encode(new KeyedEvent(10001L), key);

        FakeWorkerLeaseStore store = new FakeWorkerLeaseStore()
                .onListDueIds(limit -> claimedOnce.get() ? List.of() : List.of(taskId))
                .onClaim((id, token, lease, max) -> {
                    if (!claimedOnce.compareAndSet(false, true)) {
                        return FakeWorkerLeaseStore.refused(DbOperation.CLAIM, id, token, "C1_KEYED", "claimed");
                    }
                    claimed.countDown();
                    return FakeWorkerLeaseStore.committed(DbOperation.CLAIM, id, token,
                            new ClaimedRow(id, token, "C1_KEYED", payload, "10002", 1, 5), "C1_KEYED");
                });

        KeyedListener listener = new KeyedListener(listenerEntered);
        DeferXEventRegistry registry = new DeferXEventRegistry();
        registry.register(new DeferXEventMetadata(
                "C1_KEYED", KeyedEvent.class, key, listener, "keyedListener",
                KeyedListener.class.getMethod("onEvent", KeyedEvent.class), false,
                5, Duration.ofSeconds(10), Duration.ofMinutes(1)));

        DeferXProperties props = newProperties(1, Duration.ofMillis(50), Duration.ofSeconds(1));
        DeferXWorker worker = new DeferXWorker(store, registry, props, codec, null);
        worker.start();
        try {
            assertThat(claimed.await(2, TimeUnit.SECONDS))
                    .as("任务应已被领取，失败发生在交接而非发现")
                    .isTrue();
            boolean entered = listenerEntered.await(400, TimeUnit.MILLISECONDS);
            assertThat(entered)
                    .as("JSON 键 10001 与任务行 business_key 不一致时不得进入监听")
                    .isFalse();
        } finally {
            worker.stop();
        }
    }

    @Test
    void shouldNotEnterListenerWhenKeylessEventClaimsRowWithPersistedBusinessKey() throws Exception {
        UUID taskId = UUID.randomUUID();
        AtomicBoolean claimedOnce = new AtomicBoolean(false);
        CountDownLatch claimed = new CountDownLatch(1);
        CountDownLatch listenerEntered = new CountDownLatch(1);
        DeferXEventCodec codec = new DeferXEventCodec();
        String payload = codec.encode(new TestEvent("v2"), null);

        FakeWorkerLeaseStore store = new FakeWorkerLeaseStore()
                .onListDueIds(limit -> claimedOnce.get() ? List.of() : List.of(taskId))
                .onClaim((id, token, lease, max) -> {
                    if (!claimedOnce.compareAndSet(false, true)) {
                        return FakeWorkerLeaseStore.refused(DbOperation.CLAIM, id, token, "TEST_UNIT", "claimed");
                    }
                    claimed.countDown();
                    return FakeWorkerLeaseStore.committed(DbOperation.CLAIM, id, token,
                            new ClaimedRow(id, token, "TEST_UNIT", payload, "10001", 1, 5), "TEST_UNIT");
                });

        KeylessListener listener = new KeylessListener(listenerEntered);
        DeferXEventRegistry registry = new DeferXEventRegistry();
        registry.register(new DeferXEventMetadata(
                "TEST_UNIT", TestEvent.class, null, listener, "keylessListener",
                KeylessListener.class.getMethod("onEvent", TestEvent.class), false,
                5, Duration.ofSeconds(10), Duration.ofMinutes(1)));

        DeferXProperties props = newProperties(1, Duration.ofMillis(50), Duration.ofSeconds(1));
        DeferXWorker worker = new DeferXWorker(store, registry, props, codec, null);
        worker.start();
        try {
            assertThat(claimed.await(2, TimeUnit.SECONDS))
                    .as("任务应已被领取，失败发生在无键事件解码复核阶段")
                    .isTrue();
            boolean entered = listenerEntered.await(400, TimeUnit.MILLISECONDS);
            assertThat(entered)
                    .as("事件未声明 @DeferXKey 但任务行存在非空 business_key 时不得进入监听")
                    .isFalse();
        } finally {
            worker.stop();
        }
    }

    @Test
    void shouldNotHandoffLateClaimAfterZeroBudgetStopThenStart() throws Exception {
        UUID taskId = UUID.randomUUID();
        CountDownLatch claimEntered = new CountDownLatch(1);
        CountDownLatch releaseClaim = new CountDownLatch(1);
        CountDownLatch listenerEntered = new CountDownLatch(1);
        AtomicBoolean listed = new AtomicBoolean();
        DeferXEventCodec codec = new DeferXEventCodec();
        String payload = codec.encode(new TestEvent("ok"), null);

        FakeWorkerLeaseStore store = new FakeWorkerLeaseStore()
                .onListDueIds(limit -> listed.compareAndSet(false, true) ? List.of(taskId) : List.of())
                .onClaim((id, token, lease, max) -> {
                    claimEntered.countDown();
                    try {
                        if (!releaseClaim.await(5, TimeUnit.SECONDS)) {
                            throw new IllegalStateException("领取闸门超时");
                        }
                    } catch (InterruptedException ex) {
                        Thread.currentThread().interrupt();
                    }
                    return FakeWorkerLeaseStore.committed(DbOperation.CLAIM, id, token,
                            new ClaimedRow(id, token, "TEST_UNIT", payload, null, 1, 5), "TEST_UNIT");
                });

        HoldListener listener = new HoldListener(listenerEntered, new CountDownLatch(0));
        DeferXEventRegistry registry = new DeferXEventRegistry();
        registry.register(new DeferXEventMetadata(
                "TEST_UNIT", TestEvent.class, null, listener, "holdListener",
                HoldListener.class.getMethod("onTest", TestEvent.class), false,
                5, Duration.ofSeconds(10), Duration.ofMinutes(1)));

        DeferXProperties props = newProperties(1, Duration.ofMillis(50), Duration.ZERO);
        props.getWorker().setRecoveryInterval(Duration.ofHours(1));
        DeferXWorker worker = new DeferXWorker(store, registry, props, codec, null);
        worker.start();
        try {
            assertThat(claimEntered.await(3, TimeUnit.SECONDS))
                    .as("旧领取必须停在提交前")
                    .isTrue();
            worker.stop();
            assertThat(worker.isRunning()).as("零预算 stop 必须先关闸门").isFalse();
            worker.start();
            assertThat(worker.isRunning()).as("同实例必须能再次 start").isTrue();
            releaseClaim.countDown();
            boolean handedOff = listenerEntered.await(400, TimeUnit.MILLISECONDS);
            assertThat(handedOff)
                    .as("零预算 stop 后再 start，旧领取不得跨世代交进新执行池")
                    .isFalse();
        } finally {
            releaseClaim.countDown();
            worker.stop();
        }
    }

    @Test
    void shouldWakeClaimLoopAfterDiscardingStaleGenerationSlot() throws Exception {
        UUID taskA = UUID.randomUUID();
        UUID taskB = UUID.randomUUID();
        CountDownLatch claimAEntered = new CountDownLatch(1);
        CountDownLatch releaseClaimA = new CountDownLatch(1);
        CountDownLatch listenerA = new CountDownLatch(1);
        CountDownLatch listenerB = new CountDownLatch(1);
        AtomicBoolean listedA = new AtomicBoolean();
        AtomicBoolean listedB = new AtomicBoolean();
        DeferXEventCodec codec = new DeferXEventCodec();
        String payloadA = codec.encode(new TestEvent("a"), null);
        String payloadB = codec.encode(new TestEvent("b"), null);

        FakeWorkerLeaseStore store = new FakeWorkerLeaseStore()
                .onListDueIds(limit -> {
                    if (listedA.compareAndSet(false, true)) {
                        return List.of(taskA);
                    }
                    if (listedB.compareAndSet(false, true)) {
                        return List.of(taskB);
                    }
                    return List.of();
                })
                .onClaim((id, token, lease, max) -> {
                    if (taskA.equals(id)) {
                        claimAEntered.countDown();
                        try {
                            if (!releaseClaimA.await(5, TimeUnit.SECONDS)) {
                                throw new IllegalStateException("领取闸门超时");
                            }
                        } catch (InterruptedException ex) {
                            Thread.currentThread().interrupt();
                        }
                    }
                    String payload = taskA.equals(id) ? payloadA : payloadB;
                    return FakeWorkerLeaseStore.committed(DbOperation.CLAIM, id, token,
                            new ClaimedRow(id, token, "TEST_UNIT", payload, null, 1, 5), "TEST_UNIT");
                });

        ValueListener listener = new ValueListener(listenerA, listenerB);
        DeferXEventRegistry registry = new DeferXEventRegistry();
        registry.register(new DeferXEventMetadata(
                "TEST_UNIT", TestEvent.class, null, listener, "valueListener",
                ValueListener.class.getMethod("onTest", TestEvent.class), false,
                5, Duration.ofSeconds(10), Duration.ofMinutes(1)));

        DeferXProperties props = newProperties(1, Duration.ofMillis(50), Duration.ZERO);
        props.getWorker().setRecoveryInterval(Duration.ofHours(1));
        DeferXWorker worker = new DeferXWorker(store, registry, props, codec, null);
        worker.start();
        try {
            assertThat(claimAEntered.await(3, TimeUnit.SECONDS))
                    .as("旧领取必须停在提交前")
                    .isTrue();
            worker.stop();
            worker.start();
            assertThat(awaitClaimLoopParkedOnSignal(Duration.ofSeconds(2)))
                    .as("新循环必须先停在 awaitSignal，再放行旧领取还槽")
                    .isTrue();
            releaseClaimA.countDown();
            assertThat(listenerA.await(400, TimeUnit.MILLISECONDS))
                    .as("旧领取仍不得跨世代交接")
                    .isFalse();
            assertThat(listenerB.await(2, TimeUnit.SECONDS))
                    .as("失配还槽后必须唤醒新循环，使其能领取另一条到期任务")
                    .isTrue();
        } finally {
            releaseClaimA.countDown();
            worker.stop();
        }
    }

    @Test
    void shouldKeepNewerClaimInFlightWhenOlderDecodeFinishesLate() throws Exception {
        UUID taskId = UUID.randomUUID();
        CountDownLatch hold = new CountDownLatch(1);
        CountDownLatch aListenerEntered = new CountDownLatch(1);
        CountDownLatch bListenerEntered = new CountDownLatch(1);
        CountDownLatch renewAfterOldDecode = new CountDownLatch(1);
        BlockingDeserializer.entered = new CountDownLatch(1);
        BlockingDeserializer.release = new CountDownLatch(1);

        DeferXEventCodec codec = new DeferXEventCodec();
        String payloadA = codec.encode(new BlockedEvent("a"), null);
        String payloadB = codec.encode(new TestEvent("b"), null);
        AtomicInteger claimSeq = new AtomicInteger();
        AtomicReference<UUID> tokenA = new AtomicReference<>();
        AtomicReference<UUID> tokenB = new AtomicReference<>();
        List<UUID> renewTokensAfterBothEntered = new CopyOnWriteArrayList<>();

        FakeWorkerLeaseStore store = new FakeWorkerLeaseStore()
                .onListDueIds(limit -> {
                    int step = claimSeq.get();
                    if (step == 0) {
                        return List.of(taskId);
                    }
                    // 等旧领取卡在解码后再吐出同任务的新领取
                    if (step == 1 && BlockingDeserializer.entered.getCount() == 0) {
                        return List.of(taskId);
                    }
                    return List.of();
                })
                .onClaim((id, token, lease, max) -> {
                    int seq = claimSeq.incrementAndGet();
                    if (seq == 1) {
                        tokenA.set(token);
                        return FakeWorkerLeaseStore.committed(DbOperation.CLAIM, id, token,
                                new ClaimedRow(id, token, "TEST_BLOCKED", payloadA, null, 1, 5), "TEST_BLOCKED");
                    }
                    if (seq == 2) {
                        tokenB.set(token);
                        return FakeWorkerLeaseStore.committed(DbOperation.CLAIM, id, token,
                                new ClaimedRow(id, token, "TEST_UNIT", payloadB, null, 2, 5), "TEST_UNIT");
                    }
                    return FakeWorkerLeaseStore.refused(DbOperation.CLAIM, id, token, "TEST_UNIT", "done");
                })
                .onRenewLease((id, token, lease) -> {
                    if (aListenerEntered.getCount() == 0 && bListenerEntered.getCount() == 0) {
                        renewTokensAfterBothEntered.add(token);
                        renewAfterOldDecode.countDown();
                    }
                    return FakeWorkerLeaseStore.committed(DbOperation.RENEW, id, token, Boolean.TRUE, "TEST_UNIT");
                });

        HoldListener blockedListener = new HoldListener(aListenerEntered, hold);
        HoldListener fastListener = new HoldListener(bListenerEntered, hold);
        DeferXEventRegistry registry = new DeferXEventRegistry();
        registry.register(new DeferXEventMetadata(
                "TEST_BLOCKED", BlockedEvent.class, null, blockedListener, "blockedListener",
                HoldListener.class.getMethod("onBlocked", BlockedEvent.class), false,
                5, Duration.ofSeconds(10), Duration.ofMinutes(1)));
        registry.register(new DeferXEventMetadata(
                "TEST_UNIT", TestEvent.class, null, fastListener, "fastListener",
                HoldListener.class.getMethod("onTest", TestEvent.class), false,
                5, Duration.ofSeconds(10), Duration.ofMinutes(1)));

        DeferXProperties props = newProperties(2, Duration.ofMillis(30), Duration.ofSeconds(2));
        props.getExecution().setRenewInterval(Duration.ofMillis(35));
        DeferXWorker worker = new DeferXWorker(store, registry, props, codec, null);
        worker.start();
        try {
            assertThat(BlockingDeserializer.entered.await(3, TimeUnit.SECONDS))
                    .as("旧领取必须停在解码")
                    .isTrue();
            assertThat(bListenerEntered.await(3, TimeUnit.SECONDS))
                    .as("新领取必须完成解码并进入监听")
                    .isTrue();

            BlockingDeserializer.release.countDown();
            assertThat(aListenerEntered.await(3, TimeUnit.SECONDS))
                    .as("旧领取解码结束后进入监听")
                    .isTrue();
            assertThat(renewAfterOldDecode.await(3, TimeUnit.SECONDS))
                    .as("两个领取均进入监听后应继续观测到新领取续租")
                    .isTrue();
            assertThat(renewTokensAfterBothEntered)
                    .as("旧领取迟到解码不得覆盖新领取的在途续租表项，续租 token 必须始终是新 tokenB")
                    .isNotEmpty()
                    .containsOnly(tokenB.get())
                    .doesNotContain(tokenA.get());
        } finally {
            BlockingDeserializer.release.countDown();
            hold.countDown();
            worker.stop();
        }
    }

    @Test
    void shouldRenewUnblockedTaskWhileSiblingRenewWaitsOnRowLock() throws Exception {
        UUID taskA = UUID.randomUUID();
        UUID taskB = UUID.randomUUID();
        CountDownLatch listenersEntered = new CountDownLatch(2);
        CountDownLatch holdListeners = new CountDownLatch(1);
        CountDownLatch aRenewBlocked = new CountDownLatch(1);
        CountDownLatch releaseALock = new CountDownLatch(1);
        AtomicInteger bRenewsWhileABlocked = new AtomicInteger();
        AtomicBoolean listed = new AtomicBoolean();
        DeferXEventCodec codec = new DeferXEventCodec();
        String payload = codec.encode(new TestEvent("ok"), null);

        FakeWorkerLeaseStore store = new FakeWorkerLeaseStore()
                .onListDueIds(limit -> listed.compareAndSet(false, true) ? List.of(taskA, taskB) : List.of())
                .onClaim((id, token, lease, max) -> FakeWorkerLeaseStore.committed(DbOperation.CLAIM, id, token,
                        new ClaimedRow(id, token, "TEST_UNIT", payload, null, 1, 5), "TEST_UNIT"))
                .onRenewLease((id, token, lease) -> {
                    if (taskA.equals(id) && listenersEntered.getCount() == 0) {
                        aRenewBlocked.countDown();
                        try {
                            releaseALock.await(5, TimeUnit.SECONDS);
                        } catch (InterruptedException ex) {
                            Thread.currentThread().interrupt();
                        }
                    }
                    if (taskB.equals(id) && aRenewBlocked.getCount() == 0) {
                        bRenewsWhileABlocked.incrementAndGet();
                    }
                    return FakeWorkerLeaseStore.committed(DbOperation.RENEW, id, token, Boolean.TRUE, "TEST_UNIT");
                });

        HoldListener listener = new HoldListener(listenersEntered, holdListeners);
        DeferXEventRegistry registry = new DeferXEventRegistry();
        registry.register(new DeferXEventMetadata(
                "TEST_UNIT", TestEvent.class, null, listener, "holdListener",
                HoldListener.class.getMethod("onTest", TestEvent.class), false,
                5, Duration.ofSeconds(10), Duration.ofMinutes(1)));

        DeferXProperties props = newProperties(2, Duration.ofSeconds(1), Duration.ofSeconds(2));
        props.getWorker().setRecoveryInterval(Duration.ofHours(1));
        props.getExecution().setRenewInterval(Duration.ofMillis(40));
        props.getExecution().setLeaseDuration(Duration.ofSeconds(30));
        DeferXWorker worker = new DeferXWorker(store, registry, props, codec, null);
        worker.start();
        try {
            assertThat(listenersEntered.await(3, TimeUnit.SECONDS))
                    .as("两个任务都必须进入监听")
                    .isTrue();
            assertThat(aRenewBlocked.await(3, TimeUnit.SECONDS))
                    .as("任务 A 的续租必须进入阻塞")
                    .isTrue();
            long deadline = System.nanoTime() + Duration.ofMillis(400).toNanos();
            while (System.nanoTime() < deadline && bRenewsWhileABlocked.get() < 1) {
                new CountDownLatch(1).await(20, TimeUnit.MILLISECONDS);
            }
            assertThat(bRenewsWhileABlocked.get())
                    .as("A 的续租阻塞不得阻止 B 取得续租机会")
                    .isGreaterThanOrEqualTo(1);
        } finally {
            releaseALock.countDown();
            holdListeners.countDown();
            worker.stop();
        }
    }

    /** 双向 cause 合法；首条任务必须完成回写并释放唯一执行槽，不能依赖过期恢复。 */
    @Test
    void shouldWriteRetryAndReleaseOnlySlotAfterCyclicCause() throws Exception {
        UUID first = UUID.randomUUID();
        UUID second = UUID.randomUUID();
        AtomicInteger scans = new AtomicInteger();
        AtomicReference<UUID> firstToken = new AtomicReference<>();
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch retryWritten = new CountDownLatch(1);
        CountDownLatch next = new CountDownLatch(1);
        DeferXEventCodec codec = new DeferXEventCodec();
        CyclicFailureListener listener = new CyclicFailureListener(entered, next);

        FakeWorkerLeaseStore store = new FakeWorkerLeaseStore()
                .onListDueIds(limit -> switch (scans.getAndIncrement()) {
                    case 0 -> List.of(first);
                    case 1 -> List.of(second);
                    default -> List.of();
                })
                .onClaim((id, token, lease, max) -> {
                    if (first.equals(id)) {
                        firstToken.set(token);
                    }
                    String payload = codec.encode(new TestEvent(first.equals(id) ? "a" : "b"), null);
                    return FakeWorkerLeaseStore.committed(DbOperation.CLAIM, id, token,
                            new ClaimedRow(id, token, "TEST_UNIT", payload, null, 1, 5), "TEST_UNIT");
                })
                .onScheduleRetry((id, token, backoff, lastError) -> {
                    if (first.equals(id)) {
                        retryWritten.countDown();
                    }
                    return FakeWorkerLeaseStore.committed(DbOperation.COMPLETE_RETRY_PENDING, id, token,
                            new RetryWrite(id, Instant.parse("2026-12-28T00:00:10Z")), "TEST_UNIT");
                });

        DeferXEventRegistry registry = new DeferXEventRegistry();
        registry.register(new DeferXEventMetadata(
                "TEST_UNIT", TestEvent.class, null, listener, "cyclicFailureListener",
                CyclicFailureListener.class.getMethod("onTest", TestEvent.class), false,
                5, Duration.ofSeconds(10), Duration.ofMinutes(1)));
        DeferXProperties props = newProperties(1, Duration.ofMillis(50), Duration.ZERO);
        props.getWorker().setRecoveryInterval(Duration.ofHours(1));
        DeferXWorker worker = new DeferXWorker(store, registry, props, codec, null);
        worker.start();
        try {
            assertThat(entered.await(3, TimeUnit.SECONDS)).as("首条任务进入异常监听").isTrue();
            assertThat(retryWritten.await(2, TimeUnit.SECONDS)).as("环形 cause 应按普通失败写回 PENDING").isTrue();
            assertThat(next.await(2, TimeUnit.SECONDS)).as("单槽 Worker 应继续执行下一条任务").isTrue();
        } finally {
            worker.stop();
        }
        assertThat(store.retryCalls()).singleElement().satisfies(call -> {
            assertThat(call.taskId()).isEqualTo(first);
            assertThat(call.claimToken()).isEqualTo(firstToken.get());
            assertThat(call.lastError()).startsWith("LISTENER:");
        });
    }

    @Test
    void shouldShuffleOnlyRemainingCandidatesDeterministicallyOnContention() {
        List<UUID> original = new ArrayList<>();
        for (int i = 0; i < 8; i++) {
            original.add(new UUID(0L, i));
        }
        List<UUID> expectedTail = new ArrayList<>(original.subList(1, original.size()));
        Collections.shuffle(expectedTail, new Random(42L));

        List<UUID> actual = new ArrayList<>(original);
        DeferXWorker.shuffleRemainingAfterIndex(actual, 0, new Random(42L));

        assertThat(actual.get(0)).isEqualTo(original.get(0));
        assertThat(actual.subList(1, actual.size())).containsExactlyElementsOf(expectedTail);
        assertThat(actual.subList(1, actual.size()))
                .as("固定种子下应真正打散剩余候选且不丢失或重复任何 ID")
                .isNotEqualTo(original.subList(1, original.size()));

        List<UUID> shortList = new ArrayList<>(List.of(original.get(0), original.get(1)));
        DeferXWorker.shuffleRemainingAfterIndex(shortList, 0, new Random(42L));
        assertThat(shortList).containsExactly(original.get(0), original.get(1));
    }

    /**
     * 轮询直到领取循环线程栈停在 {@code awaitSignal}，锁住「新世代已满载等槽」再放行旧领取。
     */
    private static boolean awaitClaimLoopParkedOnSignal(Duration timeout) throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            for (var entry : Thread.getAllStackTraces().entrySet()) {
                Thread thread = entry.getKey();
                if (!"deferx-worker".equals(thread.getName()) || !thread.isAlive()) {
                    continue;
                }
                for (StackTraceElement frame : entry.getValue()) {
                    if (DeferXWorker.class.getName().equals(frame.getClassName())
                            && "awaitSignal".equals(frame.getMethodName())) {
                        return true;
                    }
                }
            }
            new CountDownLatch(1).await(10, TimeUnit.MILLISECONDS);
        }
        return false;
    }

    private static DeferXProperties newProperties(int concurrency, Duration scanInterval, Duration shutdownTimeout) {
        DeferXProperties props = new DeferXProperties();
        props.getWorker().setConcurrency(concurrency);
        props.getWorker().setScanInterval(scanInterval);
        props.getWorker().setShutdownTimeout(shutdownTimeout);
        return props;
    }

    private static DeferXEventRegistry registryForTestEvent(java.util.function.Consumer<TestEvent> handler)
            throws Exception {
        TestEventListener bean = new TestEventListener(handler);
        DeferXEventRegistry registry = new DeferXEventRegistry();
        registry.register(new DeferXEventMetadata(
                "TEST_UNIT", TestEvent.class, null, bean, "testEventListener",
                TestEventListener.class.getMethod("onEvent", TestEvent.class), false,
                5, Duration.ofSeconds(10), Duration.ofMinutes(1)));
        return registry;
    }

    @DeferXType("TEST_UNIT")
    record TestEvent(String value) {
    }

    @DeferXType("C1_KEYED")
    record KeyedEvent(@DeferXKey Long orderId) {
    }

    public static class TestEventListener {
        private final java.util.function.Consumer<TestEvent> handler;

        TestEventListener(java.util.function.Consumer<TestEvent> handler) {
            this.handler = handler;
        }

        @DeferXListener
        public void onEvent(TestEvent event) {
            handler.accept(event);
        }
    }

    public static class KeyedListener {
        private final CountDownLatch entered;

        KeyedListener(CountDownLatch entered) {
            this.entered = entered;
        }

        @DeferXListener
        public void onEvent(KeyedEvent event) {
            entered.countDown();
        }
    }

    public static class KeylessListener {
        private final CountDownLatch entered;

        KeylessListener(CountDownLatch entered) {
            this.entered = entered;
        }

        @DeferXListener
        public void onEvent(TestEvent event) {
            entered.countDown();
        }
    }

    public static class SlowListener {
        private final CountDownLatch entered;
        private final AtomicBoolean completed;

        SlowListener(CountDownLatch entered, AtomicBoolean completed) {
            this.entered = entered;
            this.completed = completed;
        }

        @DeferXListener
        public void onEvent(TestEvent event) {
            entered.countDown();
            try {
                new CountDownLatch(1).await(250, TimeUnit.MILLISECONDS);
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
            }
            completed.set(true);
        }
    }

    public static class CyclicFailureListener {
        private final CountDownLatch entered;
        private final CountDownLatch next;

        CyclicFailureListener(CountDownLatch entered, CountDownLatch next) {
            this.entered = entered;
            this.next = next;
        }

        @DeferXListener
        public void onTest(TestEvent event) {
            if ("a".equals(event.value())) {
                RuntimeException first = new RuntimeException("first");
                first.initCause(new RuntimeException("second", first));
                entered.countDown();
                throw first;
            }
            next.countDown();
        }
    }

    public static class ValueListener {
        private final CountDownLatch aEntered;
        private final CountDownLatch bEntered;

        ValueListener(CountDownLatch aEntered, CountDownLatch bEntered) {
            this.aEntered = aEntered;
            this.bEntered = bEntered;
        }

        @DeferXListener
        public void onTest(TestEvent event) {
            if ("a".equals(event.value())) {
                aEntered.countDown();
            } else if ("b".equals(event.value())) {
                bEntered.countDown();
            }
        }
    }

    public static class HoldListener {
        private final CountDownLatch entered;
        private final CountDownLatch hold;

        HoldListener(CountDownLatch entered, CountDownLatch hold) {
            this.entered = entered;
            this.hold = hold;
        }

        @DeferXListener
        public void onTest(TestEvent event) {
            awaitHold();
        }

        @DeferXListener
        public void onBlocked(BlockedEvent event) {
            awaitHold();
        }

        private void awaitHold() {
            entered.countDown();
            try {
                if (!hold.await(5, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("监听闸门超时");
                }
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
            }
        }
    }

    @DeferXType("TEST_BLOCKED")
    @JsonDeserialize(using = BlockingDeserializer.class)
    record BlockedEvent(String value) {
    }

    public static final class BlockingDeserializer extends JsonDeserializer<BlockedEvent> {
        static volatile CountDownLatch entered = new CountDownLatch(1);
        static volatile CountDownLatch release = new CountDownLatch(1);

        @Override
        public BlockedEvent deserialize(JsonParser p, DeserializationContext ctxt) throws IOException {
            entered.countDown();
            try {
                if (!release.await(5, TimeUnit.SECONDS)) {
                    throw new IOException("解码闸门超时");
                }
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                throw new IOException("解码闸门中断", ex);
            }
            ctxt.readTree(p);
            return new BlockedEvent("ok");
        }
    }
}
