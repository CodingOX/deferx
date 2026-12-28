package io.github.codingox.deferx.internal.worker;

import io.github.codingox.deferx.autoconfigure.DeferXProperties;
import io.github.codingox.deferx.internal.event.DeferXEventCodec;
import io.github.codingox.deferx.internal.event.DeferXEventRegistry;
import io.github.codingox.deferx.internal.redis.DeferXRedisIndex;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.ClaimStageEvent;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.DbOperation;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.DbOutcomeKind;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.DiscoveryEvent;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.DiscoverySource;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.HandoffEvent;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.HandoffOutcome;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.ListenerEvent;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.ListenerOutcome;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.WritebackEvent;
import io.github.codingox.deferx.internal.worker.WorkerLeaseStore.ClaimedRow;
import org.junit.jupiter.api.Test;

import java.lang.reflect.RecordComponent;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 工单 #14 切片 1 L1 单元测试：验证五阶段事件、低基数聚合键、跳过交接耗时语义、
 * {@code REDIS_HEAD_DUE} 截断归因与观察者异常隔离。
 *
 * @author CodingOX
 * @since 2026-12-24
 */
class DeferXWorkerC3ObservabilityUnitTest {

    private static final Set<String> FORBIDDEN_HIGH_CARDINALITY_FIELDS = Set.of(
            "taskId", "claimToken", "businessKey", "payload", "remark", "lastError", "error", "detail"
    );

    @Test
    void shouldKeepLowCardinalityKeysFreeOfHighCardinalityFields() {
        List<Class<?>> counterKeyTypes = List.of(
                WorkerObservability.ClaimCounterKey.class,
                WorkerObservability.HandoffCounterKey.class,
                WorkerObservability.ListenerCounterKey.class,
                WorkerObservability.WritebackCounterKey.class,
                WorkerObservability.TerminalFailureCounterKey.class
        );
        for (Class<?> keyType : counterKeyTypes) {
            assertThat(keyType.isRecord()).as("%s 应为低基数 record 键", keyType.getSimpleName()).isTrue();
            for (RecordComponent component : keyType.getRecordComponents()) {
                assertThat(FORBIDDEN_HIGH_CARDINALITY_FIELDS)
                        .as("低基数聚合键 %s 禁止包含高基数字段 %s", keyType.getSimpleName(), component.getName())
                        .doesNotContain(component.getName());
            }
        }
        WorkerObservability obs = new WorkerObservability();
        WorkerObservability.Snapshot snap = obs.snapshot();
        assertThat(snap.scheduledToFinishedStats().count()).isZero();
        assertThat(snap.listenerDurationStats().count()).isZero();
    }

    @Test
    void shouldRecordDiscoverySourceIncludingUnknownAndNullDurationOnSkippedHandoff() throws Exception {
        UUID taskId = UUID.randomUUID();
        AtomicBoolean claimed = new AtomicBoolean(false);
        CountDownLatch writebackRecorded = new CountDownLatch(1);
        List<DiscoveryEvent> discoveries = new CopyOnWriteArrayList<>();
        List<ClaimStageEvent> claims = new CopyOnWriteArrayList<>();
        List<HandoffEvent> handoffs = new CopyOnWriteArrayList<>();
        List<ListenerEvent> listeners = new CopyOnWriteArrayList<>();
        List<WritebackEvent> writebacks = new CopyOnWriteArrayList<>();

        FakeWorkerLeaseStore store = new FakeWorkerLeaseStore()
                .onListDueIds(limit -> claimed.get() ? List.of() : List.of(taskId))
                .onClaim((id, token, lease, max) -> {
                    if (!claimed.compareAndSet(false, true)) {
                        return FakeWorkerLeaseStore.refused(
                                DbOperation.CLAIM, id, token, "UNKNOWN_ROUTE_EVENT", "claimed");
                    }
                    return FakeWorkerLeaseStore.committed(DbOperation.CLAIM, id, token,
                            new ClaimedRow(id, token, "UNKNOWN_ROUTE_EVENT", "{\"v\":1}", null, 1, 5),
                            "UNKNOWN_ROUTE_EVENT");
                });

        DeferXProperties props = newProperties();
        props.getWorker().setScanInterval(Duration.ofMillis(30));
        DeferXWorker worker = new DeferXWorker(
                store, new DeferXEventRegistry(), props, new DeferXEventCodec(), null);
        worker.setDiagnosticObserver(new WorkerDiagnostics.WorkerDiagnosticObserver() {
            @Override
            public void onDiscovery(DiscoveryEvent event) {
                discoveries.add(event);
            }

            @Override
            public void onClaimStage(ClaimStageEvent event) {
                claims.add(event);
            }

            @Override
            public void onHandoff(HandoffEvent event) {
                handoffs.add(event);
            }

            @Override
            public void onListener(ListenerEvent event) {
                listeners.add(event);
            }

            @Override
            public void onWriteback(WritebackEvent event) {
                writebacks.add(event);
                writebackRecorded.countDown();
            }
        });

        worker.start();
        try {
            assertThat(writebackRecorded.await(5, TimeUnit.SECONDS)).isTrue();
        } finally {
            worker.stop();
        }

        assertThat(discoveries).anySatisfy(d -> assertThat(d.discoverySource()).isEqualTo(DiscoverySource.DB));
        assertThat(claims).singleElement().satisfies(c -> {
            assertThat(c.discoverySource()).isEqualTo(DiscoverySource.DB);
            assertThat(c.discoveredAtNanos()).isNotNull();
            assertThat(c.discoveryToClaimWaitNanos()).isNotNull().isGreaterThanOrEqualTo(0L);
        });
        assertThat(handoffs).singleElement().satisfies(h -> {
            assertThat(h.outcome()).isEqualTo(HandoffOutcome.SKIPPED_ROUTE_MISSING);
            assertThat(h.discoverySource()).isEqualTo(DiscoverySource.DB);
            assertThat(h.durationNanos()).isNull();
        });
        assertThat(listeners).isEmpty();
        assertThat(writebacks).singleElement().satisfies(w -> {
            assertThat(w.operation()).isEqualTo(DbOperation.COMPLETE_RETRY_PENDING);
            assertThat(w.attemptIndex()).isEqualTo(1);
            assertThat(w.outcome()).isEqualTo(DbOutcomeKind.COMMITTED);
        });

        WorkerObservability.Snapshot snap = worker.observabilitySnapshot();
        assertThat(snap.handoffCounts().get(
                new WorkerObservability.HandoffCounterKey("UNKNOWN_ROUTE_EVENT", HandoffOutcome.SKIPPED_ROUTE_MISSING)))
                .isEqualTo(1L);
        assertThat(snap.listenerDurationStats().count()).isZero();
        assertThat(snap.writebackCounts().get(
                new WorkerObservability.WritebackCounterKey(
                        "UNKNOWN_ROUTE_EVENT", DbOperation.COMPLETE_RETRY_PENDING, DbOutcomeKind.COMMITTED)))
                .isEqualTo(1L);

        // 通过 WorkerObservability 验证 UNKNOWN 发现来源可独立计数
        WorkerObservability obs = new WorkerObservability();
        obs.emitDiscovery(new DiscoveryEvent("db", 1, 1, 1, 0, List.of(), DiscoverySource.UNKNOWN, 1L));
        obs.emitDiscovery(new DiscoveryEvent("db", 1, 1, 1, 0, List.of(), null, 2L));
        assertThat(obs.snapshot().discoveryCounts().get(DiscoverySource.UNKNOWN)).isEqualTo(2L);
    }

    @Test
    void shouldRecordEmptyRedisDiscoveryBeforeDbFallback() throws Exception {
        CountDownLatch idleEntered = new CountDownLatch(1);
        List<DiscoveryEvent> discoveries = new CopyOnWriteArrayList<>();
        DeferXProperties props = newProperties();
        // 首轮 Redis 空查转入 DB 兜底后即进入等待，由诊断回调结束用例，无需等待扫描周期。
        props.getWorker().setScanInterval(Duration.ofMinutes(1));
        DeferXRedisIndex emptyRedis = new DeferXRedisIndex() {
            @Override
            public void enqueue(UUID taskId, long executeAtEpochMillis) {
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
        DeferXWorker worker = new DeferXWorker(new FakeWorkerLeaseStore(),
                new DeferXEventRegistry(), props, new DeferXEventCodec(), emptyRedis);
        worker.setDiagnosticObserver(new WorkerDiagnostics.WorkerDiagnosticObserver() {
            @Override
            public void onDiscovery(DiscoveryEvent event) {
                discoveries.add(event);
            }

            @Override
            public void onIdleWaitEntered(long waitMillis, int availableSlots) {
                idleEntered.countDown();
            }
        });

        worker.start();
        try {
            assertThat(idleEntered.await(5, TimeUnit.SECONDS)).isTrue();
        } finally {
            worker.stop();
        }

        assertThat(discoveries).extracting(DiscoveryEvent::source)
                .containsExactly("redis", "db-fallback");
        assertThat(discoveries).extracting(DiscoveryEvent::discoverySource)
                .containsExactly(DiscoverySource.REDIS_WAKE_OR_RECHECK, DiscoverySource.DB_FALLBACK);
        assertThat(discoveries).allSatisfy(event -> {
            assertThat(event.returnedCount()).isZero();
            assertThat(event.candidateIds()).isEmpty();
            assertThat(event.discoveredAtNanos()).isNotNull();
        });
        assertThat(worker.observabilitySnapshot().discoveryCounts())
                .containsEntry(DiscoverySource.REDIS_WAKE_OR_RECHECK, 1L)
                .containsEntry(DiscoverySource.DB_FALLBACK, 1L);
    }

    @Test
    void shouldNotLabelTruncatedHeadWaitAsRedisHeadDue() throws Exception {
        CountDownLatch truncatedIdleExited = new CountDownLatch(1);
        CountDownLatch redisDiscoveryAfterIdle = new CountDownLatch(1);
        List<DiscoveryEvent> postIdleRedisDiscoveries = new CopyOnWriteArrayList<>();

        DeferXProperties props = newProperties();
        props.getWorker().setScanInterval(Duration.ofMillis(80));
        DeferXRedisIndex farFutureHeadRedis = new DeferXRedisIndex() {
            @Override
            public void enqueue(UUID taskId, long executeAtEpochMillis) {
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
                // 队头远在 5s 后，超过 scanInterval(80ms)，等待将被兜底扫描周期截断
                return System.currentTimeMillis() + 5_000L;
            }
        };

        FakeWorkerLeaseStore store = new FakeWorkerLeaseStore();
        DeferXWorker worker = new DeferXWorker(
                store, new DeferXEventRegistry(), props, new DeferXEventCodec(), farFutureHeadRedis);
        worker.setDiagnosticObserver(new WorkerDiagnostics.WorkerDiagnosticObserver() {
            @Override
            public void onIdleWaitExited(String wakeReason, long elapsedNanos) {
                if ("SCAN_TIMEOUT".equals(wakeReason)) {
                    truncatedIdleExited.countDown();
                }
            }

            @Override
            public void onDiscovery(DiscoveryEvent event) {
                if (truncatedIdleExited.getCount() == 0 && "redis".equals(event.source())) {
                    postIdleRedisDiscoveries.add(event);
                    redisDiscoveryAfterIdle.countDown();
                }
            }
        });

        worker.start();
        try {
            assertThat(truncatedIdleExited.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(redisDiscoveryAfterIdle.await(5, TimeUnit.SECONDS)).isTrue();
        } finally {
            worker.stop();
        }

        assertThat(postIdleRedisDiscoveries.get(0).discoverySource())
                .as("被兜底周期截断醒来后绝不得误标为 REDIS_HEAD_DUE")
                .isEqualTo(DiscoverySource.UNKNOWN);
    }

    @Test
    void shouldClearStaleRedisHeadDueOnFallbackHitAndNotifyBeforeFallbackRedisPop() throws Exception {
        UUID dueId = UUID.randomUUID();
        AtomicInteger dbFallbackCalls = new AtomicInteger();
        List<String> beforeDiscoverSources = new CopyOnWriteArrayList<>();
        List<DiscoveryEvent> redisDiscoveries = new CopyOnWriteArrayList<>();
        CountDownLatch fallbackEmptyThenRedisDone = new CountDownLatch(1);
        AtomicBoolean sawFallbackHit = new AtomicBoolean(false);
        AtomicBoolean sawFallbackEmptyThenRedis = new AtomicBoolean(false);

        FakeWorkerLeaseStore store = new FakeWorkerLeaseStore()
                .onListDueIds(limit -> {
                    int call = dbFallbackCalls.incrementAndGet();
                    // 第一次周期 db-fallback 命中非空，第二次查空以触发 db-fallback -> redis 连续回调
                    if (call == 2) {
                        return List.of(dueId);
                    }
                    return List.of();
                })
                .onClaim((id, token, lease, max) ->
                        FakeWorkerLeaseStore.refused(DbOperation.CLAIM, id, token, "ORDER_TIMEOUT", "refused"));

        DeferXRedisIndex redisIndex = new DeferXRedisIndex() {
            @Override
            public void enqueue(UUID taskId, long executeAtEpochMillis) {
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
                // 队头在 40ms 后（<= scanInterval=120ms），构造一次 REDIS_HEAD_DUE 唤醒机会
                return System.currentTimeMillis() + 40L;
            }
        };

        DeferXProperties props = newProperties();
        props.getWorker().setScanInterval(Duration.ofMillis(120));
        DeferXWorker worker = new DeferXWorker(
                store, new DeferXEventRegistry(), props, new DeferXEventCodec(), redisIndex);
        worker.setDiagnosticObserver(new WorkerDiagnostics.WorkerDiagnosticObserver() {
            @Override
            public void onBeforeDiscover(String source, int reserved) {
                beforeDiscoverSources.add(source);
                int size = beforeDiscoverSources.size();
                if (size >= 2
                        && "db-fallback".equals(beforeDiscoverSources.get(size - 2))
                        && "redis".equals(beforeDiscoverSources.get(size - 1))
                        && sawFallbackHit.get()) {
                    sawFallbackEmptyThenRedis.set(true);
                    fallbackEmptyThenRedisDone.countDown();
                }
            }

            @Override
            public void onDiscovery(DiscoveryEvent event) {
                if ("db-fallback".equals(event.source()) && event.returnedCount() > 0) {
                    sawFallbackHit.set(true);
                }
                if ("redis".equals(event.source()) && sawFallbackHit.get()) {
                    redisDiscoveries.add(event);
                }
            }
        });

        worker.start();
        try {
            assertThat(fallbackEmptyThenRedisDone.await(5, TimeUnit.SECONDS))
                    .as("周期 db-fallback 命中后再查空转入 popFromRedis 时，应顺序触发 db-fallback -> redis")
                    .isTrue();
        } finally {
            worker.stop();
        }

        assertThat(sawFallbackHit.get()).isTrue();
        assertThat(sawFallbackEmptyThenRedis.get()).isTrue();
        assertThat(redisDiscoveries).isNotEmpty();
    }

    @Test
    void shouldAggregateListenerOnlyAfterExitAndIgnoreNullDurationOnSkippedHandoff() {
        WorkerObservability obs = new WorkerObservability();
        UUID taskId = UUID.randomUUID();
        UUID token = UUID.randomUUID();

        obs.emitHandoff(new HandoffEvent(
                taskId, token, "ORDER_TIMEOUT", DiscoverySource.DB, HandoffOutcome.SKIPPED_DECODE_FAILED, null));
        obs.emitHandoff(new HandoffEvent(
                taskId, token, "ORDER_TIMEOUT", DiscoverySource.DB, HandoffOutcome.SKIPPED_OWNERSHIP_LOST, null));
        obs.emitHandoff(new HandoffEvent(
                taskId, token, "ORDER_TIMEOUT", DiscoverySource.DB, HandoffOutcome.SKIPPED_SHUTDOWN, null));

        // 模拟领取阶段事件（无监听退出事件）
        obs.emitClaimStage(new ClaimStageEvent(
                taskId, token, "ORDER_TIMEOUT", DiscoverySource.DB, 100L, 20L,
                DbOutcomeKind.COMMITTED, 500L, Instant.parse("2026-12-24T00:00:00Z"),
                Instant.parse("2026-12-24T00:00:01Z"), 1000L, null));

        WorkerObservability.Snapshot beforeExit = obs.snapshot();
        assertThat(beforeExit.claimCounts().get(
                new WorkerObservability.ClaimCounterKey(
                        "ORDER_TIMEOUT", DiscoverySource.DB, DbOutcomeKind.COMMITTED)))
                .isEqualTo(1L);
        assertThat(beforeExit.listenerDurationStats().count())
                .as("监听尚未退出时不得生成任何完成样本")
                .isZero();
        assertThat(beforeExit.listenerCounts()).isEmpty();

        // 监听实际退出后才累计
        obs.emitListener(new ListenerEvent(
                taskId, token, "ORDER_TIMEOUT", 1, 3, ListenerOutcome.SUCCESS, 12_000_000L));
        obs.emitListener(new ListenerEvent(
                taskId, token, "ORDER_TIMEOUT", 2, 3, ListenerOutcome.EXCEPTION, 28_000_000L));

        WorkerObservability.Snapshot afterExit = obs.snapshot();
        assertThat(afterExit.listenerDurationStats().count()).isEqualTo(2L);
        assertThat(afterExit.listenerDurationStats().minNanos()).isEqualTo(12_000_000L);
        assertThat(afterExit.listenerDurationStats().maxNanos()).isEqualTo(28_000_000L);
        assertThat(afterExit.listenerDurationStats().totalNanos()).isEqualTo(40_000_000L);
    }

    @Test
    void shouldIsolateObserverAndObservabilityExceptionsOnNewCallbacks() throws Exception {
        UUID task1 = UUID.randomUUID();
        UUID task2 = UUID.randomUUID();
        AtomicInteger claimedCount = new AtomicInteger();
        CountDownLatch twoWritebacksCommitted = new CountDownLatch(2);

        FakeWorkerLeaseStore store = new FakeWorkerLeaseStore()
                .onListDueIds(limit -> {
                    int n = claimedCount.get();
                    if (n == 0) {
                        return List.of(task1);
                    }
                    if (n == 1) {
                        return List.of(task2);
                    }
                    return List.of();
                })
                .onClaim((id, token, lease, max) -> {
                    int n = claimedCount.incrementAndGet();
                    if (n > 2) {
                        return FakeWorkerLeaseStore.refused(DbOperation.CLAIM, id, token, "UNKNOWN_EVENT", "done");
                    }
                    return FakeWorkerLeaseStore.committed(DbOperation.CLAIM, id, token,
                            new ClaimedRow(id, token, "UNKNOWN_EVENT", "{\"v\":1}", null, 1, 5),
                            "UNKNOWN_EVENT");
                })
                .onScheduleRetry((id, token, backoff, err) -> {
                    twoWritebacksCommitted.countDown();
                    return FakeWorkerLeaseStore.committed(DbOperation.COMPLETE_RETRY_PENDING, id, token,
                            new WorkerLeaseStore.RetryWrite(id, Instant.parse("2026-12-24T00:00:10Z")),
                            "UNKNOWN_EVENT");
                });

        DeferXProperties props = newProperties();
        props.getWorker().setConcurrency(1);
        props.getWorker().setScanInterval(Duration.ofMillis(30));
        DeferXWorker worker = new DeferXWorker(
                store, new DeferXEventRegistry(), props, new DeferXEventCodec(), null);
        worker.setDiagnosticObserver(new WorkerDiagnostics.WorkerDiagnosticObserver() {
            @Override
            public void onBeforeHandoff(UUID id, UUID tok, String type) {
                throw new RuntimeException("onBeforeHandoff boom");
            }

            @Override
            public void onClaimStage(ClaimStageEvent event) {
                throw new RuntimeException("onClaimStage boom");
            }

            @Override
            public void onHandoff(HandoffEvent event) {
                throw new RuntimeException("onHandoff boom");
            }

            @Override
            public void onWriteback(WritebackEvent event) {
                throw new RuntimeException("onWriteback boom");
            }
        });

        worker.start();
        try {
            // 单槽下若回调异常未隔离导致槽位泄漏，第二条任务将永远无法领取与回写
            assertThat(twoWritebacksCommitted.await(5, TimeUnit.SECONDS))
                    .as("观察者回调抛异常绝不得阻塞低基数聚合或泄漏执行槽")
                    .isTrue();
        } finally {
            worker.stop();
        }

        assertThat(worker.observabilitySnapshot().handoffCounts().get(
                new WorkerObservability.HandoffCounterKey("UNKNOWN_EVENT", HandoffOutcome.SKIPPED_ROUTE_MISSING)))
                .isEqualTo(2L);
    }

    private static DeferXProperties newProperties() {
        DeferXProperties props = new DeferXProperties();
        props.getWorker().setEnabled(true);
        props.getWorker().setConcurrency(1);
        props.getWorker().setScanInterval(Duration.ofSeconds(1));
        props.getWorker().setRecoveryInterval(Duration.ofSeconds(30));
        props.getWorker().setShutdownTimeout(Duration.ofSeconds(1));
        props.getExecution().setLeaseDuration(Duration.ofSeconds(30));
        props.getExecution().setRenewInterval(Duration.ofSeconds(10));
        props.getExecution().setMaxDuration(Duration.ofMinutes(5));
        return props;
    }
}
