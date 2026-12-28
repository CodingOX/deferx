package io.github.codingox.deferx.internal.scheduler;

import io.github.codingox.deferx.internal.redis.DeferXRedisIndex;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

/**
 * {@link SchedulerRedisIndexMaintainer} 纯内存行为测试（零 JDBC Proxy、零 Thread.sleep）。
 *
 * @author CodingOX
 * @since 2026-12-28
 */
class SchedulerRedisIndexMaintainerUnitTest {

    @AfterEach
    void clearTransactionSynchronization() {
        if (TransactionSynchronizationManager.isSynchronizationActive()) {
            TransactionSynchronizationManager.clear();
        }
    }

    @Test
    void shouldNoOpSafelyWithoutRegisteringTransactionSynchronization() {
        UUID taskId = UUID.fromString("01900000-0000-7000-8000-000000000201");
        Instant at = Instant.parse("2026-12-28T10:00:00Z");

        SchedulerRedisIndexMaintainer noOp = SchedulerRedisIndexMaintainer.create(null, id -> Optional.empty());
        assertThat(noOp).isSameAs(SchedulerRedisIndexMaintainer.noOp());

        TransactionSynchronizationManager.initSynchronization();
        noOp.registerScheduledInOuterTx(taskId, at);
        noOp.registerMutationInOuterTx(taskId);
        assertThat(TransactionSynchronizationManager.getSynchronizations()).isEmpty();

        assertThatCode(() -> {
            noOp.enqueueAfterSelfCommit(taskId, at);
            noOp.reconcileAfterSelfCommit(taskId);
            noOp.close();
        }).doesNotThrowAnyException();
    }

    @Test
    void shouldIgnoreOuterTxRegistrationWhenSynchronizationInactive() {
        UUID taskId = UUID.fromString("01900000-0000-7000-8000-000000000202");
        Instant at = Instant.parse("2026-12-28T10:00:00Z");
        InMemoryRedisIndex redis = new InMemoryRedisIndex();
        SchedulerRedisIndexMaintainer maintainer = SchedulerRedisIndexMaintainer.createForTest(
                redis, id -> Optional.of(at), Runnable::run, 500L, System::nanoTime);

        maintainer.registerScheduledInOuterTx(taskId, at);
        maintainer.registerMutationInOuterTx(taskId);

        assertThat(redis.enqueueCalls.get()).isZero();
        assertThat(redis.removeCalls.get()).isZero();
    }

    @Test
    void shouldCoalesceScheduleAndMutationInSameOuterTxIntoAsyncReconcile() {
        UUID taskId = UUID.fromString("01900000-0000-7000-8000-000000000203");
        Instant initialAt = Instant.parse("2026-12-28T10:00:00Z");
        Instant anotherAt = Instant.parse("2026-12-28T11:00:00Z");
        InMemoryRedisIndex redis = new InMemoryRedisIndex();
        List<Runnable> asyncTasks = new ArrayList<>();
        Map<UUID, Instant> pendingRows = new ConcurrentHashMap<>();

        SchedulerRedisIndexMaintainer maintainer = SchedulerRedisIndexMaintainer.createForTest(
                redis, id -> Optional.ofNullable(pendingRows.get(id)), asyncTasks::add, 500L, System::nanoTime);

        TransactionSynchronizationManager.initSynchronization();
        // schedule -> cancel(mutation) -> 即使同事务再登记 schedule，也必须维持 RECONCILE 不降级
        maintainer.registerScheduledInOuterTx(taskId, initialAt);
        maintainer.registerMutationInOuterTx(taskId);
        maintainer.registerScheduledInOuterTx(taskId, anotherAt);

        fireCompletion(TransactionSynchronization.STATUS_COMMITTED);

        assertThat(redis.enqueueCalls.get())
                .as("升级为 RECONCILE 后不得在 afterCompletion 中同步直写 ZSET")
                .isZero();
        assertThat(asyncTasks).hasSize(1);

        // DB 当前已取消（非 PENDING），执行异步对账后应执行 remove
        asyncTasks.get(0).run();
        assertThat(redis.enqueueCalls.get()).isZero();
        assertThat(redis.removeCalls.get()).isEqualTo(1);
        assertThat(redis.score(taskId)).isNull();
    }

    @Test
    void shouldSkipSyncAndUnbindResourceOnOuterTxRollback() {
        UUID taskId = UUID.fromString("01900000-0000-7000-8000-000000000204");
        Instant at = Instant.parse("2026-12-28T10:00:00Z");
        InMemoryRedisIndex redis = new InMemoryRedisIndex();
        List<Runnable> asyncTasks = new ArrayList<>();
        SchedulerRedisIndexMaintainer maintainer = SchedulerRedisIndexMaintainer.createForTest(
                redis, id -> Optional.of(at), asyncTasks::add, 500L, System::nanoTime);

        TransactionSynchronizationManager.initSynchronization();
        maintainer.registerScheduledInOuterTx(taskId, at);
        assertThat(TransactionSynchronizationManager.getResource(maintainer)).isNotNull();

        fireCompletion(TransactionSynchronization.STATUS_ROLLED_BACK);

        assertThat(TransactionSynchronizationManager.getResource(maintainer))
                .as("回滚后必须解绑事务同步资源，避免污染同线程后续事务")
                .isNull();
        assertThat(redis.enqueueCalls.get()).isZero();
        assertThat(redis.removeCalls.get()).isZero();
        assertThat(asyncTasks).isEmpty();
    }

    @Test
    void shouldCapBatchAfterCommitSyncBudgetAndOverflowRemainingToAsyncDeterministically() {
        Instant at = Instant.parse("2026-12-28T10:00:00Z");
        AtomicLong fakeNanos = new AtomicLong(1_000_000_000L);
        AtomicInteger syncCalls = new AtomicInteger();
        List<Runnable> asyncQueued = new ArrayList<>();

        DeferXRedisIndex slowRedis = new DeferXRedisIndex() {
            @Override
            public void enqueue(UUID taskId, long executeAtEpochMillis) {
                syncCalls.incrementAndGet();
                // 每次同步写入推进虚拟时钟 30ms；总预算 50ms 下最多同步执行 2 次后立刻溢出
                fakeNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(30L));
            }

            @Override
            public List<UUID> popDue(long cutoffEpochMillis, int batch) {
                return List.of();
            }

            @Override
            public void remove(UUID taskId) {
            }
        };

        SchedulerRedisIndexMaintainer maintainer = SchedulerRedisIndexMaintainer.createForTest(
                slowRedis, id -> Optional.of(at), asyncQueued::add, 50L, fakeNanos::get);

        TransactionSynchronizationManager.initSynchronization();
        for (int i = 0; i < 6; i++) {
            maintainer.registerScheduledInOuterTx(UUID.randomUUID(), at);
        }

        fireCompletion(TransactionSynchronization.STATUS_COMMITTED);

        assertThat(syncCalls.get()).isEqualTo(2);
        assertThat(asyncQueued).hasSize(4);
    }

    @Test
    void shouldOverflowRemainingBatchImmediatelyAfterFirstSyncFailure() {
        Instant at = Instant.parse("2026-12-28T10:00:00Z");
        AtomicInteger syncAttempts = new AtomicInteger();
        List<Runnable> asyncQueued = new ArrayList<>();

        DeferXRedisIndex failingRedis = new DeferXRedisIndex() {
            @Override
            public void enqueue(UUID taskId, long executeAtEpochMillis) {
                syncAttempts.incrementAndGet();
                throw new IllegalStateException("redis timeout");
            }

            @Override
            public List<UUID> popDue(long cutoffEpochMillis, int batch) {
                return List.of();
            }

            @Override
            public void remove(UUID taskId) {
            }
        };

        SchedulerRedisIndexMaintainer maintainer = SchedulerRedisIndexMaintainer.createForTest(
                failingRedis, id -> Optional.of(at), asyncQueued::add, 500L, System::nanoTime);

        TransactionSynchronizationManager.initSynchronization();
        for (int i = 0; i < 4; i++) {
            maintainer.registerScheduledInOuterTx(UUID.randomUUID(), at);
        }

        assertThatCode(() -> fireCompletion(TransactionSynchronization.STATUS_COMMITTED))
                .doesNotThrowAnyException();

        assertThat(syncAttempts.get())
                .as("首次同步写失败后必须立即切换溢出，不再继续阻塞未归还的 JDBC 连接")
                .isEqualTo(1);
        assertThat(asyncQueued).hasSize(3);
    }

    @Test
    void shouldSwallowRejectedExecutionWithoutPropagatingException() {
        UUID taskId = UUID.fromString("01900000-0000-7000-8000-000000000205");
        Instant at = Instant.parse("2026-12-28T10:00:00Z");
        InMemoryRedisIndex redis = new InMemoryRedisIndex();
        Executor rejectingExecutor = task -> {
            throw new RejectedExecutionException("queue full");
        };

        SchedulerRedisIndexMaintainer maintainer = SchedulerRedisIndexMaintainer.createForTest(
                redis, id -> Optional.of(at), rejectingExecutor, 0L, System::nanoTime);

        TransactionSynchronizationManager.initSynchronization();
        maintainer.registerScheduledInOuterTx(taskId, at);
        maintainer.registerMutationInOuterTx(UUID.randomUUID());

        assertThatCode(() -> fireCompletion(TransactionSynchronization.STATUS_COMMITTED))
                .doesNotThrowAnyException();
        assertThat(redis.enqueueCalls.get()).isZero();
        assertThat(redis.removeCalls.get()).isZero();
    }

    @Test
    void shouldCorrectConcurrentCancelViaDoubleCheckDuringReconcile() {
        UUID taskId = UUID.fromString("01900000-0000-7000-8000-000000000206");
        Instant laterAt = Instant.parse("2026-12-28T11:00:00Z");
        Map<UUID, Instant> pendingRows = new ConcurrentHashMap<>();
        pendingRows.put(taskId, laterAt);

        AtomicBoolean cancelled = new AtomicBoolean(false);
        InMemoryRedisIndex redis = new InMemoryRedisIndex() {
            @Override
            public void enqueue(UUID id, long executeAtEpochMillis) {
                super.enqueue(id, executeAtEpochMillis);
                // 模拟在无锁调用 enqueue 期间，另一并发事务取消了该任务
                if (cancelled.compareAndSet(false, true)) {
                    pendingRows.remove(id);
                }
            }
        };

        SchedulerRedisIndexMaintainer maintainer = SchedulerRedisIndexMaintainer.createForTest(
                redis, id -> Optional.ofNullable(pendingRows.get(id)), Runnable::run, 500L, System::nanoTime);

        maintainer.reconcileAfterSelfCommit(taskId);

        assertThat(redis.enqueueCalls.get()).isEqualTo(1);
        assertThat(redis.removeCalls.get()).isEqualTo(1);
        assertThat(redis.score(taskId))
                .as("无锁 enqueue 期间并发取消后，二次复核必须立刻 remove 脏索引")
                .isNull();
    }

    @Test
    void shouldCorrectConcurrentRescheduleViaDoubleCheckDuringReconcile() {
        UUID taskId = UUID.fromString("01900000-0000-7000-8000-000000000207");
        Instant firstAt = Instant.parse("2026-12-28T11:00:00Z");
        Instant secondAt = Instant.parse("2026-12-28T12:30:00Z");
        Map<UUID, Instant> pendingRows = new ConcurrentHashMap<>();
        pendingRows.put(taskId, firstAt);

        AtomicBoolean moved = new AtomicBoolean(false);
        InMemoryRedisIndex redis = new InMemoryRedisIndex() {
            @Override
            public void enqueue(UUID id, long executeAtEpochMillis) {
                super.enqueue(id, executeAtEpochMillis);
                // 模拟在无锁调用 enqueue 期间，另一并发事务再次改期
                if (moved.compareAndSet(false, true)) {
                    pendingRows.put(id, secondAt);
                }
            }
        };

        SchedulerRedisIndexMaintainer maintainer = SchedulerRedisIndexMaintainer.createForTest(
                redis, id -> Optional.ofNullable(pendingRows.get(id)), Runnable::run, 500L, System::nanoTime);

        maintainer.reconcileAfterSelfCommit(taskId);

        assertThat(redis.enqueueCalls.get()).isEqualTo(2);
        assertThat(redis.removeCalls.get()).isZero();
        assertThat(redis.score(taskId)).isEqualTo(secondAt.toEpochMilli());
    }

    @Test
    void shouldNotReAddCancelledTaskWhenOutOfOrderCallbacksReplay() {
        UUID taskId = UUID.fromString("01900000-0000-7000-8000-000000000208");
        Instant initialAt = Instant.parse("2026-12-28T10:00:00Z");
        Map<UUID, Instant> pendingRows = new ConcurrentHashMap<>();
        InMemoryRedisIndex redis = new InMemoryRedisIndex();
        redis.enqueue(taskId, initialAt.toEpochMilli());

        SchedulerRedisIndexMaintainer maintainer = SchedulerRedisIndexMaintainer.createForTest(
                redis, id -> Optional.ofNullable(pendingRows.get(id)), Runnable::run, 500L, System::nanoTime);

        // 事务 A（改期）挂起其回调
        TransactionSynchronizationManager.initSynchronization();
        maintainer.registerMutationInOuterTx(taskId);
        List<TransactionSynchronization> txASyncs = List.copyOf(TransactionSynchronizationManager.getSynchronizations());
        TransactionSynchronizationManager.clear();

        // 事务 B（取消）提交后 DB 已无 PENDING 行，且先执行回调
        TransactionSynchronizationManager.initSynchronization();
        maintainer.registerMutationInOuterTx(taskId);
        List<TransactionSynchronization> txBSyncs = List.copyOf(TransactionSynchronizationManager.getSynchronizations());
        TransactionSynchronizationManager.clear();

        // 乱序回放：先 B 后 A
        txBSyncs.forEach(s -> s.afterCompletion(TransactionSynchronization.STATUS_COMMITTED));
        txASyncs.forEach(s -> s.afterCompletion(TransactionSynchronization.STATUS_COMMITTED));

        assertThat(redis.score(taskId))
                .as("迟到的改期对账回放按 DB 当前状态读取，绝不得把已取消任务重新写回 ZSET")
                .isNull();
    }

    @Test
    void shouldIsolateRedisErrorsOnSelfCommitPaths() {
        UUID taskId = UUID.fromString("01900000-0000-7000-8000-000000000209");
        Instant at = Instant.parse("2026-12-28T10:00:00Z");
        DeferXRedisIndex brokenRedis = new DeferXRedisIndex() {
            @Override
            public void enqueue(UUID id, long executeAtEpochMillis) {
                throw new RuntimeException("redis down");
            }

            @Override
            public List<UUID> popDue(long cutoffEpochMillis, int batch) {
                return List.of();
            }

            @Override
            public void remove(UUID id) {
                throw new RuntimeException("redis down");
            }
        };

        SchedulerRedisIndexMaintainer maintainer = SchedulerRedisIndexMaintainer.createForTest(
                brokenRedis, id -> Optional.of(at), Runnable::run, 500L, System::nanoTime);

        assertThatCode(() -> {
            maintainer.enqueueAfterSelfCommit(taskId, at);
            maintainer.reconcileAfterSelfCommit(taskId);
        }).doesNotThrowAnyException();
    }

    @Test
    void shouldCloseOwnedDefaultExecutorCleanly() {
        InMemoryRedisIndex redis = new InMemoryRedisIndex();
        SchedulerRedisIndexMaintainer owned = SchedulerRedisIndexMaintainer.create(redis, id -> Optional.empty());
        assertThatCode(owned::close).doesNotThrowAnyException();
    }

    private static void fireCompletion(int status) {
        List<TransactionSynchronization> syncs = List.copyOf(TransactionSynchronizationManager.getSynchronizations());
        if (status == TransactionSynchronization.STATUS_COMMITTED) {
            syncs.forEach(TransactionSynchronization::afterCommit);
        }
        syncs.forEach(s -> s.afterCompletion(status));
        TransactionSynchronizationManager.clear();
    }

    private static class InMemoryRedisIndex implements DeferXRedisIndex {

        private final ConcurrentHashMap<UUID, Long> members = new ConcurrentHashMap<>();
        private final AtomicInteger enqueueCalls = new AtomicInteger();
        private final AtomicInteger removeCalls = new AtomicInteger();

        @Override
        public void enqueue(UUID taskId, long executeAtEpochMillis) {
            enqueueCalls.incrementAndGet();
            members.put(taskId, executeAtEpochMillis);
        }

        @Override
        public List<UUID> popDue(long cutoffEpochMillis, int batch) {
            return List.of();
        }

        @Override
        public void remove(UUID taskId) {
            removeCalls.incrementAndGet();
            members.remove(taskId);
        }

        private Long score(UUID taskId) {
            return members.get(taskId);
        }
    }
}
