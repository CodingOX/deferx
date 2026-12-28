package io.github.codingox.deferx.internal.scheduler;

import io.github.codingox.deferx.internal.redis.DeferXRedisIndex;
import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

/**
 * 调度侧提交后 Redis 索引维护协调器。
 *
 * <p>集中封装外层事务内的同任务动作合并（{@code schedule} + 后续变更升级为 DB 对账）、
 * Spring 6 {@code afterCompletion} 尚未归还外层 JDBC 连接时的 500ms 整批同步预算与异步溢出、
 * 容量 256 的有界对账队列生命周期，以及无行锁二次复核对账。纯 DB 模式使用零线程、零登记开销的
 * {@link #noOp()} 实现。</p>
 *
 * @author CodingOX
 * @since 2026-12-28
 */
interface SchedulerRedisIndexMaintainer extends AutoCloseable {

    int RECONCILE_QUEUE_CAPACITY = 256;

    /** 单笔外层事务提交后在连接尚未归还窗口内同步直写 Redis 的整批总预算上限。 */
    long AFTER_COMMIT_REDIS_SYNC_BUDGET_MS = 500L;

    /**
     * 非锁定只读行状态查找接缝：当任务仍处于 {@code PENDING} 时返回当前 {@code execute_at}，
     * 其余状态或记录不存在时返回 {@link Optional#empty()}。
     */
    @FunctionalInterface
    interface PendingExecuteAtLookup {
        Optional<Instant> findPendingExecuteAt(UUID taskId);
    }

    /** 外层事务内登记新建任务的提交后直接入队动作（同事务后续若有变更则合并升级为对账）。 */
    void registerScheduledInOuterTx(UUID taskId, Instant executeAt);

    /** 外层事务内登记改期/取消任务的提交后无锁双检对账动作。 */
    void registerMutationInOuterTx(UUID taskId);

    /** 无外层事务（自开事务）提交且 JDBC 连接已归还后，立即尽力同步入队。 */
    void enqueueAfterSelfCommit(UUID taskId, Instant executeAt);

    /** 无外层事务（自开事务）提交且 JDBC 连接已归还后，立即执行非锁定双检对账。 */
    void reconcileAfterSelfCommit(UUID taskId);

    @Override
    void close();

    static SchedulerRedisIndexMaintainer noOp() {
        return NoOp.INSTANCE;
    }

    static SchedulerRedisIndexMaintainer create(
            DeferXRedisIndex redisIndex,
            PendingExecuteAtLookup pendingExecuteAtLookup) {
        if (redisIndex == null) {
            return NoOp.INSTANCE;
        }
        return new Active(
                redisIndex,
                Objects.requireNonNull(pendingExecuteAtLookup, "pendingExecuteAtLookup 不能为空"),
                createDefaultReconcileExecutor(),
                true,
                AFTER_COMMIT_REDIS_SYNC_BUDGET_MS,
                System::nanoTime);
    }

    static SchedulerRedisIndexMaintainer createForTest(
            DeferXRedisIndex redisIndex,
            PendingExecuteAtLookup pendingExecuteAtLookup,
            Executor reconcileExecutor,
            long afterCommitSyncBudgetMillis,
            LongSupplier nanoClock) {
        if (redisIndex == null) {
            return NoOp.INSTANCE;
        }
        return new Active(
                redisIndex,
                Objects.requireNonNull(pendingExecuteAtLookup, "pendingExecuteAtLookup 不能为空"),
                reconcileExecutor,
                false,
                afterCommitSyncBudgetMillis,
                Objects.requireNonNull(nanoClock, "nanoClock 不能为空"));
    }

    private static ExecutorService createDefaultReconcileExecutor() {
        ThreadPoolExecutor executor = new ThreadPoolExecutor(
                1,
                1,
                60L,
                TimeUnit.SECONDS,
                new ArrayBlockingQueue<>(RECONCILE_QUEUE_CAPACITY),
                task -> {
                    Thread thread = new Thread(task, "deferx-redis-reconcile");
                    thread.setDaemon(true);
                    return thread;
                });
        executor.allowCoreThreadTimeOut(true);
        return executor;
    }

    /** 纯 DB 模式默认零开销适配器：零后台线程、零事务同步登记。 */
    enum NoOp implements SchedulerRedisIndexMaintainer {
        INSTANCE;

        @Override
        public void registerScheduledInOuterTx(UUID taskId, Instant executeAt) {
        }

        @Override
        public void registerMutationInOuterTx(UUID taskId) {
        }

        @Override
        public void enqueueAfterSelfCommit(UUID taskId, Instant executeAt) {
        }

        @Override
        public void reconcileAfterSelfCommit(UUID taskId) {
        }

        @Override
        public void close() {
        }
    }

    /** 启用可选 Redis 加速时的提交后索引维护实现。 */
    final class Active implements SchedulerRedisIndexMaintainer {

        private static final Log log = LogFactory.getLog(SchedulerRedisIndexMaintainer.class);

        private final DeferXRedisIndex redisIndex;
        private final PendingExecuteAtLookup pendingExecuteAtLookup;
        private final Executor reconcileExecutor;
        private final boolean ownsReconcileExecutor;
        private final long afterCommitSyncBudgetMillis;
        private final LongSupplier nanoClock;

        private Active(
                DeferXRedisIndex redisIndex,
                PendingExecuteAtLookup pendingExecuteAtLookup,
                Executor reconcileExecutor,
                boolean ownsReconcileExecutor,
                long afterCommitSyncBudgetMillis,
                LongSupplier nanoClock) {
            this.redisIndex = Objects.requireNonNull(redisIndex, "redisIndex 不能为空");
            this.pendingExecuteAtLookup = pendingExecuteAtLookup;
            this.reconcileExecutor = reconcileExecutor;
            this.ownsReconcileExecutor = ownsReconcileExecutor;
            this.afterCommitSyncBudgetMillis = Math.max(0L, afterCommitSyncBudgetMillis);
            this.nanoClock = nanoClock;
        }

        @Override
        public void registerScheduledInOuterTx(UUID taskId, Instant executeAt) {
            if (!TransactionSynchronizationManager.isSynchronizationActive()) {
                return;
            }
            getOrRegisterPendingSync().recordScheduled(taskId, executeAt.toEpochMilli());
        }

        @Override
        public void registerMutationInOuterTx(UUID taskId) {
            if (!TransactionSynchronizationManager.isSynchronizationActive()) {
                return;
            }
            getOrRegisterPendingSync().recordMutation(taskId);
        }

        @Override
        public void enqueueAfterSelfCommit(UUID taskId, Instant executeAt) {
            enqueueSafely(taskId, executeAt.toEpochMilli());
        }

        @Override
        public void reconcileAfterSelfCommit(UUID taskId) {
            reconcileSafely(taskId);
        }

        @Override
        public void close() {
            if (ownsReconcileExecutor && reconcileExecutor instanceof ExecutorService es) {
                es.shutdownNow();
            }
        }

        private PendingIndexSync getOrRegisterPendingSync() {
            Object existing = TransactionSynchronizationManager.getResource(this);
            if (existing instanceof PendingIndexSync pending) {
                return pending;
            }
            PendingIndexSync pending = new PendingIndexSync();
            TransactionSynchronizationManager.bindResource(this, pending);
            TransactionSynchronizationManager.registerSynchronization(pending);
            return pending;
        }

        /**
         * 事务级索引同步合并器：合并同事务内对同一任务的多次操作，并在 {@code afterCompletion} 统一分发。
         *
         * <p>注意：Spring 6 在 {@code triggerAfterCompletion} 之后才执行 {@code cleanupAfterCompletion}
         * 归还外层 JDBC 连接。因此涉及 DB 读取的 {@code RECONCILE} 必须全部投递至异步对账通道，避免
         * 单连接池同池自死锁；{@code DIRECT_ENQUEUE} 不访问 DB，但受整笔事务总预算封顶，超时或遇错即
         * 溢出至异步通道，避免批量创建拉长未归还连接占用窗口。</p>
         */
        private final class PendingIndexSync implements TransactionSynchronization {

            private final Map<UUID, SyncAction> actions = new LinkedHashMap<>();

            private void recordScheduled(UUID taskId, long executeAtEpochMillis) {
                SyncAction current = actions.get(taskId);
                if (current != null && current.reconcileFromDb()) {
                    return;
                }
                actions.put(taskId, SyncAction.directEnqueue(executeAtEpochMillis));
            }

            private void recordMutation(UUID taskId) {
                actions.put(taskId, SyncAction.RECONCILE);
            }

            @Override
            public void afterCompletion(int status) {
                Map<UUID, SyncAction> snapshot;
                try {
                    TransactionSynchronizationManager.unbindResourceIfPossible(Active.this);
                    if (status != TransactionSynchronization.STATUS_COMMITTED || actions.isEmpty()) {
                        return;
                    }
                    snapshot = Map.copyOf(actions);
                } finally {
                    actions.clear();
                }
                long syncDeadlineNanos = nanoClock.getAsLong()
                        + TimeUnit.MILLISECONDS.toNanos(afterCommitSyncBudgetMillis);
                boolean overflowToAsync = afterCommitSyncBudgetMillis <= 0L;
                for (Map.Entry<UUID, SyncAction> entry : snapshot.entrySet()) {
                    UUID taskId = entry.getKey();
                    SyncAction action = entry.getValue();
                    if (action.reconcileFromDb()) {
                        submitAsyncReconcile(taskId);
                    } else if (!overflowToAsync && nanoClock.getAsLong() < syncDeadlineNanos) {
                        boolean ok = enqueueSafely(taskId, action.executeAtEpochMillis());
                        if (!ok || nanoClock.getAsLong() >= syncDeadlineNanos) {
                            overflowToAsync = true;
                        }
                    } else {
                        submitAsyncDirectEnqueue(taskId, action.executeAtEpochMillis());
                    }
                }
            }
        }

        private boolean enqueueSafely(UUID taskId, long executeAtEpochMillis) {
            try {
                redisIndex.enqueue(taskId, executeAtEpochMillis);
                return true;
            } catch (RuntimeException ex) {
                log.warn("DeferX Redis 索引同步失败，DB 任务已提交: " + taskId, ex);
                return false;
            }
        }

        private void reconcileSafely(UUID taskId) {
            try {
                syncRedisIndexToCurrentRow(taskId);
            } catch (RuntimeException ex) {
                log.warn("DeferX Redis 索引同步失败，DB 任务已提交: " + taskId, ex);
            }
        }

        private void submitAsyncReconcile(UUID taskId) {
            if (reconcileExecutor == null) {
                return;
            }
            try {
                reconcileExecutor.execute(() -> reconcileSafely(taskId));
            } catch (RejectedExecutionException ex) {
                log.warn("DeferX Redis 对账队列已满，已交由 DB 兜底: " + taskId, ex);
            }
        }

        private void submitAsyncDirectEnqueue(UUID taskId, long executeAtEpochMillis) {
            if (reconcileExecutor == null) {
                return;
            }
            try {
                reconcileExecutor.execute(() -> enqueueSafely(taskId, executeAtEpochMillis));
            } catch (RejectedExecutionException ex) {
                log.warn("DeferX Redis 异步入队队列已满，已交由 DB 兜底: " + taskId, ex);
            }
        }

        /**
         * 非锁定只读对账 Redis 索引，严禁在持有 DB 行锁期间等待 Redis 网络 IO；
         * 若写入 ZSET 后并发发生改期/取消/领取，再以一次非锁定复核立即纠正或移除。
         */
        private void syncRedisIndexToCurrentRow(UUID taskId) {
            Optional<Instant> pendingExecuteAt = pendingExecuteAtLookup.findPendingExecuteAt(taskId);
            if (pendingExecuteAt.isEmpty()) {
                redisIndex.remove(taskId);
                return;
            }
            long targetEpochMillis = pendingExecuteAt.get().toEpochMilli();
            redisIndex.enqueue(taskId, targetEpochMillis);

            Optional<Instant> latest = pendingExecuteAtLookup.findPendingExecuteAt(taskId);
            if (latest.isEmpty()) {
                redisIndex.remove(taskId);
            } else {
                long latestEpochMillis = latest.get().toEpochMilli();
                if (latestEpochMillis != targetEpochMillis) {
                    redisIndex.enqueue(taskId, latestEpochMillis);
                }
            }
        }

        private record SyncAction(boolean reconcileFromDb, long executeAtEpochMillis) {
            private static final SyncAction RECONCILE = new SyncAction(true, 0L);

            private static SyncAction directEnqueue(long executeAtEpochMillis) {
                return new SyncAction(false, executeAtEpochMillis);
            }
        }
    }
}
