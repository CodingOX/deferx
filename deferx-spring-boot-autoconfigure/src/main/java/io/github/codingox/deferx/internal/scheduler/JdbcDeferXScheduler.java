package io.github.codingox.deferx.internal.scheduler;

import com.github.f4b6a3.uuid.UuidCreator;
import io.github.codingox.deferx.CancelResult;
import io.github.codingox.deferx.DeferXScheduler;
import io.github.codingox.deferx.DeferXSnapshot;
import io.github.codingox.deferx.RescheduleResult;
import io.github.codingox.deferx.ScheduleResult;
import io.github.codingox.deferx.internal.event.DeferXEventCodec;
import io.github.codingox.deferx.internal.event.DeferXEventMetadata;
import io.github.codingox.deferx.internal.event.DeferXEventRegistry;
import io.github.codingox.deferx.internal.event.DeferXKeyDescriptor;
import io.github.codingox.deferx.internal.jdbc.DeferXJdbcResources;
import io.github.codingox.deferx.internal.jdbc.DeferXTaskRepository;
import io.github.codingox.deferx.internal.redis.DeferXRedisIndex;
import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Duration;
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

/**
 * 基于 JDBC 的 {@link DeferXScheduler} 实现。
 *
 * <p>已实现工单 #3（全部 4 个 {@code schedule} 重载与双库事务创建）及工单 #4
 * （活跃唯一冲突转 {@link ScheduleResult.AlreadyExists} 且不破坏外层事务），
 * 并支持在 DB 提交后尽力写入可选 Redis 到期索引；
 * {@code reschedule}/{@code cancel}/{@code find} 均归属工单 #8。</p>
 *
 * @author CodingOX
 * @since 2026-12-23
 */
public final class JdbcDeferXScheduler implements DeferXScheduler, DisposableBean {

    private static final Log log = LogFactory.getLog(JdbcDeferXScheduler.class);
    static final int RECONCILE_QUEUE_CAPACITY = 256;
    /** 单笔事务提交后在外层连接尚未归还窗口内同步写 Redis 的总预算上限，超时或遇错即溢出转异步通道。 */
    static final long AFTER_COMMIT_REDIS_SYNC_BUDGET_MS = 500L;

    private final DeferXEventRegistry eventRegistry;
    private final DeferXEventCodec eventCodec;
    private final DeferXTaskRepository taskRepository;
    private final TransactionTemplate outerTransactionTemplate;
    private final TransactionTemplate selfTransactionTemplate;
    private final DeferXRedisIndex redisIndex;
    private final Executor reconcileExecutor;
    private final boolean ownsReconcileExecutor;
    private final long afterCommitSyncBudgetMillis;

    public JdbcDeferXScheduler(
            DeferXJdbcResources resources,
            DeferXEventRegistry eventRegistry,
            DeferXEventCodec eventCodec) {
        this(resources, eventRegistry, eventCodec, null);
    }

    public JdbcDeferXScheduler(
            DeferXJdbcResources resources,
            DeferXEventRegistry eventRegistry,
            DeferXEventCodec eventCodec,
            DeferXRedisIndex redisIndex) {
        this(resources, eventRegistry, eventCodec, new DeferXTaskRepository(resources), redisIndex);
    }

    public JdbcDeferXScheduler(
            DeferXJdbcResources resources,
            DeferXEventRegistry eventRegistry,
            DeferXEventCodec eventCodec,
            DeferXTaskRepository taskRepository,
            DeferXRedisIndex redisIndex) {
        this(
                resources,
                eventRegistry,
                eventCodec,
                taskRepository,
                redisIndex,
                redisIndex != null ? createDefaultReconcileExecutor() : null,
                redisIndex != null,
                AFTER_COMMIT_REDIS_SYNC_BUDGET_MS);
    }

    JdbcDeferXScheduler(
            DeferXJdbcResources resources,
            DeferXEventRegistry eventRegistry,
            DeferXEventCodec eventCodec,
            DeferXTaskRepository taskRepository,
            DeferXRedisIndex redisIndex,
            Executor reconcileExecutor) {
        this(resources, eventRegistry, eventCodec, taskRepository, redisIndex, reconcileExecutor,
                false, AFTER_COMMIT_REDIS_SYNC_BUDGET_MS);
    }

    JdbcDeferXScheduler(
            DeferXJdbcResources resources,
            DeferXEventRegistry eventRegistry,
            DeferXEventCodec eventCodec,
            DeferXTaskRepository taskRepository,
            DeferXRedisIndex redisIndex,
            Executor reconcileExecutor,
            long afterCommitSyncBudgetMillis) {
        this(resources, eventRegistry, eventCodec, taskRepository, redisIndex, reconcileExecutor,
                false, afterCommitSyncBudgetMillis);
    }

    private JdbcDeferXScheduler(
            DeferXJdbcResources resources,
            DeferXEventRegistry eventRegistry,
            DeferXEventCodec eventCodec,
            DeferXTaskRepository taskRepository,
            DeferXRedisIndex redisIndex,
            Executor reconcileExecutor,
            boolean ownsReconcileExecutor,
            long afterCommitSyncBudgetMillis) {
        this.eventRegistry = eventRegistry;
        this.eventCodec = eventCodec;
        this.taskRepository = taskRepository;
        // 参与外层事务时不覆盖外层业务事务已设的超时，由底层 Statement 继承外层剩余预算
        TransactionTemplate outerTt = new TransactionTemplate(resources.transactionManager());
        outerTt.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRED);
        this.outerTransactionTemplate = outerTt;
        // 无外层事务时自开有限超时事务，避免行锁或唯一键冲突无限占用连接
        TransactionTemplate selfTt = new TransactionTemplate(resources.transactionManager());
        selfTt.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRED);
        selfTt.setTimeout(taskRepository.dbTimeouts().txTimeoutSeconds());
        this.selfTransactionTemplate = selfTt;
        this.redisIndex = redisIndex;
        this.reconcileExecutor = reconcileExecutor;
        this.ownsReconcileExecutor = ownsReconcileExecutor;
        this.afterCommitSyncBudgetMillis = Math.max(0L, afterCommitSyncBudgetMillis);
    }

    private TransactionTemplate txTemplate(boolean outerTx) {
        return outerTx ? outerTransactionTemplate : selfTransactionTemplate;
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

    @Override
    public void destroy() {
        if (ownsReconcileExecutor && reconcileExecutor instanceof ExecutorService es) {
            es.shutdownNow();
        }
    }

    @Override
    public ScheduleResult schedule(Object event, Instant scheduledAt) {
        return schedule(event, scheduledAt, null);
    }

    @Override
    public ScheduleResult schedule(Object event, Instant scheduledAt, String remark) {
        PreparedSchedule prepared = prepare(event, remark);
        Instant alignedScheduledAt = DeferXTimeRules.validateAndCeilToMillis(scheduledAt);
        return executeSchedule(prepared, alignedScheduledAt, null);
    }

    @Override
    public ScheduleResult schedule(Object event, Duration delay) {
        return schedule(event, delay, null);
    }

    @Override
    public ScheduleResult schedule(Object event, Duration delay, String remark) {
        PreparedSchedule prepared = prepare(event, remark);
        DeferXTimeRules.validateDelay(delay);
        // 在进入 transactionTemplate 回调前采样 DB 时间并完成加法/边界校验，
        // 防止外层事务捕获溢出 IllegalArgumentException 时被误标为 rollback-only；
        // 无外层事务时施加有限查询超时，有外层事务时继承外层事务剩余超时。
        boolean outerTx = TransactionSynchronizationManager.isActualTransactionActive();
        Instant dbNow = outerTx ? taskRepository.queryDbNow() : taskRepository.queryWorkerDbNow();
        Instant alignedScheduledAt = DeferXTimeRules.resolveFromDbNow(dbNow, delay);
        return executeSchedule(prepared, alignedScheduledAt, dbNow);
    }

    /**
     * 在当前或新建事务内落库任务，提交后再尽力同步可选 Redis 索引。
     *
     * <p>无外层事务时，待 {@code transactionTemplate.execute} 返回（JDBC 连接已归还）后直接同步入队，
     * 零额外 DB 连接且返回即刻可见；有外层事务时登记至 {@code PendingIndexSync}。</p>
     */
    private ScheduleResult executeSchedule(
            PreparedSchedule prepared,
            Instant alignedScheduledAt,
            Instant preSampledDbNow) {
        UUID taskId = UuidCreator.getTimeOrderedEpoch();
        boolean outerTx = TransactionSynchronizationManager.isActualTransactionActive();
        Boolean inserted = txTemplate(outerTx).execute(status -> {
            Instant dbNow = preSampledDbNow != null ? preSampledDbNow : taskRepository.queryDbNow();
            boolean created = taskRepository.insertPendingTask(
                    taskId,
                    prepared.metadata().eventTypeName(),
                    prepared.businessKey(),
                    prepared.activeKey(),
                    prepared.payload(),
                    prepared.remark(),
                    alignedScheduledAt,
                    prepared.metadata().resolvedMaxAttempts(),
                    dbNow
            );
            if (created && outerTx) {
                syncScheduledAfterCommit(taskId, alignedScheduledAt);
            }
            return created;
        });
        boolean created = Objects.requireNonNull(inserted, "insertPendingTask 事务回调返回空值");
        if (created && !outerTx && redisIndex != null) {
            enqueueSafely(taskId, alignedScheduledAt.toEpochMilli());
        }
        return created ? new ScheduleResult.Created(taskId) : new ScheduleResult.AlreadyExists();
    }

    /**
     * 登记新建任务的提交后 Redis 直接入队动作（同事务若后续发生改期/取消则合并升级为 DB 对账）。
     *
     * <p>延迟至 {@code afterCompletion(STATUS_COMMITTED)} 执行：此时 Spring 已执行
     * {@code doCleanupAfterCompletion()} 归还外层 JDBC 连接，避免同池双连接自死锁；
     * 新建任务直接写入 {@code alignedScheduledAt}，省去一次 {@code REQUIRES_NEW + FOR UPDATE} 往返。
     * 若极端并发下跨线程出现「新建提交回调晚于取消回调」的乱序，Redis 中最多产生一次性幻影线索，
     * Worker 领取时会按 DB 真相源 {@code status} 安全拒绝且不再重入。</p>
     */
    private void syncScheduledAfterCommit(UUID taskId, Instant alignedScheduledAt) {
        if (redisIndex == null || !TransactionSynchronizationManager.isSynchronizationActive()) {
            return;
        }
        getOrRegisterPendingSync().recordScheduled(taskId, alignedScheduledAt.toEpochMilli());
    }

    /**
     * 登记改期/取消任务的提交后 Redis 对账动作：待外层事务彻底完成并归还连接后，
     * 按任务当前 DB 行同步 Redis（PENDING 写入最新 execute_at，否则移除），避免乱序回放旧分值。
     */
    private void syncIndexAfterCommit(UUID taskId) {
        if (redisIndex == null || !TransactionSynchronizationManager.isSynchronizationActive()) {
            return;
        }
        getOrRegisterPendingSync().recordMutation(taskId);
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
     * 事务级 Redis 索引同步合并器：将同事务内多个动作合并，并在 {@code afterCompletion}
     * （外层连接已释放后）统一执行，彻底根治 HikariCP 同池自死锁。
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
                TransactionSynchronizationManager.unbindResourceIfPossible(JdbcDeferXScheduler.this);
                if (status != TransactionSynchronization.STATUS_COMMITTED || actions.isEmpty()) {
                    return;
                }
                snapshot = Map.copyOf(actions);
            } finally {
                actions.clear();
            }
            // Spring 6 在 triggerAfterCompletion 之后才执行 cleanupAfterCompletion 归还外层 JDBC 连接；
            // 因此 RECONCILE_FROM_DB 始终交由异步通道；DIRECT_ENQUEUE 受整笔事务总预算封顶，
            // 超出预算或遇慢超时/故障后立即将剩余任务溢出至有界异步维护通道，避免批量创建放大未归还连接占用。
            long syncDeadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(afterCommitSyncBudgetMillis);
            boolean overflowToAsync = afterCommitSyncBudgetMillis <= 0L;
            for (Map.Entry<UUID, SyncAction> entry : snapshot.entrySet()) {
                UUID taskId = entry.getKey();
                SyncAction action = entry.getValue();
                if (action.reconcileFromDb()) {
                    submitAsyncReconcile(taskId);
                } else if (!overflowToAsync && System.nanoTime() < syncDeadlineNanos) {
                    boolean ok = enqueueSafely(taskId, action.executeAtEpochMillis());
                    if (!ok || System.nanoTime() >= syncDeadlineNanos) {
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

    private void reconcileRedisIndexSafely(UUID taskId) {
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
            reconcileExecutor.execute(() -> reconcileRedisIndexSafely(taskId));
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

    private record SyncAction(boolean reconcileFromDb, long executeAtEpochMillis) {
        private static final SyncAction RECONCILE = new SyncAction(true, 0L);

        private static SyncAction directEnqueue(long executeAtEpochMillis) {
            return new SyncAction(false, executeAtEpochMillis);
        }
    }

    /**
     * 非锁定只读对账 Redis 索引，严禁在持有 DB 行锁期间等待 Redis 网络 IO；
     * 若写入 ZSET 后并发发生改期/取消/领取，再以一次非锁定复核立即纠正或移除。
     */
    private void syncRedisIndexToCurrentRow(UUID taskId) {
        Optional<DeferXTaskRepository.MutationRow> row = taskRepository.findMutationRowById(taskId);
        if (row.isEmpty() || row.get().status() != DeferXTaskRepository.STATUS_PENDING) {
            redisIndex.remove(taskId);
            return;
        }
        long targetEpochMillis = row.get().executeAt().toEpochMilli();
        redisIndex.enqueue(taskId, targetEpochMillis);

        Optional<DeferXTaskRepository.MutationRow> latest = taskRepository.findMutationRowById(taskId);
        if (latest.isEmpty() || latest.get().status() != DeferXTaskRepository.STATUS_PENDING) {
            redisIndex.remove(taskId);
        } else {
            long latestEpochMillis = latest.get().executeAt().toEpochMilli();
            if (latestEpochMillis != targetEpochMillis) {
                redisIndex.enqueue(taskId, latestEpochMillis);
            }
        }
    }

    /**
     * 在接触数据库前统一校验事件注册、业务标识、备注与私有 Jackson 序列化。
     */
    private PreparedSchedule prepare(Object event, String remark) {
        if (event == null) {
            throw new IllegalArgumentException("延迟事件 event 不能为空");
        }
        DeferXEventMetadata metadata = eventRegistry.requireByEventClass(event.getClass());
        String sanitizedRemark = DeferXTextRules.validateAndTruncateRemark(remark);

        String businessKey = null;
        byte[] activeKey = null;
        DeferXKeyDescriptor keyDescriptor = metadata.keyDescriptor();
        if (keyDescriptor != null) {
            Object rawKey = keyDescriptor.extract(event);
            if (rawKey == null) {
                throw new IllegalArgumentException(
                        "事件 [" + metadata.eventTypeName() + "] 声明了 @DeferXKey ["
                                + keyDescriptor.jsonPropertyName() + "]，但值为 null"
                );
            }
            businessKey = keyDescriptor.keyType().encode(rawKey);
            activeKey = DeferXTextRules.validateBusinessKeyAndEncodeUtf8(businessKey);
        }

        String payload = eventCodec.encode(event, keyDescriptor);
        return new PreparedSchedule(metadata, businessKey, activeKey, payload, sanitizedRemark);
    }

    @Override
    public RescheduleResult reschedule(UUID taskId, Instant scheduledAt) {
        if (taskId == null) {
            throw new IllegalArgumentException("任务 ID 不能为空");
        }
        Instant aligned = DeferXTimeRules.validateAndCeilToMillis(scheduledAt);
        boolean outerTx = TransactionSynchronizationManager.isActualTransactionActive();
        MutationOutcome<RescheduleResult> outcome = Objects.requireNonNull(
                txTemplate(outerTx).execute(status -> rescheduleLocated(taskId, aligned, outerTx)),
                "reschedule 事务回调返回空值"
        );
        if (!outerTx && outcome.syncTaskId() != null && redisIndex != null) {
            reconcileRedisIndexSafely(outcome.syncTaskId());
        }
        return outcome.result();
    }

    @Override
    public RescheduleResult reschedule(Class<?> eventType, Object key, Instant scheduledAt) {
        Instant aligned = DeferXTimeRules.validateAndCeilToMillis(scheduledAt);
        PreparedKeyLookup lookup = prepareKeyLookup(eventType, key);
        boolean outerTx = TransactionSynchronizationManager.isActualTransactionActive();
        MutationOutcome<RescheduleResult> outcome = Objects.requireNonNull(
                txTemplate(outerTx).execute(status -> {
                    Optional<UUID> located = taskRepository.findActiveIdByActiveKey(
                            lookup.eventTypeName(), lookup.activeKey());
                    if (located.isEmpty()) {
                        return MutationOutcome.noSync(RescheduleResult.NOT_FOUND);
                    }
                    // 一旦按键定位到具体 ID，后续只对该 ID 裁决，不改追同键新任务
                    return rescheduleLocated(located.get(), aligned, outerTx);
                }),
                "reschedule 事务回调返回空值"
        );
        if (!outerTx && outcome.syncTaskId() != null && redisIndex != null) {
            reconcileRedisIndexSafely(outcome.syncTaskId());
        }
        return outcome.result();
    }

    /**
     * 先锁定已定位任务，再按该行当前状态分类；不能把条件更新零行直接当成 NOT_FOUND。
     */
    private MutationOutcome<RescheduleResult> rescheduleLocated(
            UUID taskId, Instant alignedScheduledAt, boolean outerTx) {
        Optional<DeferXTaskRepository.MutationRow> locked = taskRepository.lockMutationRowById(taskId);
        if (locked.isEmpty()) {
            return MutationOutcome.noSync(RescheduleResult.NOT_FOUND);
        }
        DeferXTaskRepository.MutationRow row = locked.get();
        if (row.status() == DeferXTaskRepository.STATUS_PROCESSING) {
            return MutationOutcome.noSync(RescheduleResult.ALREADY_CLAIMED);
        }
        if (row.status() != DeferXTaskRepository.STATUS_PENDING) {
            return MutationOutcome.noSync(RescheduleResult.ALREADY_FINISHED);
        }
        if (alignedScheduledAt.equals(row.executeAt())) {
            return MutationOutcome.noSync(RescheduleResult.RESCHEDULED);
        }
        Instant dbNow = taskRepository.queryDbNow();
        boolean firstWait = row.attempts() == 0;
        boolean updated = taskRepository.reschedulePendingById(taskId, alignedScheduledAt, firstWait, dbNow);
        if (updated) {
            if (outerTx) {
                syncIndexAfterCommit(taskId);
            }
            return new MutationOutcome<>(RescheduleResult.RESCHEDULED, taskId);
        }
        Optional<DeferXTaskRepository.MutationRow> again = taskRepository.lockMutationRowById(taskId);
        if (again.isEmpty()) {
            return MutationOutcome.noSync(RescheduleResult.NOT_FOUND);
        }
        short current = again.get().status();
        if (current == DeferXTaskRepository.STATUS_PROCESSING) {
            return MutationOutcome.noSync(RescheduleResult.ALREADY_CLAIMED);
        }
        return MutationOutcome.noSync(RescheduleResult.ALREADY_FINISHED);
    }

    @Override
    public CancelResult cancel(UUID taskId) {
        if (taskId == null) {
            throw new IllegalArgumentException("任务 ID 不能为空");
        }
        boolean outerTx = TransactionSynchronizationManager.isActualTransactionActive();
        MutationOutcome<CancelResult> outcome = Objects.requireNonNull(
                txTemplate(outerTx).execute(status -> cancelLocated(taskId, outerTx)),
                "cancel 事务回调返回空值"
        );
        if (!outerTx && outcome.syncTaskId() != null && redisIndex != null) {
            reconcileRedisIndexSafely(outcome.syncTaskId());
        }
        return outcome.result();
    }

    @Override
    public CancelResult cancel(Class<?> eventType, Object key) {
        PreparedKeyLookup lookup = prepareKeyLookup(eventType, key);
        boolean outerTx = TransactionSynchronizationManager.isActualTransactionActive();
        MutationOutcome<CancelResult> outcome = Objects.requireNonNull(
                txTemplate(outerTx).execute(status -> {
                    Optional<UUID> located = taskRepository.findActiveIdByActiveKey(
                            lookup.eventTypeName(), lookup.activeKey());
                    if (located.isEmpty()) {
                        return MutationOutcome.noSync(CancelResult.NOT_FOUND);
                    }
                    // 一旦按键定位到具体 ID，后续只对该 ID 裁决，不改追同键新任务
                    return cancelLocated(located.get(), outerTx);
                }),
                "cancel 事务回调返回空值"
        );
        if (!outerTx && outcome.syncTaskId() != null && redisIndex != null) {
            reconcileRedisIndexSafely(outcome.syncTaskId());
        }
        return outcome.result();
    }

    /**
     * 先锁定已定位任务，再按该行当前状态分类；不能把条件更新零行直接当成 NOT_FOUND。
     */
    private MutationOutcome<CancelResult> cancelLocated(UUID taskId, boolean outerTx) {
        Optional<DeferXTaskRepository.MutationRow> locked = taskRepository.lockMutationRowById(taskId);
        if (locked.isEmpty()) {
            return MutationOutcome.noSync(CancelResult.NOT_FOUND);
        }
        DeferXTaskRepository.MutationRow row = locked.get();
        if (row.status() == DeferXTaskRepository.STATUS_PROCESSING) {
            return MutationOutcome.noSync(CancelResult.ALREADY_CLAIMED);
        }
        if (row.status() != DeferXTaskRepository.STATUS_PENDING) {
            return MutationOutcome.noSync(CancelResult.ALREADY_FINISHED);
        }
        Instant dbNow = taskRepository.queryDbNow();
        boolean cancelled = taskRepository.cancelPendingById(taskId, dbNow);
        if (cancelled) {
            if (outerTx) {
                syncIndexAfterCommit(taskId);
            }
            return new MutationOutcome<>(CancelResult.CANCELLED, taskId);
        }
        Optional<DeferXTaskRepository.MutationRow> again = taskRepository.lockMutationRowById(taskId);
        if (again.isEmpty()) {
            return MutationOutcome.noSync(CancelResult.NOT_FOUND);
        }
        short current = again.get().status();
        if (current == DeferXTaskRepository.STATUS_PROCESSING) {
            return MutationOutcome.noSync(CancelResult.ALREADY_CLAIMED);
        }
        return MutationOutcome.noSync(CancelResult.ALREADY_FINISHED);
    }

    @Override
    public Optional<DeferXSnapshot> find(UUID taskId) {
        if (taskId == null) {
            throw new IllegalArgumentException("任务 ID 不能为空");
        }
        boolean outerTx = TransactionSynchronizationManager.isActualTransactionActive();
        return Objects.requireNonNull(
                txTemplate(outerTx).execute(status -> taskRepository.findActiveSnapshotById(taskId)),
                "find 事务回调返回空值"
        );
    }

    @Override
    public Optional<DeferXSnapshot> find(Class<?> eventType, Object key) {
        PreparedKeyLookup lookup = prepareKeyLookup(eventType, key);
        boolean outerTx = TransactionSynchronizationManager.isActualTransactionActive();
        return Objects.requireNonNull(
                txTemplate(outerTx).execute(status ->
                        taskRepository.findActiveSnapshotByActiveKey(lookup.eventTypeName(), lookup.activeKey())),
                "find 事务回调返回空值"
        );
    }

    /**
     * 在进入事务前解析事件注册、校验业务标识类型并编码 active_key。
     */
    private PreparedKeyLookup prepareKeyLookup(Class<?> eventType, Object key) {
        if (eventType == null) {
            throw new IllegalArgumentException("事件类型 eventType 不能为空");
        }
        if (key == null) {
            throw new IllegalArgumentException("业务标识 key 不能为空");
        }
        DeferXEventMetadata metadata = eventRegistry.requireByEventClass(eventType);
        DeferXKeyDescriptor keyDescriptor = metadata.keyDescriptor();
        if (keyDescriptor == null) {
            throw new IllegalArgumentException(
                    "事件 [" + metadata.eventTypeName() + "] 未声明 @DeferXKey，不能按业务标识操作"
            );
        }
        keyDescriptor.keyType().verifyRuntimeValueType(key, metadata.eventTypeName());
        String businessKey = keyDescriptor.keyType().encode(key);
        byte[] activeKey = DeferXTextRules.validateBusinessKeyAndEncodeUtf8(businessKey);
        return new PreparedKeyLookup(metadata.eventTypeName(), activeKey);
    }

    private record PreparedSchedule(
            DeferXEventMetadata metadata,
            String businessKey,
            byte[] activeKey,
            String payload,
            String remark
    ) {
    }

    private record PreparedKeyLookup(String eventTypeName, byte[] activeKey) {
    }

    private record MutationOutcome<R>(R result, UUID syncTaskId) {
        private static <R> MutationOutcome<R> noSync(R result) {
            return new MutationOutcome<>(result, null);
        }
    }
}
