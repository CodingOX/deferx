package io.github.codingox.deferx.internal.worker;

import io.github.codingox.deferx.DeferXContext;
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
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.ListenerEvent;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.ListenerOutcome;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.TaskSuccessEvent;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.TerminalFailureEvent;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.WritebackEvent;
import io.github.codingox.deferx.internal.worker.WorkerFailurePolicy.FailureDecision;
import io.github.codingox.deferx.internal.worker.WorkerLeaseStore.RetryWrite;
import io.github.codingox.deferx.internal.worker.WorkerLeaseStore.StoreTxResult;
import io.github.codingox.deferx.internal.worker.WorkerLeaseStore.SuccessWrite;
import io.github.codingox.deferx.internal.worker.WorkerLeaseStore.TerminalFailureWrite;
import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.LongPredicate;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

/**
 * Worker 已领取任务执行器（包私有深模块）：收拢在途续租注册表、独立续租调度池、
 * 路由与载荷解码、交接前世代/失权复核、Spring 代理监听调用，以及有界同轮回写重试。
 *
 * <p>调用方（{@link DeferXWorker}）只需管理生命周期、执行槽预留与领取世代，
 * 并通过 {@link #execute(ClaimedTask, BooleanSupplier)} 将已确认提交的领取结果交由本模块执行。
 * 续租句柄与在途映射完全内聚于本模块，短任务完成后立即取消续租定时任务并清理延迟队列。</p>
 *
 * @author CodingOX
 * @since 2026-12-28
 */
final class WorkerTaskExecutor {

    private static final Log log = LogFactory.getLog(WorkerTaskExecutor.class);
    static final int MAX_WRITEBACK_ATTEMPTS = 3;
    static final long[] WRITEBACK_RETRY_BACKOFF_MS = {150L, 300L};
    static final long MIN_WRITEBACK_RETRY_WINDOW_MS = 1_000L;
    static final long MAX_WRITEBACK_RETRY_WINDOW_MS = 5_000L;

    private final int concurrency;
    private final Duration leaseDuration;
    private final Duration renewInterval;
    private final WorkerLeaseStore leaseStore;
    private final DeferXEventRegistry eventRegistry;
    private final DeferXEventCodec eventCodec;
    private final WorkerFailurePolicy failurePolicy;
    private final DeferXRedisIndex redisIndex;
    private final WorkerObservability observability;
    private final Runnable onRetryScheduled;
    private final LongSupplier nanoClock;
    private final LongPredicate backoffWaiter;

    private final ConcurrentMap<UUID, RenewLeaseHandle> inFlight = new ConcurrentHashMap<>();
    private volatile ScheduledThreadPoolExecutor renewScheduler;

    WorkerTaskExecutor(
            int concurrency,
            Duration leaseDuration,
            Duration renewInterval,
            WorkerLeaseStore leaseStore,
            DeferXEventRegistry eventRegistry,
            DeferXEventCodec eventCodec,
            WorkerFailurePolicy failurePolicy,
            DeferXRedisIndex redisIndex,
            WorkerObservability observability,
            Runnable onRetryScheduled) {
        this(concurrency, leaseDuration, renewInterval, leaseStore, eventRegistry, eventCodec,
                failurePolicy, redisIndex, observability, onRetryScheduled,
                System::nanoTime, WorkerTaskExecutor::awaitWritebackRetryBackoff);
    }

    WorkerTaskExecutor(
            int concurrency,
            Duration leaseDuration,
            Duration renewInterval,
            WorkerLeaseStore leaseStore,
            DeferXEventRegistry eventRegistry,
            DeferXEventCodec eventCodec,
            WorkerFailurePolicy failurePolicy,
            DeferXRedisIndex redisIndex,
            WorkerObservability observability,
            Runnable onRetryScheduled,
            LongSupplier nanoClock,
            LongPredicate backoffWaiter) {
        this.concurrency = Math.max(1, concurrency);
        this.leaseDuration = Objects.requireNonNull(leaseDuration, "leaseDuration 不能为空");
        this.renewInterval = Objects.requireNonNull(renewInterval, "renewInterval 不能为空");
        this.leaseStore = Objects.requireNonNull(leaseStore, "leaseStore 不能为空");
        this.eventRegistry = Objects.requireNonNull(eventRegistry, "eventRegistry 不能为空");
        this.eventCodec = Objects.requireNonNull(eventCodec, "eventCodec 不能为空");
        this.failurePolicy = Objects.requireNonNull(failurePolicy, "failurePolicy 不能为空");
        this.redisIndex = redisIndex;
        this.observability = Objects.requireNonNull(observability, "observability 不能为空");
        this.onRetryScheduled = onRetryScheduled != null ? onRetryScheduled : () -> { };
        this.nanoClock = Objects.requireNonNull(nanoClock, "nanoClock 不能为空");
        this.backoffWaiter = Objects.requireNonNull(backoffWaiter, "backoffWaiter 不能为空");
    }

    /**
     * 启动独立续租调度池（由 {@link DeferXWorker#start()} 在生命周期锁内调用）。
     */
    void start() {
        renewScheduler = newRenewScheduler();
    }

    /**
     * 停止独立续租调度池并等待在途续租线程在关停预算内退出（由 {@link DeferXWorker#stop()} 在执行池等待结束后调用）。
     */
    void stop(long deadlineNanos) {
        ScheduledExecutorService renew = renewScheduler;
        renewScheduler = null;
        if (renew != null) {
            renew.shutdownNow();
            long remainingMs = remainingMillis(deadlineNanos);
            try {
                if (!renew.awaitTermination(Math.max(0L, remainingMs), TimeUnit.MILLISECONDS)) {
                    log.warn("DeferX Worker 续租线程关停超时");
                }
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
            }
        }
    }

    /**
     * 包内只读探针：确认续租调度器已开启 {@code removeOnCancelPolicy}，避免短任务取消后滞留延迟队列。
     */
    boolean isRenewRemoveOnCancelEnabled() {
        ScheduledThreadPoolExecutor scheduler = renewScheduler;
        return scheduler != null && scheduler.getRemoveOnCancelPolicy();
    }

    /**
     * 包内只读探针：确认续租调度器延迟队列当前为空。
     */
    boolean isRenewQueueEmpty() {
        ScheduledThreadPoolExecutor scheduler = renewScheduler;
        return scheduler == null || scheduler.getQueue().isEmpty();
    }

    /**
     * 包内只读探针：当前在途续租表大小（仅供单元测试验证清理不泄漏）。
     */
    int inFlightCount() {
        return inFlight.size();
    }

    /**
     * 执行单条已确认领取的任务：路由校验 → 登记轻量续租句柄 → 解码 → 交接复核 → 调用监听 → 回写结果。
     */
    void execute(ClaimedTask claimed, BooleanSupplier generationClosed) {
        if (generationClosed.getAsBoolean()) {
            log.info("DeferX Worker 执行前已关停或切换世代，跳过监听交接: " + claimed.taskId());
            emitHandoff(claimed, HandoffOutcome.SKIPPED_SHUTDOWN, null);
            return;
        }
        DeferXEventMetadata metadata = eventRegistry.findByTypeName(claimed.eventType());
        if (metadata == null) {
            log.warn("DeferX 未找到事件类型路由，跳过监听执行: taskId=" + claimed.taskId()
                    + ", eventType=" + claimed.eventType());
            emitHandoff(claimed, HandoffOutcome.SKIPPED_ROUTE_MISSING, null);
            applyFailureDecision(claimed, failurePolicy.decideRoutingFailure(claimed.attempts(), claimed.maxAttempts()));
            return;
        }
        // 先按本轮领取登记轻量续租句柄（不含载荷），避免解码停顿期间被同任务新领取覆盖后续续租表项
        RenewLeaseHandle renewHandle = new RenewLeaseHandle(
                claimed.taskId(), claimed.claimToken(), claimed.ownershipLost());
        inFlight.put(claimed.taskId(), renewHandle);
        try {
            Object event;
            try {
                event = eventCodec.decode(claimed.payload(), metadata, claimed.businessKey());
            } catch (RuntimeException ex) {
                FailureDecision decodeDecision = failurePolicy.decideDecodeFailure(
                        metadata, claimed.attempts(), claimed.maxAttempts(), ex);
                // 仅输出脱敏分类与任务元信息，避免异常消息或堆栈泄露原始 business_key/载荷片段
                log.warn("DeferX 任务载荷解码失败: taskId=" + claimed.taskId()
                        + ", eventType=" + claimed.eventType()
                        + ", reason=" + decodeDecision.lastError());
                emitHandoff(claimed, HandoffOutcome.SKIPPED_DECODE_FAILED, null);
                applyFailureDecision(claimed, decodeDecision);
                return;
            }
            scheduleNextRenew(renewHandle);
            // 领取提交确认之后、监听入口计时之前触发，仅供受控注入交接等待
            observability.notifyBeforeHandoff(claimed.taskId(), claimed.claimToken(), claimed.eventType());
            if (claimed.ownershipLost().get()) {
                log.warn("DeferX 交接前已明确失权，跳过监听执行: " + claimed.taskId());
                emitHandoff(claimed, HandoffOutcome.SKIPPED_OWNERSHIP_LOST, null);
                return;
            }
            // 在真实进入业务监听的接手点与 stop() 关闸之间加短临界区复核世代，
            // 杜绝关停或零预算重启后仍在排队/解码的任务首次进入业务监听。
            if (generationClosed.getAsBoolean()) {
                log.info("DeferX Worker 交接前已关停或切换世代，跳过监听执行: " + claimed.taskId());
                emitHandoff(claimed, HandoffOutcome.SKIPPED_SHUTDOWN, null);
                return;
            }
            // 监听入口单调时钟必须采在 onBeforeHandoff 之后，确保交接等待只计入 HANDOFF
            long listenerEnteredAtNanos = nanoClock.getAsLong();
            Long committedAtNanos = claimed.trace().claimCommittedAtNanos();
            Long handoffNanos = committedAtNanos != null
                    ? Math.max(0L, listenerEnteredAtNanos - committedAtNanos)
                    : null;
            emitHandoff(claimed, HandoffOutcome.ENTERED, handoffNanos);
            // 领取事务已提交。监听不得包在任何 DeferX 事务内，以免占用回写连接。
            Throwable failure = invokeListener(metadata, event, claimed, listenerEnteredAtNanos);
            if (failure == null) {
                completeSuccess(claimed);
                return;
            }
            applyFailureDecision(claimed, failurePolicy.decideListenerFailure(
                    metadata, claimed.attempts(), claimed.maxAttempts(), failure));
        } finally {
            // 立即取消本轮在途续租定时任务并清理队列引用，防止已完成任务的定时闭包长期滞留
            renewHandle.finish();
            inFlight.remove(claimed.taskId(), renewHandle);
        }
    }

    /**
     * 发射交接阶段诊断事件（供领取循环关停跳过与本模块内部复用）。
     */
    void emitHandoff(ClaimedTask claimed, HandoffOutcome outcome, Long durationNanos) {
        observability.emitHandoff(new HandoffEvent(
                claimed.taskId(),
                claimed.claimToken(),
                claimed.eventType(),
                claimed.trace().discoverySource(),
                outcome,
                durationNanos));
    }

    private ScheduledThreadPoolExecutor newRenewScheduler() {
        AtomicInteger renewThreadSeq = new AtomicInteger();
        // 续租并发与执行槽同宽：单个任务的行锁等待不能占满全部续租能力；
        // 开启 removeOnCancelPolicy 确保短任务完成后取消的续租任务立即移出延迟队列，不积压内存。
        ScheduledThreadPoolExecutor executor = new ScheduledThreadPoolExecutor(concurrency, r -> {
            Thread t = new Thread(r, "deferx-worker-renew-" + renewThreadSeq.incrementAndGet());
            t.setDaemon(true);
            return t;
        });
        executor.setRemoveOnCancelPolicy(true);
        return executor;
    }

    /**
     * 按 renew-interval 为在途任务排队下一次续租。在途续租未结束前不重叠发起；已明确失权或完成后不再续租。
     */
    private void scheduleNextRenew(RenewLeaseHandle handle) {
        ScheduledThreadPoolExecutor scheduler = renewScheduler;
        if (scheduler == null || !handle.isActive() || inFlight.get(handle.taskId()) != handle) {
            return;
        }
        try {
            ScheduledFuture<?> future = scheduler.schedule(
                    () -> runOneRenew(handle), renewInterval.toMillis(), TimeUnit.MILLISECONDS);
            handle.track(future);
            if (inFlight.get(handle.taskId()) != handle) {
                handle.cancelCurrent(future);
            }
        } catch (RejectedExecutionException ignored) {
            // 续租调度器已关停，不再发起
        }
    }

    private void runOneRenew(RenewLeaseHandle handle) {
        if (!handle.isActive() || inFlight.get(handle.taskId()) != handle) {
            return;
        }
        try {
            DbOutcomeKind outcome = renewLease(handle);
            if (outcome == DbOutcomeKind.EXPLICIT_REFUSAL) {
                // 仅 DB 锁后明确拒绝才标记失权并停止后续续租
                handle.ownershipLost().set(true);
                handle.finish();
                return;
            }
            if (outcome != DbOutcomeKind.COMMITTED) {
                log.warn("DeferX 续租未确认成功（不视为明确失权）: taskId="
                        + handle.taskId() + ", outcome=" + outcome);
            }
        } catch (RuntimeException ex) {
            // 锁超时或 SQL 异常不是明确失权，由独立恢复流程按 DB 实际租约处理
            log.warn("DeferX 续租失败: " + handle.taskId(), ex);
        } finally {
            if (handle.isActive() && inFlight.get(handle.taskId()) == handle) {
                scheduleNextRenew(handle);
            }
        }
    }

    /**
     * 短事务锁主键后另采 DB 时间：租约仍有效才延长；跨过旧租约则明确拒绝，影响行数 0，租约保持原值。
     */
    private DbOutcomeKind renewLease(RenewLeaseHandle handle) {
        return dispatchDbCall(leaseStore.renewLease(handle.taskId(), handle.claimToken(), leaseDuration)).outcome();
    }

    private Throwable invokeListener(
            DeferXEventMetadata metadata, Object event, ClaimedTask claimed, long listenerEnteredAtNanos) {
        DeferXContext context = new WorkerDeferXContext(
                claimed.taskId(), claimed.attempts(), claimed.maxAttempts());
        Throwable cause = metadata.invokeListener(event, context);
        long durationNanos = Math.max(0L, nanoClock.getAsLong() - listenerEnteredAtNanos);
        if (cause == null) {
            observability.emitListener(new ListenerEvent(
                    claimed.taskId(), claimed.claimToken(), claimed.eventType(),
                    claimed.attempts(), claimed.maxAttempts(), ListenerOutcome.SUCCESS, durationNanos));
            return null;
        }
        observability.emitListener(new ListenerEvent(
                claimed.taskId(), claimed.claimToken(), claimed.eventType(),
                claimed.attempts(), claimed.maxAttempts(), ListenerOutcome.EXCEPTION, durationNanos));
        // 原始异常只用于失败分类；消息、cause 和 suppressed 都可能含业务数据。
        log.warn("DeferX 监听执行失败: taskId=" + claimed.taskId()
                + ", eventType=" + claimed.eventType()
                + ", errorType=" + cause.getClass().getName());
        return cause;
    }

    /**
     * 将统一失败裁决分派到重试回写或最终失败回写（同轮回写仍受本轮 token、租约和有界重试保护）。
     */
    private void applyFailureDecision(ClaimedTask claimed, FailureDecision decision) {
        if (decision instanceof FailureDecision.Retry retry) {
            completeRetryPending(claimed, retry.backoff(), retry.lastError());
        } else if (decision instanceof FailureDecision.TerminalFail fail) {
            completeTerminalFailure(claimed, fail.lastError(), fail.category(), fail.subReason());
        }
    }

    private void completeRetryPending(ClaimedTask claimed, Duration backoff, String lastError) {
        StoreTxResult<RetryWrite> result = retryWriteback(
                claimed,
                DbOperation.COMPLETE_RETRY_PENDING,
                () -> dispatchDbCall(leaseStore.scheduleRetry(
                        claimed.taskId(), claimed.claimToken(), backoff, lastError)));
        if (result.outcome() != DbOutcomeKind.COMMITTED) {
            if (result.outcome() != DbOutcomeKind.EXPLICIT_REFUSAL) {
                log.warn("DeferX 失败重试回写未确认成功: taskId=" + claimed.taskId()
                        + ", outcome=" + result.outcome(), result.error());
            }
            return;
        }
        RetryWrite write = result.value();
        if (write == null) {
            return;
        }
        if (write.executeAt() != null && redisIndex != null) {
            try {
                redisIndex.enqueue(write.taskId(), write.executeAt().toEpochMilli());
            } catch (RuntimeException ex) {
                log.warn("DeferX 失败重试后写入 Redis 索引失败: " + write.taskId(), ex);
            }
        }
        onRetryScheduled.run();
    }

    /**
     * 监听失败/不可重试/解码或无路由耗尽：仍持有本轮 token 且租约未过期时写 FAILED。
     * 仅在 DB 确认 {@code COMMITTED} 后发射最终失败事件与脱敏结构化日志。
     */
    private void completeTerminalFailure(
            ClaimedTask claimed,
            String lastError,
            TerminalFailureCategory category,
            TerminalFailureSubReason subReason) {
        StoreTxResult<TerminalFailureWrite> result = retryWriteback(
                claimed,
                DbOperation.COMPLETE_TERMINAL_FAILED,
                () -> dispatchDbCall(leaseStore.markTerminalFailed(
                        claimed.taskId(), claimed.claimToken(), lastError)));
        if (result.outcome() != DbOutcomeKind.COMMITTED || result.value() == null) {
            if (result.outcome() != DbOutcomeKind.EXPLICIT_REFUSAL) {
                log.warn("DeferX 最终失败回写未确认成功: taskId=" + claimed.taskId()
                        + ", outcome=" + result.outcome(), result.error());
            }
            return;
        }
        observability.emitTerminalFailure(new TerminalFailureEvent(
                claimed.taskId(),
                claimed.claimToken(),
                claimed.eventType(),
                claimed.attempts(),
                claimed.maxAttempts(),
                category,
                subReason,
                lastError,
                result.value().finishedAt()));
    }

    /**
     * 成功回写短事务：锁主键、新采样 DB 时间，仅当仍持有本轮执行权才写 SUCCESS。
     * 仅在 DB 确认 {@code COMMITTED} 后发射 {@link TaskSuccessEvent}，计划到终态时延严格基于纯 DB 时钟。
     */
    private void completeSuccess(ClaimedTask claimed) {
        StoreTxResult<SuccessWrite> result = retryWriteback(
                claimed,
                DbOperation.COMPLETE_SUCCESS,
                () -> dispatchDbCall(leaseStore.completeSuccess(claimed.taskId(), claimed.claimToken())));
        if (result.outcome() != DbOutcomeKind.COMMITTED || result.value() == null) {
            if (result.outcome() != DbOutcomeKind.EXPLICIT_REFUSAL) {
                log.warn("DeferX 成功回写未确认成功: taskId=" + claimed.taskId()
                        + ", outcome=" + result.outcome(), result.error());
            }
            return;
        }
        Instant scheduledAt = result.value().scheduledAt();
        Instant finishedAt = result.value().finishedAt();
        Long scheduledToFinishedMillis = (scheduledAt != null && finishedAt != null)
                ? Duration.between(scheduledAt, finishedAt).toMillis()
                : null;
        observability.emitTaskSuccess(new TaskSuccessEvent(
                claimed.taskId(),
                claimed.claimToken(),
                claimed.eventType(),
                claimed.attempts(),
                scheduledAt,
                finishedAt,
                scheduledToFinishedMillis));
    }

    /**
     * 有界同轮回写重试：仅对连接获取失败、锁/SQL 失败与提交未知在预算内使用同一 {@code claimToken}
     * 重试同一轮原结果，绝不重跑监听；遇 {@code COMMITTED} 或 {@code EXPLICIT_REFUSAL} 立即结束
     * （明确拒绝置 {@code ownershipLost=true}）。超出尝试次数或单调时钟窗口后退出，交由 DB 实际租约恢复。
     */
    private <T> StoreTxResult<T> retryWriteback(
            ClaimedTask claimed, DbOperation op, Supplier<StoreTxResult<T>> attempt) {
        long windowMs = Math.min(
                Math.max(leaseDuration.toMillis() / 2L, MIN_WRITEBACK_RETRY_WINDOW_MS),
                MAX_WRITEBACK_RETRY_WINDOW_MS);
        long deadlineNanos = nanoClock.getAsLong() + TimeUnit.MILLISECONDS.toNanos(windowMs);
        StoreTxResult<T> result = null;
        for (int attemptIndex = 1; attemptIndex <= MAX_WRITEBACK_ATTEMPTS; attemptIndex++) {
            result = attempt.get();
            DbOutcomeKind outcome = result.outcome();
            observability.emitWriteback(new WritebackEvent(
                    claimed.taskId(),
                    claimed.claimToken(),
                    claimed.eventType(),
                    op,
                    attemptIndex,
                    outcome,
                    result.durationNanos(),
                    result.detail()));
            if (outcome == DbOutcomeKind.COMMITTED) {
                return result;
            }
            if (outcome == DbOutcomeKind.EXPLICIT_REFUSAL) {
                // DB 已明确拒收本轮回写，标记失权并立刻停止后续同轮重试与续租
                claimed.ownershipLost().set(true);
                return result;
            }
            if (claimed.ownershipLost().get()
                    || !isRetryableWritebackOutcome(outcome)
                    || attemptIndex >= MAX_WRITEBACK_ATTEMPTS) {
                return result;
            }
            long backoffMs = WRITEBACK_RETRY_BACKOFF_MS[attemptIndex - 1];
            long remainingNanos = deadlineNanos - nanoClock.getAsLong();
            if (remainingNanos <= TimeUnit.MILLISECONDS.toNanos(backoffMs)) {
                log.warn("DeferX 同轮回写重试预算耗尽: op=" + op
                        + ", taskId=" + claimed.taskId()
                        + ", attempts=" + attemptIndex
                        + ", lastOutcome=" + outcome);
                return result;
            }
            if (!backoffWaiter.test(backoffMs)) {
                return result;
            }
            if (claimed.ownershipLost().get() || nanoClock.getAsLong() >= deadlineNanos) {
                return result;
            }
        }
        return result;
    }

    private <T> StoreTxResult<T> dispatchDbCall(StoreTxResult<T> result) {
        observability.notifyDbCall(result.dbCall());
        return result;
    }

    private long remainingMillis(long deadlineNanos) {
        long remainingNanos = deadlineNanos - nanoClock.getAsLong();
        if (remainingNanos <= 0L) {
            return 0L;
        }
        return TimeUnit.NANOSECONDS.toMillis(remainingNanos);
    }

    private static boolean isRetryableWritebackOutcome(DbOutcomeKind outcome) {
        return outcome == DbOutcomeKind.CONNECTION_ACQUISITION_FAILED
                || outcome == DbOutcomeKind.DB_LOCK_OR_SQL_FAILED
                || outcome == DbOutcomeKind.COMMIT_UNKNOWN;
    }

    private static boolean awaitWritebackRetryBackoff(long backoffMs) {
        CountDownLatch wait = new CountDownLatch(1);
        try {
            wait.await(backoffMs, TimeUnit.MILLISECONDS);
            return true;
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    record RoundTrace(DiscoverySource discoverySource, Long discoveredAtNanos, Long claimCommittedAtNanos) {
    }

    record ClaimedTask(
            UUID taskId,
            UUID claimToken,
            String eventType,
            String payload,
            String businessKey,
            int attempts,
            int maxAttempts,
            AtomicBoolean ownershipLost,
            RoundTrace trace
    ) {
    }

    /**
     * 轻量续租句柄：仅持有任务标识、本轮领取标识、失权状态与在途定时 Future，
     * 绝不引用 {@link ClaimedTask} 或原始载荷，确保短任务完成后可立刻取消并释放堆内存。
     */
    private static final class RenewLeaseHandle {
        private final UUID taskId;
        private final UUID claimToken;
        private final AtomicBoolean ownershipLost;
        private final AtomicBoolean finished = new AtomicBoolean(false);
        private final AtomicReference<ScheduledFuture<?>> nextRenew = new AtomicReference<>();

        private RenewLeaseHandle(UUID taskId, UUID claimToken, AtomicBoolean ownershipLost) {
            this.taskId = taskId;
            this.claimToken = claimToken;
            this.ownershipLost = ownershipLost;
        }

        UUID taskId() {
            return taskId;
        }

        UUID claimToken() {
            return claimToken;
        }

        AtomicBoolean ownershipLost() {
            return ownershipLost;
        }

        boolean isActive() {
            return !finished.get() && !ownershipLost.get();
        }

        void track(ScheduledFuture<?> future) {
            ScheduledFuture<?> previous = nextRenew.getAndSet(future);
            if (previous != null && previous != future) {
                previous.cancel(false);
            }
            if (!isActive() && nextRenew.compareAndSet(future, null)) {
                future.cancel(false);
            }
        }

        void cancelCurrent(ScheduledFuture<?> future) {
            if (nextRenew.compareAndSet(future, null)) {
                future.cancel(false);
            }
        }

        void finish() {
            finished.set(true);
            ScheduledFuture<?> current = nextRenew.getAndSet(null);
            if (current != null) {
                current.cancel(false);
            }
        }
    }

    private record WorkerDeferXContext(UUID taskId, int attempt, int maxAttempts) implements DeferXContext {
    }
}
