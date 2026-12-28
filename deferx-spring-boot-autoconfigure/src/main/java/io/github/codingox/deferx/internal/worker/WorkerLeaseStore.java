package io.github.codingox.deferx.internal.worker;

import io.github.codingox.deferx.TerminalFailureCategory;
import io.github.codingox.deferx.TerminalFailureSubReason;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.DbCallEvent;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.DbOutcomeKind;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.TerminalFailureEvent;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

/**
 * Worker 持久化与租约短事务内部接缝（包私有，非公开 SPI）。
 *
 * <p>职责边界：
 * <ul>
 *   <li>{@link DeferXWorker} 负责并发槽位、唤醒节拍、续租调度、监听执行、同轮有界回写重试与观测通知分发；</li>
 *   <li>{@code WorkerLeaseStore} 负责短事务边界、超时作用域、锁后 DB 时间裁决、租约与 token 栅栏以及 DB 异常四分类。</li>
 * </ul>
 * 数据库执行事实统一收敛在返回的不可变 {@link DbCallEvent} 中，绝不反向依赖观测或诊断观察者。</p>
 *
 * @author CodingOX
 * @since 2026-12-28
 */
interface WorkerLeaseStore {

    /**
     * 非锁定查询当前到期可领取的任务 ID 列表，并返回本次只读查询的诊断事实。
     */
    ReadIdsResult listDueTaskIds(int limit);

    /**
     * 非锁定查询当前租约已过期的 PROCESSING 任务 ID 列表，并返回本次只读查询的诊断事实。
     */
    ReadIdsResult listExpiredProcessingIds(int limit);

    /**
     * 短事务领取：锁主键后重采 DB 时间，仅当任务仍为 PENDING、已到期且未耗尽尝试次数时写入 PROCESSING。
     */
    StoreTxResult<ClaimedRow> claim(
            UUID taskId, UUID claimToken, Duration leaseDuration, Duration maxDuration);

    /**
     * 短事务续租：锁主键后重采 DB 时间，仅当仍持有本轮 token 且租约未过期时延长租约（不超过最大执行期限）。
     */
    StoreTxResult<Boolean> renewLease(UUID taskId, UUID claimToken, Duration leaseDuration);

    /**
     * 短事务成功回写：锁主键后重采 DB 时间，仅当仍持有本轮执行权时写入 SUCCESS。
     */
    StoreTxResult<SuccessWrite> completeSuccess(UUID taskId, UUID claimToken);

    /**
     * 短事务重试回写：锁主键后重采 DB 时间，使用 {@code dbNow.plus(backoff)} 计算下次执行时间并写回 PENDING。
     */
    StoreTxResult<RetryWrite> scheduleRetry(
            UUID taskId, UUID claimToken, Duration backoff, String lastError);

    /**
     * 短事务最终失败回写：锁主键后重采 DB 时间，仅当仍持有本轮执行权时写入 FAILED。
     */
    StoreTxResult<TerminalFailureWrite> markTerminalFailed(
            UUID taskId, UUID claimToken, String lastError);

    /**
     * 短事务过期恢复：锁主键后重采 DB 时间，确认租约已过期后回调纯内存 {@link RecoveryPolicy}，
     * 再按锁后 DB 时间写回 PENDING 或终态 FAILED。
     */
    StoreTxResult<RecoveryWrite> recoverExpired(UUID taskId, RecoveryPolicy policy);

    /**
     * 只读候选发现查询结果：始终携带唯一一份 {@link DbCallEvent}，失败时保留原始异常交由调用方传播。
     */
    record ReadIdsResult(
            DbCallEvent dbCall,
            List<UUID> ids,
            RuntimeException failure) {
        static ReadIdsResult success(DbCallEvent dbCall, List<UUID> ids) {
            return new ReadIdsResult(
                    Objects.requireNonNull(dbCall, "dbCall 不能为空"),
                    ids == null ? List.of() : List.copyOf(ids),
                    null);
        }

        static ReadIdsResult failed(DbCallEvent dbCall, RuntimeException failure) {
            return new ReadIdsResult(
                    Objects.requireNonNull(dbCall, "dbCall 不能为空"),
                    List.of(),
                    Objects.requireNonNull(failure, "failure 不能为空"));
        }
    }

    /**
     * 短事务执行结果：组合唯一一份 {@link DbCallEvent} 数据库执行事实，不重复存放字段。
     * {@code committedAtNanos} 仅在真实提交确认后立刻采样，供交接耗时等单调时钟统计使用。
     */
    record StoreTxResult<T>(
            DbCallEvent dbCall,
            T value,
            Throwable error,
            Long committedAtNanos,
            String eventType) {

        public StoreTxResult {
            Objects.requireNonNull(dbCall, "dbCall 不能为空");
        }

        DbOutcomeKind outcome() {
            return dbCall.outcome();
        }

        long durationNanos() {
            return dbCall.durationNanos();
        }

        Instant taskExecuteAt() {
            return dbCall.taskExecuteAt();
        }

        Instant dbNowAfterLock() {
            return dbCall.dbNowAfterLock();
        }

        String detail() {
            return dbCall.detail();
        }

        static <T> StoreTxResult<T> committed(
                DbCallEvent dbCall, T value, Long committedAtNanos, String eventType) {
            return new StoreTxResult<>(dbCall, value, null, committedAtNanos, eventType);
        }

        static <T> StoreTxResult<T> refused(DbCallEvent dbCall, String eventType) {
            return new StoreTxResult<>(dbCall, null, null, null, eventType);
        }

        static <T> StoreTxResult<T> failed(DbCallEvent dbCall, Throwable error, String eventType) {
            return new StoreTxResult<>(dbCall, null, error, null, eventType);
        }
    }

    /**
     * 领取提交后返回的持久化行快照（不含 Worker 执行期状态）。
     */
    record ClaimedRow(
            UUID taskId,
            UUID claimToken,
            String eventType,
            String payload,
            String businessKey,
            int attempts,
            int maxAttempts) {
    }

    record SuccessWrite(Instant scheduledAt, Instant finishedAt) {
    }

    record RetryWrite(UUID taskId, Instant executeAt) {
    }

    record TerminalFailureWrite(Instant finishedAt) {
    }

    record RecoveryWrite(
            UUID taskId,
            Instant executeAt,
            TerminalFailureEvent terminalFailure) {

        static RecoveryWrite pending(UUID taskId, Instant executeAt) {
            return new RecoveryWrite(taskId, executeAt, null);
        }

        static RecoveryWrite failed(
                UUID taskId,
                UUID claimToken,
                String eventType,
                int attempts,
                int maxAttempts,
                String lastError,
                TerminalFailureSubReason subReason,
                Instant finishedAt) {
            return new RecoveryWrite(taskId, null, new TerminalFailureEvent(
                    taskId,
                    claimToken,
                    eventType,
                    attempts,
                    maxAttempts,
                    TerminalFailureCategory.LEASE_EXPIRED_EXHAUSTED,
                    subReason,
                    lastError,
                    finishedAt));
        }
    }

    /**
     * 过期恢复纯内存决策策略（包私有，非公开 SPI）。
     * 仅允许本地注册表查找、退避计算与分类决策，禁止任何 I/O、业务回调或嵌套事务。
     */
    @FunctionalInterface
    interface RecoveryPolicy {
        RecoveryDecision decide(String eventType, int attempts, int maxAttempts);
    }

    /**
     * 过期恢复纯内存决策结果。
     */
    record RecoveryDecision(
            boolean terminalFailed,
            Duration retryBackoff,
            String lastError,
            TerminalFailureSubReason terminalSubReason) {

        static RecoveryDecision retry(Duration retryBackoff, String lastError) {
            return new RecoveryDecision(
                    false,
                    Objects.requireNonNull(retryBackoff, "retryBackoff 不能为空"),
                    lastError,
                    null);
        }

        static RecoveryDecision fail(String lastError, TerminalFailureSubReason subReason) {
            return new RecoveryDecision(
                    true,
                    Duration.ZERO,
                    lastError,
                    Objects.requireNonNull(subReason, "subReason 不能为空"));
        }
    }
}
