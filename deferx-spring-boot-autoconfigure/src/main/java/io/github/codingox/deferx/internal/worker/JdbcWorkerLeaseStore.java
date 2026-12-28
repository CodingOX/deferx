package io.github.codingox.deferx.internal.worker;

import io.github.codingox.deferx.internal.jdbc.DeferXDbTimeouts;
import io.github.codingox.deferx.internal.jdbc.DeferXJdbcResources;
import io.github.codingox.deferx.internal.jdbc.DeferXTaskRepository;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.DbCallEvent;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.DbOperation;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.DbOutcomeKind;
import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;
import org.springframework.jdbc.CannotGetJdbcConnectionException;
import org.springframework.transaction.CannotCreateTransactionException;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.TransactionStatus;
import org.springframework.transaction.UnexpectedRollbackException;
import org.springframework.transaction.support.DefaultTransactionDefinition;

import java.sql.SQLException;
import java.sql.SQLTransientConnectionException;
import java.time.Duration;
import java.time.Instant;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.function.Supplier;

/**
 * {@link WorkerLeaseStore} 的生产 JDBC 适配器。
 *
 * <p>集中承载 Worker 全部短事务边界、数据库时限作用域、锁后 DB 时间裁决、租约与 token 栅栏
 * 以及四类数据库失败归因（连接获取失败、锁/SQL 失败、提交结果未知、明确拒绝）。
 * 不依赖 {@link WorkerObservability} 或诊断观察者，只返回不可变执行事实交由 {@link DeferXWorker}
 * 在事务外统一分发。</p>
 *
 * @author CodingOX
 * @since 2026-12-28
 */
final class JdbcWorkerLeaseStore implements WorkerLeaseStore {

    private static final Log log = LogFactory.getLog(JdbcWorkerLeaseStore.class);

    private final DeferXTaskRepository taskRepository;
    private final PlatformTransactionManager transactionManager;

    JdbcWorkerLeaseStore(DeferXJdbcResources resources, DeferXTaskRepository taskRepository) {
        this(taskRepository, Objects.requireNonNull(resources, "resources 不能为空").transactionManager());
    }

    JdbcWorkerLeaseStore(DeferXTaskRepository taskRepository, PlatformTransactionManager transactionManager) {
        this.taskRepository = Objects.requireNonNull(taskRepository, "taskRepository 不能为空");
        this.transactionManager = Objects.requireNonNull(transactionManager, "transactionManager 不能为空");
    }

    @Override
    public ReadIdsResult listDueTaskIds(int limit) {
        return runReadOnlyQuery(DbOperation.DISCOVER_DUE, () -> taskRepository.listDueTaskIds(limit));
    }

    @Override
    public ReadIdsResult listExpiredProcessingIds(int limit) {
        return runReadOnlyQuery(
                DbOperation.DISCOVER_EXPIRED,
                () -> taskRepository.listExpiredProcessingIds(limit));
    }

    @Override
    public StoreTxResult<ClaimedRow> claim(
            UUID taskId, UUID claimToken, Duration leaseDuration, Duration maxDuration) {
        return executeShortTx(DbOperation.CLAIM, taskId, claimToken, ctx -> {
            var locked = taskRepository.lockByIdForUpdate(taskId);
            if (locked.isEmpty()) {
                ctx.setDetail("row-missing");
                return TxDecision.refused();
            }
            DeferXTaskRepository.LockedTaskRow row = locked.get();
            ctx.setEventType(row.eventType());
            ctx.setTaskExecuteAt(row.executeAt());
            Instant dbNow = taskRepository.queryWorkerDbNow();
            ctx.setDbNowAfterLock(dbNow);
            if (row.status() != DeferXTaskRepository.STATUS_PENDING) {
                ctx.setDetail("status-not-pending");
                return TxDecision.refused();
            }
            if (row.executeAt().isAfter(dbNow)) {
                ctx.setDetail("not-due");
                return TxDecision.refused();
            }
            if (row.attempts() >= row.maxAttempts()) {
                ctx.setDetail("attempts-exhausted");
                return TxDecision.refused();
            }
            int newAttempts = row.attempts() + 1;
            Instant leaseUntil = dbNow.plus(leaseDuration);
            Instant executionDeadline = dbNow.plus(maxDuration);
            if (leaseUntil.isAfter(executionDeadline)) {
                leaseUntil = executionDeadline;
            }
            ctx.markWriteStarted();
            boolean updated = taskRepository.markClaimed(
                    taskId, newAttempts, claimToken, dbNow, leaseUntil, executionDeadline);
            if (!updated) {
                ctx.setDetail("update-zero-rows");
                return TxDecision.refused();
            }
            return TxDecision.committed(new ClaimedRow(
                    taskId,
                    claimToken,
                    row.eventType(),
                    row.payload(),
                    row.businessKey(),
                    newAttempts,
                    row.maxAttempts()));
        });
    }

    @Override
    public StoreTxResult<Boolean> renewLease(UUID taskId, UUID claimToken, Duration leaseDuration) {
        return executeShortTx(DbOperation.RENEW, taskId, claimToken, ctx -> {
            var locked = taskRepository.lockByIdForUpdate(taskId);
            if (locked.isEmpty()) {
                ctx.setDetail("row-missing");
                return TxDecision.refused();
            }
            DeferXTaskRepository.LockedTaskRow row = locked.get();
            ctx.setTaskExecuteAt(row.executeAt());
            Instant dbNow = taskRepository.queryWorkerDbNow();
            ctx.setDbNowAfterLock(dbNow);
            if (row.status() != DeferXTaskRepository.STATUS_PROCESSING) {
                ctx.setDetail("status-not-processing");
                return TxDecision.refused();
            }
            if (!claimToken.equals(row.claimToken())) {
                ctx.setDetail("token-mismatch");
                return TxDecision.refused();
            }
            if (row.leaseUntil() == null || !row.leaseUntil().isAfter(dbNow)) {
                ctx.setDetail("lease-expired");
                return TxDecision.refused();
            }
            Instant newLease = dbNow.plus(leaseDuration);
            Instant deadline = row.executionDeadline();
            if (deadline != null && newLease.isAfter(deadline)) {
                newLease = deadline;
            }
            if (!newLease.isAfter(dbNow)) {
                ctx.setDetail("deadline-reached");
                return TxDecision.refused();
            }
            ctx.markWriteStarted();
            boolean updated = taskRepository.markLeaseRenewed(taskId, claimToken, newLease, dbNow);
            if (!updated) {
                ctx.setDetail("update-zero-rows");
                return TxDecision.refused();
            }
            return TxDecision.committed(Boolean.TRUE);
        });
    }

    @Override
    public StoreTxResult<SuccessWrite> completeSuccess(UUID taskId, UUID claimToken) {
        return executeShortTx(DbOperation.COMPLETE_SUCCESS, taskId, claimToken, ctx -> {
            var locked = taskRepository.lockByIdForUpdate(taskId);
            if (locked.isEmpty()) {
                ctx.setDetail("row-missing");
                return TxDecision.refused();
            }
            DeferXTaskRepository.LockedTaskRow row = locked.get();
            ctx.setTaskExecuteAt(row.executeAt());
            Instant dbNow = taskRepository.queryWorkerDbNow();
            ctx.setDbNowAfterLock(dbNow);
            if (row.status() != DeferXTaskRepository.STATUS_PROCESSING
                    || !claimToken.equals(row.claimToken())
                    || row.leaseUntil() == null
                    || !row.leaseUntil().isAfter(dbNow)) {
                ctx.setDetail("ownership-lost");
                log.warn("DeferX 成功回写未获执行权: " + taskId);
                return TxDecision.refused();
            }
            ctx.markWriteStarted();
            boolean written = taskRepository.markSuccess(taskId, claimToken, dbNow);
            if (!written) {
                ctx.setDetail("update-zero-rows");
                return TxDecision.refused();
            }
            return TxDecision.committed(new SuccessWrite(row.scheduledAt(), dbNow));
        });
    }

    @Override
    public StoreTxResult<RetryWrite> scheduleRetry(
            UUID taskId, UUID claimToken, Duration backoff, String lastError) {
        return executeShortTx(DbOperation.COMPLETE_RETRY_PENDING, taskId, claimToken, ctx -> {
            var locked = taskRepository.lockByIdForUpdate(taskId);
            if (locked.isEmpty()) {
                ctx.setDetail("row-missing");
                return TxDecision.refused();
            }
            DeferXTaskRepository.LockedTaskRow row = locked.get();
            ctx.setTaskExecuteAt(row.executeAt());
            Instant dbNow = taskRepository.queryWorkerDbNow();
            ctx.setDbNowAfterLock(dbNow);
            if (row.status() != DeferXTaskRepository.STATUS_PROCESSING
                    || !claimToken.equals(row.claimToken())
                    || row.leaseUntil() == null
                    || !row.leaseUntil().isAfter(dbNow)) {
                ctx.setDetail("ownership-lost");
                log.warn("DeferX 失败重试回写未获执行权: " + taskId);
                return TxDecision.refused();
            }
            // 下次执行时间严格在取得行锁并重采 DB 时间后计算，确保锁等待不吞噬退避窗口
            Instant executeAt = dbNow.plus(backoff);
            ctx.markWriteStarted();
            boolean pending = taskRepository.markRetryPending(taskId, claimToken, executeAt, lastError, dbNow);
            if (!pending) {
                ctx.setDetail("update-zero-rows");
                return TxDecision.refused();
            }
            return TxDecision.committed(new RetryWrite(taskId, executeAt));
        });
    }

    @Override
    public StoreTxResult<TerminalFailureWrite> markTerminalFailed(
            UUID taskId, UUID claimToken, String lastError) {
        return executeShortTx(DbOperation.COMPLETE_TERMINAL_FAILED, taskId, claimToken, ctx -> {
            var locked = taskRepository.lockByIdForUpdate(taskId);
            if (locked.isEmpty()) {
                ctx.setDetail("row-missing");
                return TxDecision.refused();
            }
            DeferXTaskRepository.LockedTaskRow row = locked.get();
            ctx.setTaskExecuteAt(row.executeAt());
            Instant dbNow = taskRepository.queryWorkerDbNow();
            ctx.setDbNowAfterLock(dbNow);
            if (row.status() != DeferXTaskRepository.STATUS_PROCESSING
                    || !claimToken.equals(row.claimToken())
                    || row.leaseUntil() == null
                    || !row.leaseUntil().isAfter(dbNow)) {
                ctx.setDetail("ownership-lost");
                log.warn("DeferX 最终失败回写未获执行权: " + taskId);
                return TxDecision.refused();
            }
            ctx.markWriteStarted();
            boolean written = taskRepository.markTerminalFailed(taskId, claimToken, lastError, dbNow);
            if (!written) {
                ctx.setDetail("update-zero-rows");
                return TxDecision.refused();
            }
            return TxDecision.committed(new TerminalFailureWrite(dbNow));
        });
    }

    @Override
    public StoreTxResult<RecoveryWrite> recoverExpired(UUID taskId, RecoveryPolicy policy) {
        return executeShortTx(DbOperation.RECOVER, taskId, null, ctx -> {
            var locked = taskRepository.lockByIdForUpdate(taskId);
            if (locked.isEmpty()) {
                ctx.setDetail("row-missing");
                return TxDecision.refused();
            }
            DeferXTaskRepository.LockedTaskRow row = locked.get();
            ctx.setTaskExecuteAt(row.executeAt());
            Instant dbNow = taskRepository.queryWorkerDbNow();
            ctx.setDbNowAfterLock(dbNow);
            if (row.status() != DeferXTaskRepository.STATUS_PROCESSING) {
                ctx.setDetail("status-not-processing");
                return TxDecision.refused();
            }
            if (row.claimToken() == null || row.leaseUntil() == null || row.leaseUntil().isAfter(dbNow)) {
                ctx.setDetail("lease-not-expired");
                return TxDecision.refused();
            }
            RecoveryDecision decision = policy.decide(row.eventType(), row.attempts(), row.maxAttempts());
            ctx.markWriteStarted();
            if (decision.terminalFailed()) {
                boolean failed = taskRepository.markExpiredFailed(
                        taskId, row.claimToken(), decision.lastError(), dbNow);
                if (!failed) {
                    ctx.setDetail("update-zero-rows");
                    return TxDecision.refused();
                }
                return TxDecision.committed(RecoveryWrite.failed(
                        taskId,
                        row.claimToken(),
                        row.eventType(),
                        row.attempts(),
                        row.maxAttempts(),
                        decision.lastError(),
                        decision.terminalSubReason(),
                        dbNow));
            }
            Instant executeAt = dbNow.plus(decision.retryBackoff());
            boolean pending = taskRepository.markExpiredRecoveredPending(
                    taskId, row.claimToken(), executeAt, decision.lastError(), dbNow);
            if (!pending) {
                ctx.setDetail("update-zero-rows");
                return TxDecision.refused();
            }
            return TxDecision.committed(RecoveryWrite.pending(taskId, executeAt));
        });
    }

    private ReadIdsResult runReadOnlyQuery(DbOperation op, Supplier<List<UUID>> query) {
        long startNanos = System.nanoTime();
        DeferXDbTimeouts.DbTimeoutSnapshot snapshot = taskRepository.readOnlyQueryTimeoutSnapshot();
        List<UUID> ids = null;
        RuntimeException failure = null;
        try {
            ids = query.get();
        } catch (RuntimeException ex) {
            failure = ex;
        }
        long durationNanos = System.nanoTime() - startNanos;
        if (failure == null) {
            DbCallEvent event = new DbCallEvent(
                    op, null, null, DbOutcomeKind.COMMITTED, false,
                    durationNanos, null, null, snapshot, "rows=" + ids.size());
            return ReadIdsResult.success(event, ids);
        }
        DbOutcomeKind outcome = isConnectionAcquisitionFailure(failure)
                ? DbOutcomeKind.CONNECTION_ACQUISITION_FAILED
                : DbOutcomeKind.DB_LOCK_OR_SQL_FAILED;
        DbCallEvent event = new DbCallEvent(
                op, null, null, outcome, false,
                durationNanos, null, null, snapshot, summarizeError(failure));
        return ReadIdsResult.failed(event, failure);
    }

    /**
     * 显式短事务状态机：严格区分连接获取失败、事务内锁/SQL 失败、提交结果未知、明确拒绝与正常提交。
     */
    private <T> StoreTxResult<T> executeShortTx(
            DbOperation op, UUID taskId, UUID claimToken, TxCallback<T> callback) {
        long startNanos = System.nanoTime();
        DefaultTransactionDefinition def =
                new DefaultTransactionDefinition(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        def.setTimeout(taskRepository.dbTimeouts().txTimeoutSeconds());
        TxPhase phase = TxPhase.ACQUIRING_CONNECTION;
        TransactionStatus status = null;
        DeferXDbTimeouts.DbTimeoutSnapshot snapshot = null;
        TxCallContext ctx = new TxCallContext();
        try {
            status = transactionManager.getTransaction(def);
            phase = TxPhase.IN_TRANSACTION;
            TxDecision<T> decision;
            try (DeferXTaskRepository.TxTimeoutScope scope = taskRepository.applyWorkerTxTimeouts()) {
                snapshot = scope.snapshot();
                decision = callback.execute(ctx);
            }
            phase = TxPhase.COMMITTING;
            transactionManager.commit(status);
            // 提交确认单调时钟紧贴 commit() 成功返回之后立即采样
            long committedAtNanos = System.nanoTime();
            long durationNanos = Math.max(0L, committedAtNanos - startNanos);
            phase = TxPhase.COMPLETED;
            boolean committed = decision != null && decision.committed();
            DbOutcomeKind outcome = committed ? DbOutcomeKind.COMMITTED : DbOutcomeKind.EXPLICIT_REFUSAL;
            DbCallEvent event = new DbCallEvent(
                    op, taskId, claimToken, outcome, committed,
                    durationNanos, ctx.taskExecuteAt, ctx.dbNowAfterLock, snapshot, ctx.detail);
            return committed
                    ? StoreTxResult.committed(event, decision.value(), committedAtNanos, ctx.eventType)
                    : StoreTxResult.refused(event, ctx.eventType);
        } catch (Throwable ex) {
            long durationNanos = Math.max(0L, System.nanoTime() - startNanos);
            DbOutcomeKind outcome;
            boolean writeStarted;
            if (phase == TxPhase.ACQUIRING_CONNECTION) {
                // 仅真实连接异常或无 cause 的 CannotCreateTransactionException 视为连接获取失败；其余归为锁/SQL 失败
                if (isConnectionAcquisitionFailure(ex)
                        || (ex instanceof CannotCreateTransactionException && ex.getCause() == null)) {
                    outcome = DbOutcomeKind.CONNECTION_ACQUISITION_FAILED;
                } else {
                    outcome = DbOutcomeKind.DB_LOCK_OR_SQL_FAILED;
                }
                writeStarted = false;
            } else if (phase == TxPhase.IN_TRANSACTION) {
                // TxTimeoutScope 已先于此处退出并恢复 MySQL 会话变量，再安全回滚
                rollbackQuietly(status);
                if (!ctx.writeStarted && isConnectionAcquisitionFailure(ex)) {
                    // 兼容 LazyConnectionDataSourceProxy 等写前延迟取连接失败
                    outcome = DbOutcomeKind.CONNECTION_ACQUISITION_FAILED;
                    writeStarted = false;
                } else {
                    outcome = DbOutcomeKind.DB_LOCK_OR_SQL_FAILED;
                    writeStarted = ctx.writeStarted;
                }
            } else if (phase == TxPhase.COMMITTING) {
                if (ex instanceof UnexpectedRollbackException) {
                    outcome = DbOutcomeKind.DB_LOCK_OR_SQL_FAILED;
                } else {
                    outcome = DbOutcomeKind.COMMIT_UNKNOWN;
                }
                // 纯只读 EXPLICIT_REFUSAL 阶段 commit 失败不得误标 writeStarted=true
                writeStarted = ctx.writeStarted;
            } else {
                outcome = DbOutcomeKind.COMMIT_UNKNOWN;
                writeStarted = ctx.writeStarted;
            }
            String detail = ctx.detail != null ? ctx.detail : summarizeError(ex);
            DbCallEvent event = new DbCallEvent(
                    op, taskId, claimToken, outcome, writeStarted,
                    durationNanos, ctx.taskExecuteAt, ctx.dbNowAfterLock, snapshot, detail);
            return StoreTxResult.failed(event, ex, ctx.eventType);
        }
    }

    private void rollbackQuietly(TransactionStatus status) {
        if (status == null || status.isCompleted()) {
            return;
        }
        try {
            transactionManager.rollback(status);
        } catch (RuntimeException rollbackEx) {
            log.warn("DeferX 短事务回滚失败", rollbackEx);
        }
    }

    private static boolean isConnectionAcquisitionFailure(Throwable ex) {
        IdentityHashMap<Throwable, Boolean> visited = new IdentityHashMap<>();
        Throwable current = ex;
        while (current != null && visited.put(current, Boolean.TRUE) == null) {
            if (current instanceof CannotGetJdbcConnectionException
                    || current instanceof SQLTransientConnectionException) {
                return true;
            }
            if (current instanceof SQLException sqlEx) {
                String sqlState = sqlEx.getSQLState();
                if (sqlState != null && sqlState.startsWith("08")) {
                    return true;
                }
            }
            current = current.getCause();
        }
        return false;
    }

    private static String summarizeError(Throwable ex) {
        if (ex == null) {
            return null;
        }
        String message = ex.getMessage();
        String base = message == null || message.isBlank()
                ? ex.getClass().getSimpleName()
                : ex.getClass().getSimpleName() + ": " + message;
        SQLException sqlEx = findSqlException(ex);
        if (sqlEx != null) {
            return base + " [SQLState=" + sqlEx.getSQLState()
                    + ", errorCode=" + sqlEx.getErrorCode() + "]";
        }
        return base;
    }

    private static SQLException findSqlException(Throwable ex) {
        IdentityHashMap<Throwable, Boolean> visited = new IdentityHashMap<>();
        Throwable current = ex;
        while (current != null && visited.put(current, Boolean.TRUE) == null) {
            if (current instanceof SQLException sqlEx) {
                return sqlEx;
            }
            current = current.getCause();
        }
        return null;
    }

    private enum TxPhase {
        ACQUIRING_CONNECTION,
        IN_TRANSACTION,
        COMMITTING,
        COMPLETED
    }

    @FunctionalInterface
    private interface TxCallback<T> {
        TxDecision<T> execute(TxCallContext ctx);
    }

    private static final class TxCallContext {
        private boolean writeStarted;
        private String eventType;
        private Instant taskExecuteAt;
        private Instant dbNowAfterLock;
        private String detail;

        void markWriteStarted() {
            this.writeStarted = true;
        }

        void setEventType(String eventType) {
            this.eventType = eventType;
        }

        void setTaskExecuteAt(Instant taskExecuteAt) {
            this.taskExecuteAt = taskExecuteAt;
        }

        void setDbNowAfterLock(Instant dbNowAfterLock) {
            this.dbNowAfterLock = dbNowAfterLock;
        }

        void setDetail(String detail) {
            this.detail = detail;
        }
    }

    private record TxDecision<T>(boolean committed, T value) {
        static <T> TxDecision<T> committed(T value) {
            return new TxDecision<>(true, value);
        }

        static <T> TxDecision<T> refused() {
            return new TxDecision<>(false, null);
        }
    }
}
