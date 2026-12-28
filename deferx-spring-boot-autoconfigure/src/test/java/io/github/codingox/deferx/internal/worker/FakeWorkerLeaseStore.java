package io.github.codingox.deferx.internal.worker;

import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.DbCallEvent;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.DbOperation;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.DbOutcomeKind;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.BiFunction;
import java.util.function.IntFunction;

/**
 * {@link WorkerLeaseStore} 的纯测试内存替身。
 *
 * <p>严格遵守“只做结果编排与参数捕获”约束：不复制生产租约状态机、SQL、行锁或事务逻辑，
 * 仅按测试编排返回 {@link StoreTxResult} / {@link ReadIdsResult} 并记录入参供行为断言。</p>
 *
 * @author CodingOX
 * @since 2026-12-28
 */
final class FakeWorkerLeaseStore implements WorkerLeaseStore {

    @FunctionalInterface
    interface ClaimHandler {
        StoreTxResult<ClaimedRow> handle(UUID taskId, UUID claimToken, Duration leaseDuration, Duration maxDuration);
    }

    @FunctionalInterface
    interface RenewHandler {
        StoreTxResult<Boolean> handle(UUID taskId, UUID claimToken, Duration leaseDuration);
    }

    @FunctionalInterface
    interface SuccessHandler {
        StoreTxResult<SuccessWrite> handle(UUID taskId, UUID claimToken);
    }

    @FunctionalInterface
    interface RetryHandler {
        StoreTxResult<RetryWrite> handle(UUID taskId, UUID claimToken, Duration backoff, String lastError);
    }

    @FunctionalInterface
    interface TerminalFailureHandler {
        StoreTxResult<TerminalFailureWrite> handle(UUID taskId, UUID claimToken, String lastError);
    }

    record ClaimCall(UUID taskId, UUID claimToken, Duration leaseDuration, Duration maxDuration) {
    }

    record RenewCall(UUID taskId, UUID claimToken, Duration leaseDuration) {
    }

    record SuccessCall(UUID taskId, UUID claimToken) {
    }

    record RetryCall(UUID taskId, UUID claimToken, Duration backoff, String lastError) {
    }

    record TerminalFailureCall(UUID taskId, UUID claimToken, String lastError) {
    }

    record RecoverCall(UUID taskId, RecoveryPolicy policy) {
    }

    private volatile IntFunction<ReadIdsResult> dueHandler = limit -> readSuccess(DbOperation.DISCOVER_DUE, List.of());
    private volatile IntFunction<ReadIdsResult> expiredHandler =
            limit -> readSuccess(DbOperation.DISCOVER_EXPIRED, List.of());
    private volatile ClaimHandler claimHandler =
            (id, token, lease, max) -> refused(DbOperation.CLAIM, id, token, null, "unconfigured");
    private volatile RenewHandler renewHandler =
            (id, token, lease) -> committed(DbOperation.RENEW, id, token, Boolean.TRUE, null);
    private volatile SuccessHandler successHandler =
            (id, token) -> committed(DbOperation.COMPLETE_SUCCESS, id, token,
                    new SuccessWrite(Instant.parse("2026-12-28T00:00:00Z"), Instant.parse("2026-12-28T00:00:01Z")),
                    null);
    private volatile RetryHandler retryHandler =
            (id, token, backoff, err) -> committed(DbOperation.COMPLETE_RETRY_PENDING, id, token,
                    new RetryWrite(id, Instant.parse("2026-12-28T00:00:00Z").plus(backoff)), null);
    private volatile TerminalFailureHandler terminalFailureHandler =
            (id, token, err) -> committed(DbOperation.COMPLETE_TERMINAL_FAILED, id, token,
                    new TerminalFailureWrite(Instant.parse("2026-12-28T00:00:01Z")), null);
    private volatile BiFunction<UUID, RecoveryPolicy, StoreTxResult<RecoveryWrite>> recoverHandler =
            (id, policy) -> refused(DbOperation.RECOVER, id, null, null, "unconfigured");

    private final List<Integer> dueLimits = new CopyOnWriteArrayList<>();
    private final List<Integer> expiredLimits = new CopyOnWriteArrayList<>();
    private final List<ClaimCall> claimCalls = new CopyOnWriteArrayList<>();
    private final List<RenewCall> renewCalls = new CopyOnWriteArrayList<>();
    private final List<SuccessCall> successCalls = new CopyOnWriteArrayList<>();
    private final List<RetryCall> retryCalls = new CopyOnWriteArrayList<>();
    private final List<TerminalFailureCall> terminalFailureCalls = new CopyOnWriteArrayList<>();
    private final List<RecoverCall> recoverCalls = new CopyOnWriteArrayList<>();

    FakeWorkerLeaseStore onListDue(IntFunction<ReadIdsResult> handler) {
        this.dueHandler = handler;
        return this;
    }

    FakeWorkerLeaseStore onListDueIds(IntFunction<List<UUID>> handler) {
        this.dueHandler = limit -> readSuccess(DbOperation.DISCOVER_DUE, handler.apply(limit));
        return this;
    }

    FakeWorkerLeaseStore onListExpired(IntFunction<ReadIdsResult> handler) {
        this.expiredHandler = handler;
        return this;
    }

    FakeWorkerLeaseStore onListExpiredIds(IntFunction<List<UUID>> handler) {
        this.expiredHandler = limit -> readSuccess(DbOperation.DISCOVER_EXPIRED, handler.apply(limit));
        return this;
    }

    FakeWorkerLeaseStore onClaim(ClaimHandler handler) {
        this.claimHandler = handler;
        return this;
    }

    FakeWorkerLeaseStore onRenewLease(RenewHandler handler) {
        this.renewHandler = handler;
        return this;
    }

    FakeWorkerLeaseStore onCompleteSuccess(SuccessHandler handler) {
        this.successHandler = handler;
        return this;
    }

    FakeWorkerLeaseStore onScheduleRetry(RetryHandler handler) {
        this.retryHandler = handler;
        return this;
    }

    FakeWorkerLeaseStore onMarkTerminalFailed(TerminalFailureHandler handler) {
        this.terminalFailureHandler = handler;
        return this;
    }

    FakeWorkerLeaseStore onRecoverExpired(BiFunction<UUID, RecoveryPolicy, StoreTxResult<RecoveryWrite>> handler) {
        this.recoverHandler = handler;
        return this;
    }

    List<Integer> dueLimits() {
        return dueLimits;
    }

    List<Integer> expiredLimits() {
        return expiredLimits;
    }

    List<ClaimCall> claimCalls() {
        return claimCalls;
    }

    List<RenewCall> renewCalls() {
        return renewCalls;
    }

    List<SuccessCall> successCalls() {
        return successCalls;
    }

    List<RetryCall> retryCalls() {
        return retryCalls;
    }

    List<TerminalFailureCall> terminalFailureCalls() {
        return terminalFailureCalls;
    }

    List<RecoverCall> recoverCalls() {
        return recoverCalls;
    }

    @Override
    public ReadIdsResult listDueTaskIds(int limit) {
        dueLimits.add(limit);
        return dueHandler.apply(limit);
    }

    @Override
    public ReadIdsResult listExpiredProcessingIds(int limit) {
        expiredLimits.add(limit);
        return expiredHandler.apply(limit);
    }

    @Override
    public StoreTxResult<ClaimedRow> claim(
            UUID taskId, UUID claimToken, Duration leaseDuration, Duration maxDuration) {
        claimCalls.add(new ClaimCall(taskId, claimToken, leaseDuration, maxDuration));
        return claimHandler.handle(taskId, claimToken, leaseDuration, maxDuration);
    }

    @Override
    public StoreTxResult<Boolean> renewLease(UUID taskId, UUID claimToken, Duration leaseDuration) {
        renewCalls.add(new RenewCall(taskId, claimToken, leaseDuration));
        return renewHandler.handle(taskId, claimToken, leaseDuration);
    }

    @Override
    public StoreTxResult<SuccessWrite> completeSuccess(UUID taskId, UUID claimToken) {
        successCalls.add(new SuccessCall(taskId, claimToken));
        return successHandler.handle(taskId, claimToken);
    }

    @Override
    public StoreTxResult<RetryWrite> scheduleRetry(
            UUID taskId, UUID claimToken, Duration backoff, String lastError) {
        retryCalls.add(new RetryCall(taskId, claimToken, backoff, lastError));
        return retryHandler.handle(taskId, claimToken, backoff, lastError);
    }

    @Override
    public StoreTxResult<TerminalFailureWrite> markTerminalFailed(
            UUID taskId, UUID claimToken, String lastError) {
        terminalFailureCalls.add(new TerminalFailureCall(taskId, claimToken, lastError));
        return terminalFailureHandler.handle(taskId, claimToken, lastError);
    }

    @Override
    public StoreTxResult<RecoveryWrite> recoverExpired(UUID taskId, RecoveryPolicy policy) {
        recoverCalls.add(new RecoverCall(taskId, policy));
        return recoverHandler.apply(taskId, policy);
    }

    static ReadIdsResult readSuccess(DbOperation op, List<UUID> ids) {
        List<UUID> safe = ids == null ? List.of() : List.copyOf(ids);
        DbCallEvent event = new DbCallEvent(
                op, null, null, DbOutcomeKind.COMMITTED, false, 1_000L, null, null, null, "rows=" + safe.size());
        return ReadIdsResult.success(event, safe);
    }

    static ReadIdsResult readFailed(DbOperation op, DbOutcomeKind outcome, RuntimeException ex) {
        DbCallEvent event = new DbCallEvent(
                op, null, null, outcome, false, 1_000L, null, null, null, ex.getMessage());
        return ReadIdsResult.failed(event, ex);
    }

    static <T> StoreTxResult<T> committed(
            DbOperation op, UUID taskId, UUID claimToken, T value, String eventType) {
        long nowNanos = System.nanoTime();
        Instant executeAt = Instant.parse("2026-12-28T00:00:00Z");
        Instant dbNow = Instant.parse("2026-12-28T00:00:01Z");
        DbCallEvent event = new DbCallEvent(
                op, taskId, claimToken, DbOutcomeKind.COMMITTED, true, 1_000L, executeAt, dbNow, null, null);
        return StoreTxResult.committed(event, value, nowNanos, eventType);
    }

    static <T> StoreTxResult<T> refused(
            DbOperation op, UUID taskId, UUID claimToken, String eventType, String detail) {
        DbCallEvent event = new DbCallEvent(
                op, taskId, claimToken, DbOutcomeKind.EXPLICIT_REFUSAL, false, 1_000L, null, null, null, detail);
        return StoreTxResult.refused(event, eventType);
    }

    static <T> StoreTxResult<T> failed(
            DbOperation op,
            UUID taskId,
            UUID claimToken,
            DbOutcomeKind outcome,
            boolean writeStarted,
            Throwable error,
            String eventType) {
        String detail = error == null ? outcome.name() : error.getMessage();
        DbCallEvent event = new DbCallEvent(
                op, taskId, claimToken, outcome, writeStarted, 1_000L, null, null, null, detail);
        return StoreTxResult.failed(event, error, eventType);
    }
}
