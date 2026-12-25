package io.github.codingox.deferx.internal.worker;

import io.github.codingox.deferx.internal.jdbc.DeferXDbTimeouts;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * Worker 内部诊断事件与观察者接缝（默认 {@link #NO_OP}，不新增公开配置项、SPI 或任务列）。
 *
 * @author CodingOX
 * @since 2026-12-24
 */
public final class WorkerDiagnostics {

    public static final WorkerDiagnosticObserver NO_OP = new WorkerDiagnosticObserver() {
    };

    private WorkerDiagnostics() {
    }

    public enum DbOperation {
        DISCOVER_DUE,
        CLAIM,
        RENEW,
        DISCOVER_EXPIRED,
        RECOVER,
        COMPLETE_SUCCESS,
        COMPLETE_RETRY_PENDING,
        COMPLETE_TERMINAL_FAILED
    }

    public enum DbOutcomeKind {
        COMMITTED,
        EXPLICIT_REFUSAL,
        CONNECTION_ACQUISITION_FAILED,
        DB_LOCK_OR_SQL_FAILED,
        COMMIT_UNKNOWN
    }

    /**
     * 候选发现来源的稳定低基数分类；无法精确归类时单列 {@link #UNKNOWN}。
     */
    public enum DiscoverySource {
        DB,
        DB_FALLBACK,
        REDIS_HEAD_DUE,
        REDIS_WAKE_OR_RECHECK,
        UNKNOWN
    }

    /**
     * 领取提交后至监听实际入口的交接结果。
     */
    public enum HandoffOutcome {
        ENTERED,
        SKIPPED_SHUTDOWN,
        SKIPPED_ROUTE_MISSING,
        SKIPPED_DECODE_FAILED,
        SKIPPED_OWNERSHIP_LOST
    }

    /**
     * 监听方法实际退出结果；未进入或阻塞/崩溃未退出时绝不发射。
     */
    public enum ListenerOutcome {
        SUCCESS,
        EXCEPTION
    }

    /**
     * 已确认提交的最终失败主分类。
     */
    public enum TerminalFailureCategory {
        NON_RETRYABLE,
        ATTEMPTS_EXHAUSTED,
        LEASE_EXPIRED_EXHAUSTED
    }

    /**
     * 已确认提交的最终失败低基数子原因。
     */
    public enum TerminalFailureSubReason {
        LISTENER,
        DECODE,
        ROUTE_MISSING,
        LEASE_EXPIRED
    }

    public record DbCallEvent(
            DbOperation operation,
            UUID taskId,
            UUID claimToken,
            DbOutcomeKind outcome,
            boolean writeStarted,
            long durationNanos,
            Instant taskExecuteAt,
            Instant dbNowAfterLock,
            DeferXDbTimeouts.DbTimeoutSnapshot effectiveTimeouts,
            String detail
    ) {
    }

    public record DiscoveryEvent(
            String source,
            int availableSlotsBeforeReserve,
            int reservedSlots,
            int candidateRequestLimit,
            int returnedCount,
            List<UUID> candidateIds,
            DiscoverySource discoverySource,
            Long discoveredAtNanos
    ) {
        /**
         * 兼容 #13 既有 6 参构造；来源与采样时刻默认未知（{@code null}，不用 {@code 0L} 作哨兵）。
         */
        public DiscoveryEvent(
                String source,
                int availableSlotsBeforeReserve,
                int reservedSlots,
                int candidateRequestLimit,
                int returnedCount,
                List<UUID> candidateIds) {
            this(source, availableSlotsBeforeReserve, reservedSlots, candidateRequestLimit,
                    returnedCount, candidateIds, DiscoverySource.UNKNOWN, null);
        }
    }

    /**
     * 领取阶段事件。{@code dueToClaimDbDelayMillis} 严格基于纯 DB 时钟计算，任一时间为空则为 {@code null}；
     * 未采样发现时刻时 {@code discoveredAtNanos} 与 {@code discoveryToClaimWaitNanos} 均为 {@code null}。
     */
    public record ClaimStageEvent(
            UUID taskId,
            UUID claimToken,
            String eventType,
            DiscoverySource discoverySource,
            Long discoveredAtNanos,
            Long discoveryToClaimWaitNanos,
            DbOutcomeKind outcome,
            long claimDurationNanos,
            Instant taskExecuteAt,
            Instant dbNowAfterLock,
            Long dueToClaimDbDelayMillis,
            String detail
    ) {
    }

    /**
     * 执行交接阶段事件。仅 {@link HandoffOutcome#ENTERED} 携带单调时钟耗时；跳过分支必须为 {@code null}。
     */
    public record HandoffEvent(
            UUID taskId,
            UUID claimToken,
            String eventType,
            DiscoverySource discoverySource,
            HandoffOutcome outcome,
            Long durationNanos
    ) {
    }

    /**
     * 监听阶段事件。仅在实际进入并退出后发射，使用同进程单调时钟。
     */
    public record ListenerEvent(
            UUID taskId,
            UUID claimToken,
            String eventType,
            int attempt,
            int maxAttempts,
            ListenerOutcome outcome,
            long durationNanos
    ) {
    }

    /**
     * 回写阶段事件。同轮多次重试逐次发射，不重复计入监听。
     */
    public record WritebackEvent(
            UUID taskId,
            UUID claimToken,
            String eventType,
            DbOperation operation,
            int attemptIndex,
            DbOutcomeKind outcome,
            long durationNanos,
            String detail
    ) {
    }

    /**
     * 任务成功终态事件。仅在 {@code COMPLETE_SUCCESS} 确认 {@code COMMITTED} 后发射。
     */
    public record TaskSuccessEvent(
            UUID taskId,
            UUID claimToken,
            String eventType,
            int attempts,
            Instant scheduledAt,
            Instant finishedAt,
            Long scheduledToFinishedMillis
    ) {
    }

    /**
     * 最终失败事件。仅在 {@code COMPLETE_TERMINAL_FAILED} 或过期恢复写 {@code FAILED} 确认提交后发射。
     */
    public record TerminalFailureEvent(
            UUID taskId,
            UUID claimToken,
            String eventType,
            int attempts,
            int maxAttempts,
            TerminalFailureCategory category,
            TerminalFailureSubReason subReason,
            String sanitizedLastError,
            Instant finishedAt
    ) {
    }

    public interface WorkerDiagnosticObserver {

        default void onBeforeDiscover(String source, int reserved) {
        }

        default void onDiscovery(DiscoveryEvent event) {
        }

        default void onDbCall(DbCallEvent event) {
        }

        /**
         * 领取提交确认之后、监听入口计时之前触发，仅供测试受控注入交接等待。
         */
        default void onBeforeHandoff(UUID taskId, UUID claimToken, String eventType) {
        }

        default void onClaimStage(ClaimStageEvent event) {
        }

        default void onHandoff(HandoffEvent event) {
        }

        default void onListener(ListenerEvent event) {
        }

        default void onWriteback(WritebackEvent event) {
        }

        default void onTaskSuccess(TaskSuccessEvent event) {
        }

        default void onTerminalFailure(TerminalFailureEvent event) {
        }

        /**
         * 空查归还未用预留槽后进入空闲等待时触发（默认空实现，仅供内部诊断与回归观测）。
         */
        default void onIdleWaitEntered(long waitMillis, int availableSlots) {
        }

        /**
         * 退出空闲等待时触发，携带唤醒原因与单调时钟等待耗时（默认空实现）。
         */
        default void onIdleWaitExited(String wakeReason, long elapsedNanos) {
        }
    }
}
