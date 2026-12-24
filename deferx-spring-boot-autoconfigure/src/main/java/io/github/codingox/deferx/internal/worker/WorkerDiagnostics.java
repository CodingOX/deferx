package io.github.codingox.deferx.internal.worker;

import io.github.codingox.deferx.internal.jdbc.DeferXDbTimeouts;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * Worker 内部诊断事件与观察者接缝（默认 {@link #NO_OP}，不新增公开配置项或任务列）。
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
            List<UUID> candidateIds
    ) {
    }

    public interface WorkerDiagnosticObserver {

        default void onBeforeDiscover(String source, int reserved) {
        }

        default void onDiscovery(DiscoveryEvent event) {
        }

        default void onDbCall(DbCallEvent event) {
        }
    }
}
