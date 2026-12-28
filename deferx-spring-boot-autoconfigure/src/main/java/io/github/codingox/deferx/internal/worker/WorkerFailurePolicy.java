package io.github.codingox.deferx.internal.worker;

import io.github.codingox.deferx.NonRetryableDeferXException;
import io.github.codingox.deferx.TerminalFailureCategory;
import io.github.codingox.deferx.TerminalFailureSubReason;
import io.github.codingox.deferx.internal.event.DeferXEventMetadata;
import io.github.codingox.deferx.internal.event.DeferXEventRegistry;
import io.github.codingox.deferx.internal.worker.WorkerLeaseStore.RecoveryDecision;

import java.time.Duration;
import java.util.IdentityHashMap;
import java.util.Objects;

/**
 * Worker 失败与重试统一裁决深模块（纯内存、无 I/O）：
 * 将监听异常、载荷解码失败、路由缺失、租约过期恢复四条路径的额度判定、退避计算、
 * 不可重试原因链识别与 {@code last_error} 脱敏收敛于单一接缝之后。
 *
 * <p>语义护栏（ADR-0006 / ADR-0014 / ADR-0018）：
 * <ul>
 *   <li>尝试额度由任务持久化行（{@code attempts} / {@code maxAttempts}）决定，裁决本身不修改计数；</li>
 *   <li>退避参数由当前裁决副本的监听配置逐项覆盖全局默认值，路由缺失时回退全局默认退避；</li>
 *   <li>仅监听异常检查 {@link NonRetryableDeferXException} 原因链，且显式不可重试优先于额度耗尽；</li>
 *   <li>{@code last_error} 仅保留「稳定分类 + 异常简单类名」，绝不包含异常消息、堆栈或业务载荷。</li>
 * </ul>
 * </p>
 *
 * @author CodingOX
 * @since 2026-12-28
 */
final class WorkerFailurePolicy {

    static final int MAX_LAST_ERROR_CODE_POINTS = 1000;

    private static final String ROUTE_MISSING_ERROR = sanitizeRaw("ROUTE:missing");
    private static final String LEASE_EXPIRED_ERROR = sanitizeRaw("LEASE:expired");

    private final DeferXEventRegistry eventRegistry;
    private final Duration defaultInitialBackoff;
    private final Duration defaultMaxBackoff;

    WorkerFailurePolicy(
            DeferXEventRegistry eventRegistry,
            Duration defaultInitialBackoff,
            Duration defaultMaxBackoff) {
        this.eventRegistry = Objects.requireNonNull(eventRegistry, "eventRegistry 不能为空");
        this.defaultInitialBackoff = defaultInitialBackoff;
        this.defaultMaxBackoff = defaultMaxBackoff;
    }

    /**
     * 统一业务失败裁决结果：等待重试或进入最终失败两态互斥，均携带已脱敏的 {@code lastError}。
     */
    sealed interface FailureDecision permits FailureDecision.Retry, FailureDecision.TerminalFail {

        String lastError();

        record Retry(Duration backoff, String lastError) implements FailureDecision {
        }

        record TerminalFail(
                TerminalFailureCategory category,
                TerminalFailureSubReason subReason,
                String lastError) implements FailureDecision {
        }
    }

    /**
     * 裁决监听方法抛出的异常：先识别显式不可重试原因链，再按任务行额度决定重试或最终失败。
     */
    FailureDecision decideListenerFailure(
            DeferXEventMetadata metadata, int attempts, int maxAttempts, Throwable failure) {
        String lastError = sanitizeException("LISTENER", failure);
        if (isNonRetryable(failure)) {
            return new FailureDecision.TerminalFail(
                    TerminalFailureCategory.NON_RETRYABLE,
                    TerminalFailureSubReason.LISTENER,
                    lastError);
        }
        if (attempts >= maxAttempts) {
            return new FailureDecision.TerminalFail(
                    TerminalFailureCategory.ATTEMPTS_EXHAUSTED,
                    TerminalFailureSubReason.LISTENER,
                    lastError);
        }
        return new FailureDecision.Retry(
                computeBackoff(attempts, metadata.resolvedInitialBackoff(), metadata.resolvedMaxBackoff()),
                lastError);
    }

    /**
     * 裁决载荷解码或 C1 业务标识复核失败：不进监听，不检查不可重试异常，按当前监听覆盖退避裁决。
     */
    FailureDecision decideDecodeFailure(
            DeferXEventMetadata metadata, int attempts, int maxAttempts, Throwable failure) {
        String lastError = sanitizeException("DECODE", failure);
        if (attempts >= maxAttempts) {
            return new FailureDecision.TerminalFail(
                    TerminalFailureCategory.ATTEMPTS_EXHAUSTED,
                    TerminalFailureSubReason.DECODE,
                    lastError);
        }
        return new FailureDecision.Retry(
                computeBackoff(attempts, metadata.resolvedInitialBackoff(), metadata.resolvedMaxBackoff()),
                lastError);
    }

    /**
     * 裁决领取后找不到事件路由：不进监听，按全局默认退避裁决；额度耗尽进入最终失败。
     */
    FailureDecision decideRoutingFailure(int attempts, int maxAttempts) {
        if (attempts >= maxAttempts) {
            return new FailureDecision.TerminalFail(
                    TerminalFailureCategory.ATTEMPTS_EXHAUSTED,
                    TerminalFailureSubReason.ROUTE_MISSING,
                    ROUTE_MISSING_ERROR);
        }
        return new FailureDecision.Retry(
                computeBackoff(attempts, defaultInitialBackoff, defaultMaxBackoff),
                ROUTE_MISSING_ERROR);
    }

    /**
     * 纯内存租约过期恢复裁决（适配 {@link WorkerLeaseStore.RecoveryPolicy}）：
     * 锁后由 {@link WorkerLeaseStore} 传入真实任务行，无路由记 {@code ROUTE:missing} 并用全局退避，
     * 有路由记 {@code LEASE:expired} 并用该路由覆盖退避。
     */
    RecoveryDecision decideRecovery(String eventType, int attempts, int maxAttempts) {
        DeferXEventMetadata metadata = eventRegistry.findByTypeName(eventType);
        String lastError = metadata == null ? ROUTE_MISSING_ERROR : LEASE_EXPIRED_ERROR;
        if (attempts >= maxAttempts) {
            TerminalFailureSubReason subReason = metadata == null
                    ? TerminalFailureSubReason.ROUTE_MISSING
                    : TerminalFailureSubReason.LEASE_EXPIRED;
            return RecoveryDecision.fail(lastError, subReason);
        }
        Duration initial = metadata != null ? metadata.resolvedInitialBackoff() : defaultInitialBackoff;
        Duration max = metadata != null ? metadata.resolvedMaxBackoff() : defaultMaxBackoff;
        return RecoveryDecision.retry(computeBackoff(attempts, initial, max), lastError);
    }

    /**
     * 沿 cause 链识别显式不可重试异常；AOP 代理可能在外层再包一层。
     * 按对象身份去重防环，不调用业务异常的 {@code equals}/{@code hashCode}。
     */
    private static boolean isNonRetryable(Throwable failure) {
        IdentityHashMap<Throwable, Boolean> visited = new IdentityHashMap<>();
        Throwable current = failure;
        while (current != null && visited.put(current, Boolean.TRUE) == null) {
            if (current instanceof NonRetryableDeferXException) {
                return true;
            }
            current = current.getCause();
        }
        return false;
    }

    /**
     * 封顶指数退避（无抖动）。{@code attempts} 为已消耗次数（首次失败为 1 → {@code initial}）。
     * 先以纳秒精度倍增并封顶防溢出，最后仅在存在亚毫秒尾数时向上对齐整毫秒，防止提前触发。
     */
    private static Duration computeBackoff(int attempts, Duration initial, Duration max) {
        Duration boundedInitial = initial == null ? Duration.ZERO : initial;
        Duration boundedMax = max == null ? boundedInitial : max;
        if (boundedInitial.compareTo(boundedMax) > 0) {
            boundedMax = boundedInitial;
        }
        Duration delay = boundedInitial;
        if (delay.isZero()) {
            return delay;
        }
        for (int round = 1; round < attempts && delay.compareTo(boundedMax) < 0; round++) {
            if (delay.compareTo(boundedMax.minus(delay)) >= 0) {
                delay = boundedMax;
                break;
            }
            delay = delay.multipliedBy(2);
        }

        // DB 裁决时间已对齐毫秒；只在最终结果仍有尾数时向上补齐，不能提前触发下一轮。
        int remainder = delay.getNano() % 1_000_000;
        if (remainder == 0) {
            return delay;
        }
        try {
            return delay.plusNanos(1_000_000 - remainder);
        } catch (ArithmeticException overflow) {
            // 极限 Duration 的下一毫秒不可表示，沿用溢出封顶保护。
            return boundedMax;
        }
    }

    private static String sanitizeException(String category, Throwable failure) {
        String typeName = "Unknown";
        if (failure != null) {
            String simple = failure.getClass().getSimpleName();
            if (simple != null && !simple.isEmpty()) {
                typeName = simple;
            }
        }
        return sanitizeRaw(category + ":" + typeName);
    }

    /**
     * 写入前将实际 {@code U+0000} 转义为字面 {@code \u0000}，再按 Unicode 码点截断至 1000，不拆开代理对。
     */
    static String sanitizeRaw(String raw) {
        String escaped = raw.replace("\u0000", "\\u0000");
        if (escaped.codePointCount(0, escaped.length()) <= MAX_LAST_ERROR_CODE_POINTS) {
            return escaped;
        }
        int end = escaped.offsetByCodePoints(0, MAX_LAST_ERROR_CODE_POINTS);
        return escaped.substring(0, end);
    }
}
