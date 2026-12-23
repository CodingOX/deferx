package io.github.codingox.deferx.autoconfigure;

import io.github.codingox.deferx.CancelResult;
import io.github.codingox.deferx.DeferXScheduler;
import io.github.codingox.deferx.DeferXSnapshot;
import io.github.codingox.deferx.RescheduleResult;
import io.github.codingox.deferx.ScheduleResult;

import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

/**
 * {@code deferx.enabled=false} 时装配的禁用态 {@link DeferXScheduler}。
 *
 * <p>保留可注入契约以维持应用装配稳定，但所有公开入口（含 {@code find}）均立即抛出
 * 明确指出 {@code deferx.enabled=false} 的 {@link IllegalStateException}，绝不静默返回空结果。</p>
 *
 * @author CodingOX
 * @since 2026-12-23
 */
final class DisabledDeferXScheduler implements DeferXScheduler {

    private static final String DISABLED_MESSAGE =
            "DeferX 已被全局禁用 (deferx.enabled=false)，无法执行调度操作";

    @Override
    public ScheduleResult schedule(Object event, Instant scheduledAt) {
        throw disabled();
    }

    @Override
    public ScheduleResult schedule(Object event, Instant scheduledAt, String remark) {
        throw disabled();
    }

    @Override
    public ScheduleResult schedule(Object event, Duration delay) {
        throw disabled();
    }

    @Override
    public ScheduleResult schedule(Object event, Duration delay, String remark) {
        throw disabled();
    }

    @Override
    public RescheduleResult reschedule(UUID taskId, Instant scheduledAt) {
        throw disabled();
    }

    @Override
    public RescheduleResult reschedule(Class<?> eventType, Object key, Instant scheduledAt) {
        throw disabled();
    }

    @Override
    public CancelResult cancel(UUID taskId) {
        throw disabled();
    }

    @Override
    public CancelResult cancel(Class<?> eventType, Object key) {
        throw disabled();
    }

    @Override
    public Optional<DeferXSnapshot> find(UUID taskId) {
        throw disabled();
    }

    @Override
    public Optional<DeferXSnapshot> find(Class<?> eventType, Object key) {
        throw disabled();
    }

    private static IllegalStateException disabled() {
        return new IllegalStateException(DISABLED_MESSAGE);
    }
}
