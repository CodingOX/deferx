package io.github.codingox.deferx;

import java.util.UUID;

/**
 * 安排延迟任务的结果。
 *
 * <p>V1 仅包含 {@link Created} 与 {@link AlreadyExists} 两种分支，不包含覆盖语义。</p>
 *
 * @author CodingOX
 * @since 2026-12-23
 */
public sealed interface ScheduleResult {

    /**
     * 任务已写入当前本地事务。
     *
     * <p>外层事务回滚后，该 {@code taskId} 不能用于定位任务。</p>
     *
     * @param taskId 本次持久化任务的唯一标识
     */
    record Created(UUID taskId) implements ScheduleResult {
    }

    /**
     * 因同一事件类型与业务标识已存在活跃任务而未创建。
     *
     * <p>不覆盖原任务，也不返回原任务 ID；如需查看当前活跃安排可另行调用 {@link DeferXScheduler#find}。</p>
     */
    record AlreadyExists() implements ScheduleResult {
    }
}
