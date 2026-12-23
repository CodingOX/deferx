package io.github.codingox.deferx;

import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

/**
 * DeferX 延迟任务调度入口。
 *
 * <p>同一应用内通过此接口安排、改期、取消或查询延迟任务。创建、改期与取消均参与当前同数据源本地事务；
 * 若无外层事务，则由 Starter 自开短事务。</p>
 *
 * <p>当 {@code deferx.enabled=false} 时，Starter 仍提供可注入的本接口实现，但所有方法均抛出明确指出
 * {@code deferx.enabled=false} 的 {@link IllegalStateException}。</p>
 *
 * @author CodingOX
 * @since 2026-12-23
 */
public interface DeferXScheduler {

    /**
     * 按绝对计划时间安排一条延迟任务（无任务备注）。
     *
     * @param event       延迟事件业务对象，须标记 {@link DeferXType}
     * @param scheduledAt 计划执行时间（UTC，须落在双库公共时间窗口内）
     * @return 创建结果：{@link ScheduleResult.Created} 或 {@link ScheduleResult.AlreadyExists}
     */
    ScheduleResult schedule(Object event, Instant scheduledAt);

    /**
     * 按绝对计划时间安排一条延迟任务，并附带可选任务备注。
     *
     * @param event       延迟事件业务对象，须标记 {@link DeferXType}
     * @param scheduledAt 计划执行时间（UTC，须落在双库公共时间窗口内）
     * @param remark      任务备注，仅用于人工识别本次安排意图
     * @return 创建结果：{@link ScheduleResult.Created} 或 {@link ScheduleResult.AlreadyExists}
     */
    ScheduleResult schedule(Object event, Instant scheduledAt, String remark);

    /**
     * 按相对延迟时间安排一条延迟任务（无任务备注）。
     *
     * <p>延迟从调用时取得的数据库时间起算，不从事务提交时起算；负延迟会被拒绝。</p>
     *
     * @param event 延迟事件业务对象，须标记 {@link DeferXType}
     * @param delay 相对延迟时长（非负）
     * @return 创建结果：{@link ScheduleResult.Created} 或 {@link ScheduleResult.AlreadyExists}
     */
    ScheduleResult schedule(Object event, Duration delay);

    /**
     * 按相对延迟时间安排一条延迟任务，并附带可选任务备注。
     *
     * <p>延迟从调用时取得的数据库时间起算，不从事务提交时起算；负延迟会被拒绝。</p>
     *
     * @param event  延迟事件业务对象，须标记 {@link DeferXType}
     * @param delay  相对延迟时长（非负）
     * @param remark 任务备注，仅用于人工识别本次安排意图
     * @return 创建结果：{@link ScheduleResult.Created} 或 {@link ScheduleResult.AlreadyExists}
     */
    ScheduleResult schedule(Object event, Duration delay, String remark);

    /**
     * 按任务 ID 修改指定任务的计划时间。
     *
     * @param taskId      任务 ID
     * @param scheduledAt 新的目标绝对时间
     * @return 改期裁决结果
     */
    RescheduleResult reschedule(UUID taskId, Instant scheduledAt);

    /**
     * 按事件类与业务标识修改当前活跃任务的计划时间。
     *
     * @param eventType 延迟事件类，须标记 {@link DeferXType}
     * @param key       业务标识，运行时须与事件类 {@link DeferXKey} 字段类型一致
     * @param scheduledAt 新的目标绝对时间
     * @return 改期裁决结果
     */
    RescheduleResult reschedule(Class<?> eventType, Object key, Instant scheduledAt);

    /**
     * 按任务 ID 取消指定任务。
     *
     * @param taskId 任务 ID
     * @return 取消裁决结果
     */
    CancelResult cancel(UUID taskId);

    /**
     * 按事件类与业务标识取消当前活跃任务。
     *
     * @param eventType 延迟事件类，须标记 {@link DeferXType}
     * @param key       业务标识，运行时须与事件类 {@link DeferXKey} 字段类型一致
     * @return 取消裁决结果
     */
    CancelResult cancel(Class<?> eventType, Object key);

    /**
     * 按任务 ID 查询活跃任务快照。
     *
     * @param taskId 任务 ID
     * @return 活跃任务快照；终态任务或不存在时返回空
     */
    Optional<DeferXSnapshot> find(UUID taskId);

    /**
     * 按事件类与业务标识查询当前活跃任务快照。
     *
     * @param eventType 延迟事件类，须标记 {@link DeferXType}
     * @param key       业务标识，运行时须与事件类 {@link DeferXKey} 字段类型一致
     * @return 活跃任务快照；无活跃任务时返回空
     */
    Optional<DeferXSnapshot> find(Class<?> eventType, Object key);
}
