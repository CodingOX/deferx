package io.github.codingox.deferx;

/**
 * 延迟任务取消裁决结果。
 *
 * <p>最终结果以事务内数据库裁决为准。</p>
 *
 * @author CodingOX
 * @since 2026-12-23
 */
public enum CancelResult {
    /**
     * 已成功取消目标活跃任务。
     */
    CANCELLED,
    /**
     * 目标活跃任务已被领取并正在处理，不可取消。
     */
    ALREADY_CLAIMED,
    /**
     * 目标任务已进入终态（成功、取消或最终失败）。
     */
    ALREADY_FINISHED,
    /**
     * 未定位到目标任务或对应活跃任务。
     */
    NOT_FOUND
}
