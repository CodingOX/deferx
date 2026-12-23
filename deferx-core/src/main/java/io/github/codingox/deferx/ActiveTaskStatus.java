package io.github.codingox.deferx;

/**
 * 活跃任务状态。
 *
 * <p>等待重试的任务仍属于 {@link #PENDING}。</p>
 *
 * @author CodingOX
 * @since 2026-12-23
 */
public enum ActiveTaskStatus {
    /**
     * 待执行（含首次等待与重试退避等待）。
     */
    PENDING,
    /**
     * 已被某个实例领取并正在处理。
     */
    PROCESSING
}
