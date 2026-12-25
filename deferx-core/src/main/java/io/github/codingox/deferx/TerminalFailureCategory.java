package io.github.codingox.deferx;

/**
 * 已确认提交的最终失败主分类（对应 DB {@code status=4}）。
 *
 * <p>等待重试、失权被拒、连接获取失败、锁超时及提交结果未知均不属于最终失败，
 * 不应归入此类。</p>
 *
 * @author CodingOX
 * @since 2026-12-25
 */
public enum TerminalFailureCategory {
    /**
     * 业务或系统显式判定不可重试，直接进入最终失败。
     */
    NON_RETRYABLE,

    /**
     * 可重试失败且已耗尽创建时固定的最大领取次数。
     */
    ATTEMPTS_EXHAUSTED,

    /**
     * 执行租约到期后由恢复循环裁决，且已耗尽最大领取次数。
     */
    LEASE_EXPIRED_EXHAUSTED
}
