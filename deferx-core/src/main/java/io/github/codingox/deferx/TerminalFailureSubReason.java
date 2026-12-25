package io.github.codingox.deferx;

/**
 * 已确认提交的最终失败低基数子原因。
 *
 * <p>用于观测维度聚合与结构化分类，不包含原始异常文本、载荷或业务标识。</p>
 *
 * @author CodingOX
 * @since 2026-12-25
 */
public enum TerminalFailureSubReason {
    /**
     * 监听方法执行抛出异常或触发不可重试标记。
     */
    LISTENER,

    /**
     * 事件载荷反序列化或业务标识校验失败。
     */
    DECODE,

    /**
     * 当前实例未找到对应事件类型的监听路由。
     */
    ROUTE_MISSING,

    /**
     * 执行租约到期未被及时续租或完成，由恢复循环判定终态失败。
     */
    LEASE_EXPIRED
}
