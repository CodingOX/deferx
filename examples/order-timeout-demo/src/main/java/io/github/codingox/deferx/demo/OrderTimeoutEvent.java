package io.github.codingox.deferx.demo;

import io.github.codingox.deferx.DeferXKey;
import io.github.codingox.deferx.DeferXType;

/**
 * 订单超时关单延迟事件。
 *
 * <p>使用稳定事件名 {@code demo.order.timeout}，业务标识为 {@code orderNo}；
 * {@code expectedExpireAtMs} 用于到期执行时与业务表当前到期时间复核，避免过期计划误关单。</p>
 *
 * @param orderNo            业务标识（订单号）
 * @param expectedExpireAtMs 创建本任务时预期的订单到期时间（UTC 毫秒时间戳）
 * @author CodingOX
 * @since 2026-12-25
 */
@DeferXType("demo.order.timeout")
public record OrderTimeoutEvent(
        @DeferXKey String orderNo,
        long expectedExpireAtMs
) {
}
