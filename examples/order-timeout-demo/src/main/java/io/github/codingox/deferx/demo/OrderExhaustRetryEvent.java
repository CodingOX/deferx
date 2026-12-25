package io.github.codingox.deferx.demo;

import io.github.codingox.deferx.DeferXKey;
import io.github.codingox.deferx.DeferXType;

/**
 * 用于验证重试额度耗尽进入最终失败（FAILED）的独立订单事件。
 *
 * @param orderNo 业务标识（订单号）
 * @author CodingOX
 * @since 2026-12-25
 */
@DeferXType("demo.order.exhaust")
public record OrderExhaustRetryEvent(
        @DeferXKey String orderNo
) {
}
