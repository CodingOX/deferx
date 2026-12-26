package io.github.codingox.deferx.demo.kotlin

import io.github.codingox.deferx.DeferXContext
import io.github.codingox.deferx.DeferXListener
import org.springframework.stereotype.Component
import java.util.UUID
import java.util.concurrent.CopyOnWriteArrayList

/** 监听器实际收到的内容：同时记录重建后的完整事件与只读上下文。 */
data class ObservedOrderTimeout(
    val event: OrderTimeoutEvent,
    val executionId: UUID,
    val attempt: Int,
    val maxAttempts: Int,
)

/**
 * 订单超时监听器：同步 public、返回 Unit（JVM void），由真实 Starter Worker 回调。
 */
@Component
class OrderTimeoutListener {

    private val observed = CopyOnWriteArrayList<ObservedOrderTimeout>()

    @DeferXListener(maxAttempts = 3, initialBackoff = "200ms", maxBackoff = "1s")
    fun onOrderTimeout(event: OrderTimeoutEvent, context: DeferXContext) {
        observed.add(
            ObservedOrderTimeout(
                event = event,
                executionId = context.executionId(),
                attempt = context.attempt(),
                maxAttempts = context.maxAttempts(),
            )
        )
    }

    fun observedOrderTimeouts(): List<ObservedOrderTimeout> = observed.toList()
}
