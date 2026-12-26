package io.github.codingox.deferx.demo.kotlin

import io.github.codingox.deferx.DeferXContext
import io.github.codingox.deferx.DeferXListener
import org.springframework.stereotype.Component
import java.util.UUID
import java.util.concurrent.CopyOnWriteArrayList

/** 库存释放监听器实际收到的内容。 */
data class ObservedInventoryRelease(
    val event: InventoryReleaseEvent,
    val executionId: UUID,
    val attempt: Int,
    val maxAttempts: Int,
)

/**
 * 库存释放监听器：同步 public、返回 Unit（JVM void），由真实 Starter Worker 回调。
 */
@Component
class InventoryReleaseListener {

    private val observed = CopyOnWriteArrayList<ObservedInventoryRelease>()

    @DeferXListener(maxAttempts = 2, initialBackoff = "200ms", maxBackoff = "1s")
    fun onInventoryRelease(event: InventoryReleaseEvent, context: DeferXContext) {
        observed.add(
            ObservedInventoryRelease(
                event = event,
                executionId = context.executionId(),
                attempt = context.attempt(),
                maxAttempts = context.maxAttempts(),
            )
        )
    }

    fun observedInventoryReleases(): List<ObservedInventoryRelease> = observed.toList()
}
