package io.github.codingox.deferx.demo.kotlin

import io.github.codingox.deferx.DeferXContext
import io.github.codingox.deferx.DeferXListener
import org.springframework.stereotype.Component
import java.util.ArrayDeque
import java.util.UUID
import java.util.concurrent.atomic.AtomicLong

/** 库存释放监听器实际收到的内容。 */
data class ObservedInventoryRelease(
    val event: InventoryReleaseEvent,
    val taskId: UUID,
    val attempt: Int,
    val maxAttempts: Int,
)

/**
 * 库存释放监听器：同步 public、返回 Unit（JVM void），由真实 Starter Worker 回调。
 *
 * <p>示例监听器仅保留最近有界窗口（{@link #MAX_OBSERVED_RECORDS}）用于演示/测试断言，
 * 避免长期运行时在内存中无界堆积消费事件。</p>
 */
@Component
class InventoryReleaseListener {

    private val lock = Any()
    private val observed = ArrayDeque<ObservedInventoryRelease>()
    private val totalCount = AtomicLong()

    @DeferXListener(maxAttempts = 2, initialBackoff = "200ms", maxBackoff = "1s")
    fun onInventoryRelease(event: InventoryReleaseEvent, context: DeferXContext) {
        totalCount.incrementAndGet()
        synchronized(lock) {
            while (observed.size >= MAX_OBSERVED_RECORDS) {
                observed.removeFirst()
            }
            observed.addLast(
                ObservedInventoryRelease(
                    event = event,
                    taskId = context.taskId(),
                    attempt = context.attempt(),
                    maxAttempts = context.maxAttempts(),
                )
            )
        }
    }

    fun observedInventoryReleases(): List<ObservedInventoryRelease> = synchronized(lock) { observed.toList() }

    fun totalObservedCount(): Long = totalCount.get()

    companion object {
        const val MAX_OBSERVED_RECORDS = 1_000
    }
}
