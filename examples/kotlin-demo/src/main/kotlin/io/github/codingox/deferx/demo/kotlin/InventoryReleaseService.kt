package io.github.codingox.deferx.demo.kotlin

import io.github.codingox.deferx.DeferXScheduler
import io.github.codingox.deferx.ScheduleResult
import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Transactional

/**
 * 库存预占释放业务服务（Kotlin 显式 open，供 Spring CGLIB 代理 @Transactional）。
 */
@Service
open class InventoryReleaseService(
    private val scheduler: DeferXScheduler,
) {
    /**
     * 按 releaseAt 安排库存释放延迟任务。
     *
     * <p>同一 UUID 业务标识已有活跃任务时返回 [ScheduleResult.AlreadyExists] 且不覆盖原任务；
     * 不同 UUID 业务标识相互独立。</p>
     */
    @Transactional
    open fun requestRelease(event: InventoryReleaseEvent, remark: String): ScheduleResult =
        scheduler.schedule(event, event.releaseAt, remark)
}
