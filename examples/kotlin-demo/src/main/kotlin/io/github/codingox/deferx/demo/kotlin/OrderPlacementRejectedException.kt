package io.github.codingox.deferx.demo.kotlin

import io.github.codingox.deferx.ScheduleResult

/**
 * 示范用的业务拒绝异常：订单落库并安排延迟任务后，业务校验失败，需要整体回滚。
 *
 * <p>附带 [scheduledResult] 仅用于让调用方/测试确认「调度确实已返回 Created 及 taskId，随后整体回滚」，
 * 回滚后该 taskId 不再可查询，也不得被监听器消费。</p>
 */
class OrderPlacementRejectedException(
    val scheduledResult: ScheduleResult,
    message: String,
) : RuntimeException(message)
