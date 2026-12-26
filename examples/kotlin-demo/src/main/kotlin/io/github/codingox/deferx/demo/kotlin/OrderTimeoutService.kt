package io.github.codingox.deferx.demo.kotlin

import io.github.codingox.deferx.DeferXScheduler
import io.github.codingox.deferx.ScheduleResult
import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Transactional

/**
 * 订单超时业务服务。
 *
 * <p>类与 @Transactional 公共方法均显式声明为 Kotlin {@code open}：Kotlin 类与方法默认 final，
 * 若不开放则 Spring 无法生成 CGLIB 事务代理，业务行写入与任务安排将不在同一事务中。</p>
 */
@Service
open class OrderTimeoutService(
    private val jdbcTemplate: JdbcTemplate,
    private val scheduler: DeferXScheduler,
) {
    /** 订单落库与延迟任务安排在同一个本地事务中提交。 */
    @Transactional
    open fun placeOrder(event: OrderTimeoutEvent, remark: String): ScheduleResult =
        insertOrderAndSchedule(event, remark)

    /**
     * 订单落库并成功安排延迟任务后，业务校验抛出异常：验证业务行与任务行随外层事务真实整体回滚。
     */
    @Transactional
    open fun placeOrderThenFail(
        event: OrderTimeoutEvent,
        remark: String,
        failureMessage: String,
    ): ScheduleResult {
        val scheduled = insertOrderAndSchedule(event, remark)
        throw OrderPlacementRejectedException(scheduled, failureMessage)
    }

    @Transactional
    open fun recordReminderAttempt(
        event: OrderTimeoutEvent,
        remark: String,
        auditNote: String,
    ): ScheduleResult {
        jdbcTemplate.update(
            "INSERT INTO demo_kotlin_order_audit (order_no, note) VALUES (?, ?)",
            event.orderNo,
            auditNote,
        )
        // 同一事件类型 + @DeferXKey 已有活跃任务时，Starter 返回 AlreadyExists 且不把外层事务标记为 rollback-only，
        // 因此上面的审计写入仍会随本方法返回而提交；原任务载荷与备注保持不变。
        return scheduler.schedule(event, event.expiresAt, remark)
    }

    private fun insertOrderAndSchedule(event: OrderTimeoutEvent, remark: String): ScheduleResult {
        jdbcTemplate.update(
            "INSERT INTO demo_kotlin_orders (order_no, amount_in_cents, status) VALUES (?, ?, ?)",
            event.orderNo,
            event.amountInCents,
            "PENDING_PAYMENT",
        )
        return scheduler.schedule(event, event.expiresAt, remark)
    }
}
