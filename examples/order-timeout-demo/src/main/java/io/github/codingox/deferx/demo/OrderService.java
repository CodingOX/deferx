package io.github.codingox.deferx.demo;

import io.github.codingox.deferx.CancelResult;
import io.github.codingox.deferx.DeferXScheduler;
import io.github.codingox.deferx.RescheduleResult;
import io.github.codingox.deferx.ScheduleResult;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;

/**
 * 订单业务服务：演示订单写入与延迟任务调度同库本地事务协同。
 *
 * @author CodingOX
 * @since 2026-12-25
 */
@Service
public class OrderService {

    private final JdbcTemplate jdbcTemplate;
    private final DeferXScheduler scheduler;

    public OrderService(JdbcTemplate jdbcTemplate, DeferXScheduler scheduler) {
        this.jdbcTemplate = jdbcTemplate;
        this.scheduler = scheduler;
    }

    /**
     * 下单并同事务安排超时关单任务。
     */
    @Transactional
    public ScheduleResult createOrder(String orderNo, Instant expireAt) {
        jdbcTemplate.update(
                "INSERT INTO demo_orders (order_no, status, expire_at_ms, close_count, audit_note) VALUES (?, 'UNPAID', ?, 0, NULL)",
                orderNo,
                expireAt.toEpochMilli()
        );
        return scheduler.schedule(new OrderTimeoutEvent(orderNo, expireAt.toEpochMilli()), expireAt, "order-create");
    }

    /**
     * 下单并安排任务后抛运行时异常，验证订单与延迟任务同事务原子回滚。
     */
    @Transactional
    public void createOrderAndRollback(String orderNo, Instant expireAt) {
        jdbcTemplate.update(
                "INSERT INTO demo_orders (order_no, status, expire_at_ms, close_count, audit_note) VALUES (?, 'UNPAID', ?, 0, NULL)",
                orderNo,
                expireAt.toEpochMilli()
        );
        scheduler.schedule(new OrderTimeoutEvent(orderNo, expireAt.toEpochMilli()), expireAt, "order-rollback");
        throw new IllegalStateException("模拟下单事务末尾异常触发回滚: " + orderNo);
    }

    /**
     * 同事务内重复安排相同业务标识任务并返回结果，同时更新订单审计备注以证明不破坏外层事务。
     */
    @Transactional
    public ScheduleResult scheduleDuplicateAndWriteAudit(String orderNo, Instant expireAt) {
        ScheduleResult result = scheduler.schedule(
                new OrderTimeoutEvent(orderNo, expireAt.toEpochMilli()),
                expireAt,
                "order-duplicate"
        );
        jdbcTemplate.update(
                "UPDATE demo_orders SET audit_note = ? WHERE order_no = ?",
                "dup-" + result.getClass().getSimpleName(),
                orderNo
        );
        return result;
    }

    /**
     * 延长订单到期时间并同步改期活跃延迟任务。
     */
    @Transactional
    public RescheduleResult extendOrder(String orderNo, Instant newExpireAt) {
        jdbcTemplate.update(
                "UPDATE demo_orders SET expire_at_ms = ? WHERE order_no = ? AND status = 'UNPAID'",
                newExpireAt.toEpochMilli(),
                orderNo
        );
        return scheduler.reschedule(OrderTimeoutEvent.class, orderNo, newExpireAt);
    }

    /**
     * 支付订单并同步取消活跃超时关单任务。
     */
    @Transactional
    public CancelResult payOrder(String orderNo) {
        jdbcTemplate.update(
                "UPDATE demo_orders SET status = 'PAID' WHERE order_no = ? AND status = 'UNPAID'",
                orderNo
        );
        return scheduler.cancel(OrderTimeoutEvent.class, orderNo);
    }
}
