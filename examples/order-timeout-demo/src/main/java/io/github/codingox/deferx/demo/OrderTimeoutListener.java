package io.github.codingox.deferx.demo;

import io.github.codingox.deferx.DeferXContext;
import io.github.codingox.deferx.DeferXListener;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.support.JdbcUtils;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import javax.sql.DataSource;
import java.sql.DatabaseMetaData;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.Locale;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

/**
 * 订单超时关单与重试耗尽监听器。
 *
 * <p>执行关键防线：到期时必须从业务库重读当前订单状态、当前到期时间与数据库当前时间（到期复核）。
 * 由于 DeferX {@code reschedule} 仅调整调度时间而不改写已持久化事件载荷，
 * 不能单独依赖 {@code row.expireAtMs > event.expectedExpireAtMs} 判定跳过（否则延期改期后的订单永不关单），
 * 必须以数据库当前时间核对业务到期时间是否真正到达。关单写库时先执行带状态与到期时间条件更新，
 * 影响行数为 1 时才写入幂等台账。数据库方言在首次执行监听时惰性探测（禁用态零探测，探测异常不缓存失败结果）。</p>
 *
 * @author CodingOX
 * @since 2026-12-25
 */
@Component
public class OrderTimeoutListener {

    private static final Logger log = LoggerFactory.getLogger(OrderTimeoutListener.class);
    private static final DateTimeFormatter MYSQL_READ_UTC =
            DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSSSSS");
    /** 仅保留最近有界消费记录供演示与测试断言，避免长期运行时无界增长。 */
    static final int MAX_RECORDED_INVOCATIONS = 1_000;

    private final JdbcTemplate jdbcTemplate;
    private volatile Boolean isMySql;
    private final Object invocationsLock = new Object();
    private final Deque<InvocationRecord> invocations = new ArrayDeque<>();
    private final AtomicLong totalInvocationCount = new AtomicLong();

    private volatile Consumer<InvocationContext> timeoutEnterHook = ctx -> {
    };
    private volatile Consumer<InvocationContext> timeoutAfterWriteHook = ctx -> {
    };
    private volatile Consumer<InvocationContext> exhaustHook = ctx -> {
    };

    public OrderTimeoutListener(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    /**
     * 处理订单超时关单事件（支持测试观察/故障注入钩子）。
     */
    @DeferXListener(maxAttempts = 3, initialBackoff = "300ms", maxBackoff = "1s")
    @Transactional
    public void onOrderTimeout(OrderTimeoutEvent event, DeferXContext context) {
        long enteredNano = System.nanoTime();
        InvocationContext hookCtx = new InvocationContext(
                "demo.order.timeout",
                event.orderNo(),
                context.taskId(),
                context.attempt(),
                context.maxAttempts(),
                enteredNano
        );

        // 先执行入口观察钩子（便于测试在独立连接上观测 PROCESSING 状态与本轮 claim_token）
        timeoutEnterHook.accept(hookCtx);

        // 到期复核：必须回查业务库当前状态、到期时间与 DB 当前时间，不能盲信事件快照
        List<OrderRow> rows = jdbcTemplate.query(
                "SELECT status, expire_at_ms FROM demo_orders WHERE order_no = ?",
                (rs, rowNum) -> new OrderRow(rs.getString("status"), rs.getLong("expire_at_ms")),
                event.orderNo()
        );
        if (rows.isEmpty()) {
            record(hookCtx, "SKIPPED_NOT_FOUND");
            log.info("订单不存在，跳过关单 orderNo={}", event.orderNo());
            return;
        }
        OrderRow row = rows.get(0);
        if (!"UNPAID".equals(row.status())) {
            record(hookCtx, "SKIPPED_STATUS_" + row.status());
            log.info("订单当前状态非未支付，跳过关单 orderNo={} status={}", event.orderNo(), row.status());
            return;
        }
        long dbNowMs = queryDbNowMs();
        if (row.expireAtMs() > dbNowMs) {
            String reason = row.expireAtMs() > event.expectedExpireAtMs()
                    ? "SKIPPED_EXTENDED"
                    : "SKIPPED_NOT_YET_DUE";
            record(hookCtx, reason);
            log.info("订单尚未到当前 DB 到期时间，跳过关单 orderNo={} reason={} dbExpireAtMs={} dbNowMs={} expectedExpireAtMs={}",
                    event.orderNo(), reason, row.expireAtMs(), dbNowMs, event.expectedExpireAtMs());
            return;
        }

        // 幂等关单：先执行带状态与到期时间条件更新，仅当确实关单成功（影响 1 行）才写入幂等台账
        int updated = jdbcTemplate.update(
                "UPDATE demo_orders SET status = 'CLOSED', close_count = close_count + 1 "
                        + "WHERE order_no = ? AND status = 'UNPAID' AND expire_at_ms <= ?",
                event.orderNo(),
                dbNowMs
        );
        if (updated == 0) {
            record(hookCtx, "SKIPPED_CONCURRENT_UPDATE");
            log.info("订单状态已变化或尚未到期，跳过关单 orderNo={} dbNowMs={}", event.orderNo(), dbNowMs);
            return;
        }
        jdbcTemplate.update(
                "INSERT INTO demo_order_close_ledger (execution_id, order_no, attempt) VALUES (?, ?, ?)",
                context.taskId().toString(),
                event.orderNo(),
                context.attempt()
        );

        // 写入后、事务提交前执行钩子（便于验证抛出瞬时异常时订单更新与台账一并回滚）
        timeoutAfterWriteHook.accept(hookCtx);
        record(hookCtx, "CLOSED");
    }

    /**
     * 处理重试额度耗尽验证事件。
     */
    @DeferXListener(maxAttempts = 2, initialBackoff = "200ms", maxBackoff = "1s")
    @Transactional
    public void onOrderExhaust(OrderExhaustRetryEvent event, DeferXContext context) {
        InvocationContext hookCtx = new InvocationContext(
                "demo.order.exhaust",
                event.orderNo(),
                context.taskId(),
                context.attempt(),
                context.maxAttempts(),
                System.nanoTime()
        );
        record(hookCtx, "ENTERED");
        exhaustHook.accept(hookCtx);
    }

    public void setTimeoutEnterHook(Consumer<InvocationContext> hook) {
        this.timeoutEnterHook = hook != null ? hook : ctx -> {
        };
    }

    public void setTimeoutAfterWriteHook(Consumer<InvocationContext> hook) {
        this.timeoutAfterWriteHook = hook != null ? hook : ctx -> {
        };
    }

    public void setExhaustHook(Consumer<InvocationContext> hook) {
        this.exhaustHook = hook != null ? hook : ctx -> {
        };
    }

    public void resetHooksAndRecords() {
        timeoutEnterHook = ctx -> {
        };
        timeoutAfterWriteHook = ctx -> {
        };
        exhaustHook = ctx -> {
        };
        synchronized (invocationsLock) {
            invocations.clear();
        }
        totalInvocationCount.set(0L);
    }

    public List<InvocationRecord> invocationsFor(String orderNo) {
        synchronized (invocationsLock) {
            return invocations.stream()
                    .filter(rec -> rec.orderNo().equals(orderNo))
                    .toList();
        }
    }

    public long totalInvocationCount() {
        return totalInvocationCount.get();
    }

    private void record(InvocationContext ctx, String outcome) {
        totalInvocationCount.incrementAndGet();
        synchronized (invocationsLock) {
            while (invocations.size() >= MAX_RECORDED_INVOCATIONS) {
                invocations.removeFirst();
            }
            invocations.addLast(new InvocationRecord(
                    ctx.eventType(),
                    ctx.orderNo(),
                    ctx.executionId(),
                    ctx.attempt(),
                    ctx.maxAttempts(),
                    ctx.enteredNano(),
                    outcome
            ));
        }
    }

    private long queryDbNowMs() {
        Boolean cached = isMySql;
        if (cached == null) {
            cached = detectMySql(jdbcTemplate.getDataSource());
            isMySql = cached;
        }
        if (cached) {
            String raw = jdbcTemplate.queryForObject(
                    "SELECT DATE_FORMAT(UTC_TIMESTAMP(3), '%Y-%m-%dT%H:%i:%s.%f')",
                    String.class
            );
            return LocalDateTime.parse(raw, MYSQL_READ_UTC).toInstant(ZoneOffset.UTC).toEpochMilli();
        }
        Instant now = jdbcTemplate.queryForObject(
                "SELECT CURRENT_TIMESTAMP(3)",
                (rs, rowNum) -> rs.getObject(1, OffsetDateTime.class).toInstant()
        );
        return now.toEpochMilli();
    }

    /**
     * 首次执行监听时惰性探测数据库方言（禁用态零探测，探测异常抛出交由 Worker 重试且不写入缓存）。
     */
    private static boolean detectMySql(DataSource dataSource) {
        if (dataSource == null) {
            throw new IllegalStateException("探测数据库方言失败：DataSource 为空");
        }
        try {
            String product = JdbcUtils.extractDatabaseMetaData(dataSource, DatabaseMetaData::getDatabaseProductName);
            return product != null && product.toLowerCase(Locale.ROOT).contains("mysql");
        } catch (Exception ex) {
            throw new IllegalStateException("探测数据库方言失败", ex);
        }
    }

    private record OrderRow(String status, long expireAtMs) {
    }

    public record InvocationContext(
            String eventType,
            String orderNo,
            UUID executionId,
            int attempt,
            int maxAttempts,
            long enteredNano
    ) {
    }

    public record InvocationRecord(
            String eventType,
            String orderNo,
            UUID executionId,
            int attempt,
            int maxAttempts,
            long enteredNano,
            String outcome
    ) {
    }
}
