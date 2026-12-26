package io.github.codingox.deferx.bench;

import io.github.codingox.deferx.DeferXContext;
import io.github.codingox.deferx.DeferXListener;
import io.github.codingox.deferx.NonRetryableDeferXException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.util.concurrent.ThreadLocalRandom;

/**
 * 压测任务统一监听器，同时消费有键与无键两类事件。
 *
 * <p>方法标注 {@link Transactional}，用于还原真实业务副作用与台账同事务提交/回滚语义；
 * 故障与延迟参数均从 {@link BenchControlState} 动态读取。</p>
 *
 * @author CodingOX
 * @since 2026-12-26
 */
@Component
public class BenchTaskListener {

    private final JdbcTemplate jdbcTemplate;
    private final BenchDatabaseSupport databaseSupport;
    private final BenchControlState controlState;

    public BenchTaskListener(
            JdbcTemplate jdbcTemplate,
            BenchDatabaseSupport databaseSupport,
            BenchControlState controlState) {
        this.jdbcTemplate = jdbcTemplate;
        this.databaseSupport = databaseSupport;
        this.controlState = controlState;
    }

    @DeferXListener
    @Transactional
    public void onKeyedTask(BenchTaskEvent event, DeferXContext context) {
        handle("bench.task", event.batchId(), event.seq(), event.forceNonRetryable(), context);
    }

    @DeferXListener
    @Transactional
    public void onKeylessTask(BenchKeylessEvent event, DeferXContext context) {
        handle("bench.keyless", event.batchId(), event.seq(), event.forceNonRetryable(), context);
    }

    private void handle(
            String eventType,
            String batchId,
            long seq,
            boolean forceNonRetryable,
            DeferXContext context) {
        if (forceNonRetryable) {
            throw new NonRetryableDeferXException("bench-force-nonretryable");
        }

        BenchControlState.ControlSnapshot cfg = controlState.snapshot();
        if (cfg.listenerDelayMs() > 0L) {
            try {
                Thread.sleep(cfg.listenerDelayMs());
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("bench-listener-interrupted", ex);
            }
        }

        if (cfg.nonRetryableFailureRatePct() > 0 || cfg.transientFailureRatePct() > 0) {
            int roll = ThreadLocalRandom.current().nextInt(100);
            if (roll < cfg.nonRetryableFailureRatePct()) {
                throw new NonRetryableDeferXException("bench-simulated-nonretryable");
            }
            if (roll < cfg.nonRetryableFailureRatePct() + cfg.transientFailureRatePct()) {
                throw new IllegalStateException("bench-simulated-transient-failure");
            }
        }

        if (cfg.idempotentLedgerEnabled()) {
            // 使用跨重试稳定的 executionId（即 taskId）作为台账主键保证幂等去重
            jdbcTemplate.update(
                    databaseSupport.insertLedgerIdempotentSql(),
                    context.executionId().toString(),
                    eventType,
                    batchId,
                    seq,
                    context.attempt()
            );
        }
    }
}
