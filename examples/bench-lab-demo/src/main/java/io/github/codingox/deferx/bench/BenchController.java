package io.github.codingox.deferx.bench;

import io.github.codingox.deferx.DeferXScheduler;
import io.github.codingox.deferx.ScheduleResult;
import org.springframework.core.env.Environment;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 压测靶场交互式控制与观测 REST 接口。
 *
 * @author CodingOX
 * @since 2026-12-26
 */
@RestController
@RequestMapping("/api/bench")
public class BenchController {

    private static final int MAX_INJECT_COUNT = 100_000;
    private static final int MAX_INJECT_CONCURRENCY = 32;

    private final DeferXScheduler scheduler;
    private final JdbcTemplate jdbcTemplate;
    private final BenchDatabaseSupport databaseSupport;
    private final BenchControlState controlState;
    private final BenchTerminalFailureNotifier failureNotifier;
    private final Environment environment;

    public BenchController(
            DeferXScheduler scheduler,
            JdbcTemplate jdbcTemplate,
            BenchDatabaseSupport databaseSupport,
            BenchControlState controlState,
            BenchTerminalFailureNotifier failureNotifier,
            Environment environment) {
        this.scheduler = scheduler;
        this.jdbcTemplate = jdbcTemplate;
        this.databaseSupport = databaseSupport;
        this.controlState = controlState;
        this.failureNotifier = failureNotifier;
        this.environment = environment;
    }

    /**
     * 批量注入压测任务（支持有键/无键、集中同秒到期或均匀打散、强制不可重试任务）。
     */
    @PostMapping("/inject")
    public ResponseEntity<?> inject(@RequestBody InjectRequest request) {
        if (request == null || request.count() == null) {
            return badRequest("count 不能为空");
        }
        int count = request.count();
        if (count < 1 || count > MAX_INJECT_COUNT) {
            return badRequest("count 必须在 1.." + MAX_INJECT_COUNT + " 之间");
        }
        boolean keyed = request.keyed() == null || request.keyed();
        long delayMs = request.delayMs() == null ? 0L : request.delayMs();
        if (delayMs < 0L) {
            return badRequest("delayMs 不能为负数");
        }
        long spreadMs = request.spreadMs() == null ? 0L : request.spreadMs();
        if (spreadMs < 0L) {
            return badRequest("spreadMs 不能为负数");
        }
        int concurrency = request.concurrency() == null ? 4 : request.concurrency();
        if (concurrency < 1 || concurrency > MAX_INJECT_CONCURRENCY) {
            return badRequest("concurrency 必须在 1.." + MAX_INJECT_CONCURRENCY + " 之间");
        }
        int forceNonRetryableCount = request.forceNonRetryableCount() == null ? 0 : request.forceNonRetryableCount();
        if (forceNonRetryableCount < 0 || forceNonRetryableCount > count) {
            return badRequest("forceNonRetryableCount 必须在 0.." + count + " 之间");
        }

        String batchId = (request.batchId() == null || request.batchId().isBlank())
                ? UUID.randomUUID().toString().substring(0, 8)
                : request.batchId().trim();
        int nonRetryStartSeq = count - forceNonRetryableCount;

        AtomicInteger created = new AtomicInteger();
        AtomicInteger alreadyExists = new AtomicInteger();
        AtomicInteger failed = new AtomicInteger();
        long startNanos = System.nanoTime();
        long createdAtMs = System.currentTimeMillis();

        int workerCount = Math.min(concurrency, count);
        if (workerCount == 1) {
            for (int seq = 0; seq < count; seq++) {
                submitOne(batchId, seq, count, keyed, delayMs, spreadMs, createdAtMs,
                        seq >= nonRetryStartSeq, created, alreadyExists, failed);
            }
        } else {
            ExecutorService pool = Executors.newFixedThreadPool(workerCount);
            try {
                List<Future<?>> futures = new ArrayList<>(workerCount);
                for (int workerIdx = 0; workerIdx < workerCount; workerIdx++) {
                    final int start = workerIdx;
                    futures.add(pool.submit(() -> {
                        for (int seq = start; seq < count; seq += workerCount) {
                            submitOne(batchId, seq, count, keyed, delayMs, spreadMs, createdAtMs,
                                    seq >= nonRetryStartSeq, created, alreadyExists, failed);
                        }
                    }));
                }
                for (Future<?> future : futures) {
                    future.get();
                }
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                return ResponseEntity.internalServerError()
                        .body(Map.of("error", "批量注入线程被中断"));
            } catch (ExecutionException ex) {
                return ResponseEntity.internalServerError()
                        .body(Map.of("error", "批量注入执行异常: " + ex.getCause()));
            } finally {
                pool.shutdownNow();
            }
        }

        long elapsedMs = Math.max(1L, (System.nanoTime() - startNanos) / 1_000_000L);
        double throughputPerSec = Math.round((count * 1000.0 / elapsedMs) * 100.0) / 100.0;
        return ResponseEntity.ok(new InjectResponse(
                batchId,
                created.get(),
                alreadyExists.get(),
                failed.get(),
                elapsedMs,
                throughputPerSec
        ));
    }

    private void submitOne(
            String batchId,
            int seq,
            int count,
            boolean keyed,
            long delayMs,
            long spreadMs,
            long createdAtMs,
            boolean forceNonRetryable,
            AtomicInteger created,
            AtomicInteger alreadyExists,
            AtomicInteger failed) {
        long spreadOffset = (spreadMs == 0L || count <= 1)
                ? 0L
                : (seq * spreadMs) / (count - 1);
        long totalDelayMs = delayMs + spreadOffset;
        long expectedExecuteAtMs = createdAtMs + totalDelayMs;
        Object event = keyed
                ? new BenchTaskEvent(batchId + "-" + seq, batchId, seq, createdAtMs, expectedExecuteAtMs, forceNonRetryable)
                : new BenchKeylessEvent(batchId, seq, createdAtMs, expectedExecuteAtMs, forceNonRetryable);
        try {
            // 使用 Duration 重载由 Starter 基于 DB 当前时间起算，避免应用与数据库时钟漂移
            ScheduleResult result = scheduler.schedule(event, Duration.ofMillis(totalDelayMs), "bench:" + batchId);
            if (result instanceof ScheduleResult.Created) {
                created.incrementAndGet();
            } else if (result instanceof ScheduleResult.AlreadyExists) {
                alreadyExists.incrementAndGet();
            }
        } catch (RuntimeException ex) {
            failed.incrementAndGet();
        }
    }

    @GetMapping("/control")
    public BenchControlState.ControlSnapshot getControl() {
        return controlState.snapshot();
    }

    @PostMapping("/control")
    public ResponseEntity<?> updateControl(@RequestBody ControlUpdateRequest request) {
        if (request == null) {
            return badRequest("请求体不能为空");
        }
        try {
            BenchControlState.ControlSnapshot updated = controlState.update(
                    request.listenerDelayMs(),
                    request.transientFailureRatePct(),
                    request.nonRetryableFailureRatePct(),
                    request.idempotentLedgerEnabled()
            );
            return ResponseEntity.ok(updated);
        } catch (IllegalArgumentException ex) {
            return badRequest(ex.getMessage());
        }
    }

    @GetMapping("/stats")
    public BenchStatsResponse stats() {
        long[] counts = new long[5];
        jdbcTemplate.query(
                "SELECT status, COUNT(*) AS cnt FROM deferx_task GROUP BY status",
                rs -> {
                    int status = rs.getInt("status");
                    long cnt = rs.getLong("cnt");
                    if (status >= 0 && status < counts.length) {
                        counts[status] = cnt;
                    }
                }
        );
        long total = counts[0] + counts[1] + counts[2] + counts[3] + counts[4];
        Long dueBacklogCount = jdbcTemplate.queryForObject(databaseSupport.dueBacklogCountSql(), Long.class);
        Long oldestDueLagMs = jdbcTemplate.queryForObject(databaseSupport.oldestDueLagMsSql(), Long.class);
        Long ledgerCount = jdbcTemplate.queryForObject("SELECT COUNT(*) FROM bench_execution_ledger", Long.class);
        boolean redisEnabled = environment.getProperty("deferx.redis.enabled", Boolean.class, false);

        return new BenchStatsResponse(
                counts[0],
                counts[1],
                counts[2],
                counts[3],
                counts[4],
                total,
                dueBacklogCount != null ? dueBacklogCount : 0L,
                oldestDueLagMs != null ? oldestDueLagMs : 0L,
                ledgerCount != null ? ledgerCount : 0L,
                failureNotifier.snapshot(),
                databaseSupport.dialect().label(),
                controlState.instanceId(),
                redisEnabled
        );
    }

    @DeleteMapping("/reset")
    public ResponseEntity<?> reset(
            @RequestParam(name = "resetCounters", defaultValue = "true") boolean resetCounters) {
        // 默认关闭高危全表清空能力，必须由运行侧显式配置 bench.allow-reset=true 才允许执行
        boolean allowReset = environment.getProperty("bench.allow-reset", Boolean.class, false);
        if (!allowReset) {
            return ResponseEntity.status(HttpStatus.FORBIDDEN).body(Map.of(
                    "error", "全表重置接口默认关闭，请仅在独立本地靶场显式开启 bench.allow-reset=true（或环境变量 BENCH_ALLOW_RESET=true）"
            ));
        }
        int deletedTasks = jdbcTemplate.update("DELETE FROM deferx_task");
        int deletedLedger = jdbcTemplate.update("DELETE FROM bench_execution_ledger");
        if (resetCounters) {
            failureNotifier.resetMemoryCounters();
        }
        return ResponseEntity.ok(new ResetResponse(deletedTasks, deletedLedger, resetCounters));
    }

    private static ResponseEntity<Map<String, String>> badRequest(String message) {
        return ResponseEntity.badRequest().body(Map.of("error", message));
    }

    public record InjectRequest(
            String batchId,
            Integer count,
            Boolean keyed,
            Long delayMs,
            Long spreadMs,
            Integer concurrency,
            Integer forceNonRetryableCount
    ) {
    }

    public record InjectResponse(
            String batchId,
            int created,
            int alreadyExists,
            int failed,
            long elapsedMs,
            double throughputPerSec
    ) {
    }

    public record ControlUpdateRequest(
            Long listenerDelayMs,
            Integer transientFailureRatePct,
            Integer nonRetryableFailureRatePct,
            Boolean idempotentLedgerEnabled
    ) {
    }

    public record BenchStatsResponse(
            long pending,
            long processing,
            long success,
            long cancelled,
            long failed,
            long total,
            long dueBacklogCount,
            long oldestDueLagMs,
            long ledgerCount,
            BenchTerminalFailureNotifier.NotifiedFailureStats notifiedTerminalFailures,
            String dbDialect,
            String instanceId,
            boolean redisEnabled
    ) {
    }

    public record ResetResponse(
            int deletedTasks,
            int deletedLedger,
            boolean countersReset
    ) {
    }
}
