package io.github.codingox.deferx.internal.cleanup;

import io.github.codingox.deferx.autoconfigure.DeferXProperties;
import io.github.codingox.deferx.internal.jdbc.DeferXTaskRepository;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.fail;

/**
 * {@link DeferXCleanup} L1 单元测试：通过包私有 {@link CleanupTaskStore} 窄接缝脱离 JDBC 代理，
 * 直接验证并发零行删除预算有界、多终态防饿死与异常隔离、时长下界/超大值与毫秒截断安全边界。
 *
 * @author CodingOX
 * @since 2026-12-25
 */
class DeferXCleanupUnitTest {

    private static final Instant FIXED_DB_NOW = Instant.parse("2026-12-25T02:00:00.123Z");

    @Test
    void shouldBoundWorkWhenConcurrentZeroRowDeletesKeepOccurring() {
        AtomicInteger listCalls = new AtomicInteger();
        FakeCleanupTaskStore store = new FakeCleanupTaskStore(FIXED_DB_NOW) {
            @Override
            List<UUID> onListFinished(short status, Instant cutoff, int limit) {
                int calls = listCalls.incrementAndGet();
                if (calls > (DeferXCleanup.INTERNAL_ROUND_LIMIT / DeferXCleanup.INTERNAL_BATCH_LIMIT) + 4) {
                    fail("并发零行删除突破单轮工作量上限，调用次数=" + calls);
                }
                if (status == DeferXTaskRepository.STATUS_SUCCESS) {
                    return randomIds(limit);
                }
                return List.of();
            }

            @Override
            public int deleteFinishedBounded(List<UUID> ids, short status, Instant cutoff) {
                // 模拟另一副本抢先删除，本副本每次均影响 0 行
                return 0;
            }
        };
        DeferXCleanup cleanup = new DeferXCleanup(defaultProperties(), store);

        int deleted = cleanup.runOnce();

        assertThat(deleted).isZero();
        assertThat(listCalls.get())
                .as("零行删除也必须按候选扫描数扣减单轮预算")
                .isLessThanOrEqualTo(DeferXCleanup.INTERNAL_ROUND_LIMIT / DeferXCleanup.INTERNAL_BATCH_LIMIT + 2);
        int scannedCandidates = store.listedCounts.stream().mapToInt(Integer::intValue).sum();
        assertThat(scannedCandidates).isLessThanOrEqualTo(DeferXCleanup.INTERNAL_ROUND_LIMIT);
    }

    @Test
    void shouldShareRoundBudgetAcrossTerminalStatusesWithoutStarvingCancelledOrFailed() {
        Map<Short, AtomicInteger> deletedByStatus = new HashMap<>();
        deletedByStatus.put(DeferXTaskRepository.STATUS_SUCCESS, new AtomicInteger());
        deletedByStatus.put(DeferXTaskRepository.STATUS_CANCELLED, new AtomicInteger());
        deletedByStatus.put(DeferXTaskRepository.STATUS_FAILED, new AtomicInteger());

        FakeCleanupTaskStore store = new FakeCleanupTaskStore(FIXED_DB_NOW) {
            @Override
            List<UUID> onListFinished(short status, Instant cutoff, int limit) {
                if (status == DeferXTaskRepository.STATUS_SUCCESS) {
                    return randomIds(limit);
                }
                int already = deletedByStatus.get(status).get();
                int remain = Math.max(0, DeferXCleanup.INTERNAL_BATCH_LIMIT - already);
                return remain == 0 ? List.of() : randomIds(Math.min(limit, remain));
            }

            @Override
            public int deleteFinishedBounded(List<UUID> ids, short status, Instant cutoff) {
                deletedByStatus.get(status).addAndGet(ids.size());
                return ids.size();
            }
        };
        DeferXProperties props = defaultProperties();
        props.getCleanup().setFailedRetention("30d");
        DeferXCleanup cleanup = new DeferXCleanup(props, store);

        int total = cleanup.runOnce();

        assertThat(total).isEqualTo(DeferXCleanup.INTERNAL_ROUND_LIMIT);
        assertThat(deletedByStatus.get(DeferXTaskRepository.STATUS_CANCELLED).get())
                .as("SUCCESS 积压不得饿死 CANCELLED")
                .isGreaterThanOrEqualTo(DeferXCleanup.INTERNAL_BATCH_LIMIT);
        assertThat(deletedByStatus.get(DeferXTaskRepository.STATUS_FAILED).get())
                .as("SUCCESS 积压不得饿死有限保留期的 FAILED")
                .isGreaterThanOrEqualTo(DeferXCleanup.INTERNAL_BATCH_LIMIT);
        assertThat(deletedByStatus.get(DeferXTaskRepository.STATUS_SUCCESS).get())
                .as("SUCCESS 自身也必须获得至少一批配额")
                .isGreaterThanOrEqualTo(DeferXCleanup.INTERNAL_BATCH_LIMIT);
    }

    @Test
    void shouldIsolateSingleStatusFailureAndContinueOtherTerminalStatuses() {
        FakeCleanupTaskStore store = new FakeCleanupTaskStore(FIXED_DB_NOW) {
            @Override
            List<UUID> onListFinished(short status, Instant cutoff, int limit) {
                if (status == DeferXTaskRepository.STATUS_SUCCESS) {
                    throw new IllegalStateException("模拟 SUCCESS 查询故障");
                }
                return serveOnce(status, 5, limit);
            }
        };
        DeferXProperties props = defaultProperties();
        props.getCleanup().setFailedRetention("30d");
        DeferXCleanup cleanup = new DeferXCleanup(props, store);

        int deleted = cleanup.runOnce();

        assertThat(deleted)
                .as("单终态失败不得阻断 CANCELLED 与 FAILED 本轮清理")
                .isEqualTo(10);
    }

    @Test
    void shouldRejectSubMillisecondDurationsAtConstruction() {
        FakeCleanupTaskStore store = new FakeCleanupTaskStore(FIXED_DB_NOW);

        DeferXProperties badInterval = defaultProperties();
        badInterval.getCleanup().setInterval(Duration.ofNanos(500_000));
        assertThatThrownBy(() -> new DeferXCleanup(badInterval, store))
                .isInstanceOf(IllegalStateException.class);

        DeferXProperties tinyInterval = defaultProperties();
        tinyInterval.getCleanup().setInterval(Duration.ofNanos(1));
        assertThatThrownBy(() -> new DeferXCleanup(tinyInterval, store))
                .isInstanceOf(IllegalStateException.class);

        DeferXProperties badSuccess = defaultProperties();
        badSuccess.getCleanup().setSuccessRetention(Duration.ofNanos(500_000));
        assertThatThrownBy(() -> new DeferXCleanup(badSuccess, store))
                .isInstanceOf(IllegalStateException.class);

        DeferXProperties badCancelled = defaultProperties();
        badCancelled.getCleanup().setCancelledRetention(Duration.ofNanos(500_000));
        assertThatThrownBy(() -> new DeferXCleanup(badCancelled, store))
                .isInstanceOf(IllegalStateException.class);

        DeferXProperties badFailed = defaultProperties();
        badFailed.getCleanup().setFailedRetention("PT0.0005S");
        assertThatThrownBy(() -> new DeferXCleanup(badFailed, store))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void shouldKeepCleanupThreadAliveWhenIntervalExceedsLongMaxNanos() throws InterruptedException {
        FakeCleanupTaskStore store = new FakeCleanupTaskStore(FIXED_DB_NOW);
        DeferXProperties props = defaultProperties();
        // > 292 年：Duration.toNanos() 会抛 ArithmeticException
        props.getCleanup().setInterval(Duration.ofDays(200_000));
        DeferXCleanup cleanup = new DeferXCleanup(props, store);

        cleanup.start();
        try {
            Thread.sleep(150);
            Thread cleanupThread = findThread("deferx-cleanup");
            assertThat(cleanupThread)
                    .as("超大 interval 不得导致后台清理线程因 toNanos() 溢出死亡")
                    .isNotNull();
            assertThat(cleanupThread.isAlive()).isTrue();
            assertThat(cleanup.isRunning()).isTrue();
        } finally {
            cleanup.stop();
        }
        assertThat(cleanup.isRunning()).isFalse();
    }

    @Test
    void shouldSkipSafelyWhenRetentionCutoffPrecedesMysqlLowerBound() {
        AtomicInteger listCalls = new AtomicInteger();
        FakeCleanupTaskStore store = new FakeCleanupTaskStore(FIXED_DB_NOW) {
            @Override
            List<UUID> onListFinished(short status, Instant cutoff, int limit) {
                if (status == DeferXTaskRepository.STATUS_SUCCESS) {
                    listCalls.incrementAndGet();
                }
                return List.of();
            }
        };
        DeferXProperties props = defaultProperties();
        props.getCleanup().setSuccessRetention(Duration.ofDays(500_000));
        DeferXCleanup cleanup = new DeferXCleanup(props, store);

        int deleted = cleanup.runOnce();

        assertThat(deleted).isZero();
        assertThat(listCalls.get())
                .as("cutoff 早于 1000-01-01 时应安全跳过查询，避免双库下溢报错")
                .isZero();
    }

    @Test
    void shouldTruncateSubMillisecondRetentionCutoffToMillisConservatively() {
        List<Instant> listCutoffs = new ArrayList<>();
        List<Instant> deleteCutoffs = new ArrayList<>();
        UUID id = UUID.randomUUID();
        FakeCleanupTaskStore store = new FakeCleanupTaskStore(FIXED_DB_NOW) {
            @Override
            List<UUID> onListFinished(short status, Instant cutoff, int limit) {
                if (status == DeferXTaskRepository.STATUS_SUCCESS) {
                    listCutoffs.add(cutoff);
                    return listCutoffs.size() == 1 ? List.of(id) : List.of();
                }
                return List.of();
            }

            @Override
            public int deleteFinishedBounded(List<UUID> ids, short status, Instant cutoff) {
                deleteCutoffs.add(cutoff);
                return ids.size();
            }
        };
        Duration retention = Duration.parse("PT0.0015S");
        DeferXProperties props = defaultProperties();
        props.getCleanup().setSuccessRetention(retention);
        DeferXCleanup cleanup = new DeferXCleanup(props, store);

        cleanup.runOnce();

        Instant exact = FIXED_DB_NOW.minus(retention);
        assertThat(listCutoffs).isNotEmpty();
        assertThat(deleteCutoffs).isNotEmpty();
        assertThat(listCutoffs.get(0).getNano() % 1_000_000)
                .as("查询 cutoff 应与 MySQL/PG 整毫秒精度对齐")
                .isZero();
        assertThat(listCutoffs.get(0))
                .as("对齐后不得晚于精确截止时间（保守保留）")
                .isBeforeOrEqualTo(exact);
        assertThat(deleteCutoffs.get(0)).isEqualTo(listCutoffs.get(0));
    }

    @Test
    void shouldParseValidFailedRetentionValuesIncludingCaseInsensitiveNever() {
        assertThat(DeferXCleanup.parseFailedRetention("30d")).contains(Duration.ofDays(30));
        assertThat(DeferXCleanup.parseFailedRetention("1h")).contains(Duration.ofHours(1));
        assertThat(DeferXCleanup.parseFailedRetention("PT10S")).contains(Duration.ofSeconds(10));
        assertThat(DeferXCleanup.parseFailedRetention("never")).isEmpty();
        assertThat(DeferXCleanup.parseFailedRetention(" NEVER ")).isEmpty();
    }

    @Test
    void shouldUseRaisedInternalDefaultsAndValidateCustomBudgets() {
        assertThat(DeferXCleanup.INTERNAL_BATCH_LIMIT).isEqualTo(100);
        assertThat(DeferXCleanup.INTERNAL_ROUND_LIMIT).isEqualTo(5_000);

        FakeCleanupTaskStore store = new FakeCleanupTaskStore(FIXED_DB_NOW);
        DeferXProperties props = defaultProperties();
        assertThatThrownBy(() -> new DeferXCleanup(props, store, 0, 10))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new DeferXCleanup(props, store, 20, 10))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static DeferXProperties defaultProperties() {
        DeferXProperties props = new DeferXProperties();
        props.getCleanup().setEnabled(true);
        props.getCleanup().setInterval(Duration.ofHours(1));
        props.getCleanup().setSuccessRetention(Duration.ofDays(30));
        props.getCleanup().setCancelledRetention(Duration.ofDays(30));
        props.getCleanup().setFailedRetention("never");
        return props;
    }

    private static Thread findThread(String name) {
        for (Thread t : Thread.getAllStackTraces().keySet()) {
            if (name.equals(t.getName())) {
                return t;
            }
        }
        return null;
    }

    private static List<UUID> randomIds(int count) {
        List<UUID> ids = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            ids.add(UUID.randomUUID());
        }
        return ids;
    }

    private static class FakeCleanupTaskStore implements CleanupTaskStore {
        private final Instant dbNow;
        private final Map<Short, Integer> servedCounts = new HashMap<>();
        final List<Integer> listedCounts = new ArrayList<>();

        FakeCleanupTaskStore(Instant dbNow) {
            this.dbNow = dbNow;
        }

        List<UUID> serveOnce(short status, int totalAvailable, int limit) {
            int served = servedCounts.getOrDefault(status, 0);
            int remain = Math.max(0, totalAvailable - served);
            if (remain == 0) {
                return List.of();
            }
            int take = Math.min(limit, remain);
            servedCounts.put(status, served + take);
            return randomIds(take);
        }

        List<UUID> onListFinished(short status, Instant cutoff, int limit) {
            return List.of();
        }

        @Override
        public Instant queryDbNow() {
            return dbNow;
        }

        @Override
        public List<UUID> listFinishedIds(short status, Instant cutoff, int limit) {
            List<UUID> ids = onListFinished(status, cutoff, limit);
            listedCounts.add(ids.size());
            return ids;
        }

        @Override
        public int deleteFinishedBounded(List<UUID> ids, short status, Instant cutoff) {
            return ids.size();
        }
    }
}
