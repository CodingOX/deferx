package io.github.codingox.deferx.internal.worker;

import io.github.codingox.deferx.DeferXListener;
import io.github.codingox.deferx.DeferXType;
import io.github.codingox.deferx.autoconfigure.DeferXProperties;
import io.github.codingox.deferx.internal.event.DeferXEventCodec;
import io.github.codingox.deferx.internal.event.DeferXEventMetadata;
import io.github.codingox.deferx.internal.event.DeferXEventRegistry;
import io.github.codingox.deferx.internal.jdbc.DeferXDatabaseDialect;
import io.github.codingox.deferx.internal.jdbc.DeferXJdbcResources;
import io.github.codingox.deferx.internal.redis.DeferXRedisIndex;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;

import javax.sql.DataSource;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import java.util.Locale;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link DeferXWorker} L1 单元测试：覆盖全失败不空转、Redis 持续流量下独立 DB 兜底与关停有界等待。
 *
 * @author CodingOX
 * @since 2026-12-23
 */
class DeferXWorkerUnitTest {

    private static final String NOW_LITERAL = "2026-12-23T00:00:00.000000";
    private static final String PAST_LITERAL = "2020-01-01T00:00:00.000000";
    private static final String FUTURE_LITERAL = "2026-12-23T00:00:30.000000";

    @Test
    void shouldNotBusySpinWhenAllCandidatesFailToClaim() throws InterruptedException {
        UUID candidateId = UUID.randomUUID();
        AtomicInteger listDueCalls = new AtomicInteger();
        AtomicInteger lockCalls = new AtomicInteger();
        DataSource ds = newStubMySqlDataSource(
                () -> {
                    listDueCalls.incrementAndGet();
                    return List.of(candidateId);
                },
                () -> {
                    lockCalls.incrementAndGet();
                    throw new SQLException("simulated lock wait timeout");
                },
                () -> false
        );

        DeferXProperties props = newProperties(1, Duration.ofMillis(100), Duration.ofSeconds(1));
        DeferXWorker worker = new DeferXWorker(
                newResources(ds), new DeferXEventRegistry(), props, new DeferXEventCodec(), null);
        worker.start();
        try {
            new CountDownLatch(1).await(320, TimeUnit.MILLISECONDS);
        } finally {
            worker.stop();
        }

        assertThat(lockCalls.get())
                .as("领取失败不应 0ms 热空转，320ms / 100ms 扫描周期下调用次数应有界")
                .isBetween(1, 8);
        assertThat(listDueCalls.get()).isBetween(1, 8);
    }

    @Test
    void shouldRunIndependentDbFallbackEvenWhenRedisContinuouslyReturnsCandidates() throws InterruptedException {
        UUID redisCandidate = UUID.randomUUID();
        AtomicInteger dbDueCalls = new AtomicInteger();
        DataSource ds = newStubMySqlDataSource(
                () -> {
                    dbDueCalls.incrementAndGet();
                    return List.of();
                },
                () -> null,
                () -> false
        );
        DeferXRedisIndex alwaysDueRedis = new DeferXRedisIndex() {
            @Override
            public void enqueue(UUID taskId, long executeAtEpochMillis) {
            }

            @Override
            public List<UUID> popDue(long cutoffEpochMillis, int batch) {
                return List.of(redisCandidate);
            }
        };

        DeferXProperties props = newProperties(1, Duration.ofMillis(50), Duration.ofSeconds(1));
        DeferXWorker worker = new DeferXWorker(
                newResources(ds), new DeferXEventRegistry(), props, new DeferXEventCodec(), alwaysDueRedis);
        worker.start();
        try {
            long deadline = System.nanoTime() + Duration.ofSeconds(2).toNanos();
            while (System.nanoTime() < deadline && worker.dbFallbackScanCount() < 1) {
                new CountDownLatch(1).await(20, TimeUnit.MILLISECONDS);
            }
        } finally {
            worker.stop();
        }

        assertThat(worker.redisPopCount())
                .as("Redis 路径应持续弹出候选")
                .isGreaterThanOrEqualTo(1);
        assertThat(worker.dbFallbackScanCount())
                .as("持续 Redis 流量不得饿死独立 DB 兜底扫描")
                .isGreaterThanOrEqualTo(1);
        assertThat(dbDueCalls.get()).isGreaterThanOrEqualTo(1);
    }

    @Test
    void shouldWaitForInFlightExecutionWithinShutdownTimeoutOnStop() throws Exception {
        UUID taskId = UUID.randomUUID();
        AtomicBoolean claimedOnce = new AtomicBoolean(false);
        AtomicBoolean listenerCompleted = new AtomicBoolean(false);
        CountDownLatch listenerEntered = new CountDownLatch(1);
        DeferXEventCodec codec = new DeferXEventCodec();
        String payload = codec.encode(new TestEvent("ok"), null);

        DataSource ds = newStubMySqlDataSource(
                () -> claimedOnce.get() ? List.of() : List.of(taskId),
                () -> new StubTaskRow(taskId, "TEST_UNIT", payload,
                        claimedOnce.get() ? (short) 1 : (short) 0,
                        PAST_LITERAL, 0, 5, null, FUTURE_LITERAL),
                () -> {
                    claimedOnce.set(true);
                    return true;
                }
        );

        SlowListener listener = new SlowListener(listenerEntered, listenerCompleted);
        Method method = SlowListener.class.getMethod("onEvent", TestEvent.class);
        DeferXEventRegistry registry = new DeferXEventRegistry();
        registry.register(new DeferXEventMetadata(
                "TEST_UNIT", TestEvent.class, null, listener, "slowListener", method, false,
                5, Duration.ofSeconds(10), Duration.ofMinutes(1)));

        DeferXProperties props = newProperties(1, Duration.ofSeconds(1), Duration.ofSeconds(2));
        DeferXWorker worker = new DeferXWorker(newResources(ds), registry, props, codec, null);
        worker.start();

        assertThat(listenerEntered.await(3, TimeUnit.SECONDS))
                .as("等待测试监听进入")
                .isTrue();
        worker.stop();

        assertThat(listenerCompleted.get())
                .as("stop() 必须在 shutdownTimeout 内等待在途执行线程完成")
                .isTrue();
    }

    private static DeferXProperties newProperties(int concurrency, Duration scanInterval, Duration shutdownTimeout) {
        DeferXProperties props = new DeferXProperties();
        props.getWorker().setEnabled(true);
        props.getWorker().setConcurrency(concurrency);
        props.getWorker().setScanInterval(scanInterval);
        props.getWorker().setShutdownTimeout(shutdownTimeout);
        return props;
    }

    private static DeferXJdbcResources newResources(DataSource ds) {
        return new DeferXJdbcResources(
                "stubDs", ds, ds, "stubTm", new DataSourceTransactionManager(ds), DeferXDatabaseDialect.MYSQL);
    }

    @FunctionalInterface
    interface SqlSupplier<T> {
        T get() throws SQLException;
    }

    record StubTaskRow(
            UUID id,
            String eventType,
            String payload,
            short status,
            String executeAt,
            int attempts,
            int maxAttempts,
            UUID claimToken,
            String leaseUntil
    ) {
    }

    @DeferXType("TEST_UNIT")
    record TestEvent(String value) {
    }

    public static class SlowListener {
        private final CountDownLatch entered;
        private final AtomicBoolean completed;

        SlowListener(CountDownLatch entered, AtomicBoolean completed) {
            this.entered = entered;
            this.completed = completed;
        }

        @DeferXListener
        public void onEvent(TestEvent event) {
            entered.countDown();
            try {
                new CountDownLatch(1).await(200, TimeUnit.MILLISECONDS);
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
            }
            completed.set(true);
        }
    }

    private static DataSource newStubMySqlDataSource(
            SqlSupplier<List<UUID>> listDueSupplier,
            SqlSupplier<StubTaskRow> lockSupplier,
            SqlSupplier<Boolean> updateSuccessSupplier) {
        Connection conn = (Connection) Proxy.newProxyInstance(
                Connection.class.getClassLoader(),
                new Class<?>[]{Connection.class},
                (p, m, a) -> switch (m.getName()) {
                    case "createStatement" -> newStatementProxy();
                    case "prepareStatement" -> newPreparedStatementProxy(
                            String.valueOf(a[0]), listDueSupplier, lockSupplier, updateSuccessSupplier);
                    case "getAutoCommit" -> true;
                    case "isClosed" -> false;
                    case "close", "commit", "rollback", "setAutoCommit" -> null;
                    case "toString" -> "UnitStubConnection";
                    default -> defaultReturn(m.getReturnType());
                }
        );
        return (DataSource) Proxy.newProxyInstance(
                DataSource.class.getClassLoader(),
                new Class<?>[]{DataSource.class},
                (p, m, a) -> switch (m.getName()) {
                    case "getConnection" -> conn;
                    case "toString" -> "UnitStubDataSource";
                    case "hashCode" -> System.identityHashCode(p);
                    case "equals" -> p == a[0];
                    default -> defaultReturn(m.getReturnType());
                }
        );
    }

    private static Statement newStatementProxy() {
        return (Statement) Proxy.newProxyInstance(
                Statement.class.getClassLoader(),
                new Class<?>[]{Statement.class},
                (p, m, a) -> switch (m.getName()) {
                    case "executeQuery" -> {
                        String sql = String.valueOf(a[0]).toUpperCase(Locale.ROOT);
                        if (sql.contains("UTC_TIMESTAMP")) {
                            yield singleNowResultSet();
                        }
                        yield emptyResultSet();
                    }
                    case "close" -> null;
                    case "isClosed" -> false;
                    default -> defaultReturn(m.getReturnType());
                }
        );
    }

    private static PreparedStatement newPreparedStatementProxy(
            String sql,
            SqlSupplier<List<UUID>> listDueSupplier,
            SqlSupplier<StubTaskRow> lockSupplier,
            SqlSupplier<Boolean> updateSuccessSupplier) {
        String upper = sql.toUpperCase(Locale.ROOT);
        return (PreparedStatement) Proxy.newProxyInstance(
                PreparedStatement.class.getClassLoader(),
                new Class<?>[]{PreparedStatement.class},
                (p, m, a) -> switch (m.getName()) {
                    case "executeQuery" -> {
                        if (upper.contains("FOR UPDATE")) {
                            StubTaskRow row = lockSupplier.get();
                            yield row == null ? emptyResultSet() : lockedRowResultSet(row);
                        }
                        yield dueIdsResultSet(listDueSupplier.get());
                    }
                    case "executeUpdate" -> updateSuccessSupplier.get() ? 1 : 0;
                    case "close" -> null;
                    case "isClosed" -> false;
                    default -> defaultReturn(m.getReturnType());
                }
        );
    }

    private static ResultSet singleNowResultSet() {
        boolean[] moved = {false};
        return (ResultSet) Proxy.newProxyInstance(
                ResultSet.class.getClassLoader(),
                new Class<?>[]{ResultSet.class},
                (p, m, a) -> switch (m.getName()) {
                    case "next" -> !moved[0] && (moved[0] = true);
                    case "getString" -> NOW_LITERAL;
                    case "close" -> null;
                    default -> defaultReturn(m.getReturnType());
                }
        );
    }

    private static ResultSet dueIdsResultSet(List<UUID> ids) {
        int[] index = {-1};
        return (ResultSet) Proxy.newProxyInstance(
                ResultSet.class.getClassLoader(),
                new Class<?>[]{ResultSet.class},
                (p, m, a) -> switch (m.getName()) {
                    case "next" -> ++index[0] < ids.size();
                    case "getBytes" -> uuidToBytes(ids.get(index[0]));
                    case "close" -> null;
                    default -> defaultReturn(m.getReturnType());
                }
        );
    }

    private static ResultSet lockedRowResultSet(StubTaskRow row) {
        boolean[] moved = {false};
        return (ResultSet) Proxy.newProxyInstance(
                ResultSet.class.getClassLoader(),
                new Class<?>[]{ResultSet.class},
                (p, m, a) -> switch (m.getName()) {
                    case "next" -> !moved[0] && (moved[0] = true);
                    case "getBytes" -> {
                        String col = String.valueOf(a[0]);
                        yield switch (col) {
                            case "id" -> uuidToBytes(row.id());
                            case "event_type" -> row.eventType().getBytes(StandardCharsets.UTF_8);
                            case "claim_token" -> row.claimToken() == null ? null : uuidToBytes(row.claimToken());
                            default -> null;
                        };
                    }
                    case "getString" -> {
                        String col = String.valueOf(a[0]);
                        yield switch (col) {
                            case "payload" -> row.payload();
                            case "execute_at" -> row.executeAt();
                            case "lease_until" -> row.leaseUntil();
                            default -> null;
                        };
                    }
                    case "getShort" -> row.status();
                    case "getInt" -> "attempts".equals(String.valueOf(a[0])) ? row.attempts() : row.maxAttempts();
                    case "close" -> null;
                    default -> defaultReturn(m.getReturnType());
                }
        );
    }

    private static ResultSet emptyResultSet() {
        return (ResultSet) Proxy.newProxyInstance(
                ResultSet.class.getClassLoader(),
                new Class<?>[]{ResultSet.class},
                (p, m, a) -> switch (m.getName()) {
                    case "next", "isClosed" -> false;
                    case "close" -> null;
                    default -> defaultReturn(m.getReturnType());
                }
        );
    }

    private static byte[] uuidToBytes(UUID uuid) {
        ByteBuffer buf = ByteBuffer.allocate(16);
        buf.putLong(uuid.getMostSignificantBits());
        buf.putLong(uuid.getLeastSignificantBits());
        return buf.array();
    }

    private static Object defaultReturn(Class<?> type) {
        if (!type.isPrimitive()) {
            return null;
        }
        if (type == boolean.class) return false;
        if (type == int.class) return 0;
        if (type == long.class) return 0L;
        if (type == short.class) return (short) 0;
        if (type == byte.class) return (byte) 0;
        if (type == double.class) return 0.0d;
        if (type == float.class) return 0.0f;
        if (type == char.class) return '\0';
        return null;
    }
}
