package io.github.codingox.deferx.internal.scheduler;

import io.github.codingox.deferx.CancelResult;
import io.github.codingox.deferx.RescheduleResult;
import io.github.codingox.deferx.ScheduleResult;
import io.github.codingox.deferx.internal.event.DeferXEventCodec;
import io.github.codingox.deferx.internal.event.DeferXEventMetadata;
import io.github.codingox.deferx.internal.event.DeferXEventRegistry;
import io.github.codingox.deferx.internal.jdbc.DeferXDatabaseDialect;
import io.github.codingox.deferx.internal.jdbc.DeferXDbTimeouts;
import io.github.codingox.deferx.internal.jdbc.DeferXJdbcResources;
import io.github.codingox.deferx.internal.jdbc.DeferXTaskRepository;
import io.github.codingox.deferx.internal.redis.DeferXRedisIndex;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import javax.sql.DataSource;
import java.lang.reflect.Proxy;
import java.nio.ByteBuffer;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.Locale;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 针对 P1-2（公开调度路径继承外层事务超时与自开有限预算）和
 * P1-4（批量提交后 Redis 整笔总预算溢出转异步 + 非锁定双检对账）的 L1 单元测试。
 *
 * @author CodingOX
 * @since 2026-12-28
 */
class JdbcDeferXSchedulerHardeningUnitTest {

    private static final DateTimeFormatter MYSQL_READ =
            DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSSSSS");
    private static final String DB_NOW_LITERAL = "2026-12-28T09:00:00.000000";

    @Test
    void shouldPropagateTighterOuterTxTimeoutAndApplyFiniteBudgetForSelfOpenedTx() {
        UUID taskId = UUID.fromString("01900000-0000-7000-8000-000000000101");
        Instant initialAt = Instant.parse("2026-12-28T10:00:00Z");
        Instant laterAt = Instant.parse("2026-12-28T11:00:00Z");

        StubState state = new StubState(taskId, initialAt);
        List<Integer> capturedTimeouts = new CopyOnWriteArrayList<>();
        DataSource ds = stubMySqlDataSource(state, capturedTimeouts, new AtomicInteger());
        DataSourceTransactionManager tm = new DataSourceTransactionManager(ds);
        DeferXJdbcResources resources = new DeferXJdbcResources(
                "budgetDs", ds, ds, "budgetTm", tm, DeferXDatabaseDialect.MYSQL);
        JdbcDeferXScheduler scheduler = new JdbcDeferXScheduler(
                resources, simpleRegistry(), new DeferXEventCodec(), new DeferXTaskRepository(resources), null);

        // 1. 自开事务：所有写/读 Statement 均必须获得有限超时预算（默认 txTimeout=15s，delay 预采样 sqlTimeout=10s）
        ScheduleResult created = scheduler.schedule(new BudgetEvent("self-tx"), Duration.ofMinutes(5));
        assertThat(created).isInstanceOf(ScheduleResult.Created.class);
        assertThat(capturedTimeouts)
                .as("无外层事务时自开事务和预采样必须施加有限 JDBC queryTimeout")
                .isNotEmpty()
                .allSatisfy(sec -> assertThat(sec).isGreaterThan(0).isLessThanOrEqualTo(
                        DeferXDbTimeouts.defaults().txTimeoutSeconds()));

        capturedTimeouts.clear();
        assertThat(scheduler.reschedule(taskId, laterAt)).isEqualTo(RescheduleResult.RESCHEDULED);
        assertThat(scheduler.find(taskId)).isPresent();
        assertThat(scheduler.cancel(taskId)).isEqualTo(CancelResult.CANCELLED);
        assertThat(capturedTimeouts)
                .as("自开事务的 reschedule/find/cancel 均必须施加有限 queryTimeout")
                .isNotEmpty()
                .allSatisfy(sec -> assertThat(sec).isGreaterThan(0).isLessThanOrEqualTo(
                        DeferXDbTimeouts.defaults().txTimeoutSeconds()));

        // 2. 外层事务配置更紧的 3s 超时：必须继承 <= 3s，绝不放宽为 15s
        state.status = 0;
        capturedTimeouts.clear();
        TransactionTemplate outerTightTx = new TransactionTemplate(tm);
        outerTightTx.setTimeout(3);
        outerTightTx.executeWithoutResult(status -> {
            scheduler.schedule(new BudgetEvent("outer-tight"), initialAt);
            scheduler.reschedule(taskId, laterAt);
            scheduler.cancel(taskId);
        });
        assertThat(capturedTimeouts)
                .as("外层业务事务设置更紧超时时，原生 Statement 必须继承剩余预算（<= 3s）")
                .isNotEmpty()
                .allSatisfy(sec -> assertThat(sec).isGreaterThan(0).isLessThanOrEqualTo(3));
    }

    @Test
    void shouldCapBatchAfterCommitSyncWaitAndOverflowRemainingToAsyncExecutor() {
        UUID taskId = UUID.fromString("01900000-0000-7000-8000-000000000102");
        Instant scheduledAt = Instant.parse("2026-12-28T10:00:00Z");

        StubState state = new StubState(taskId, scheduledAt);
        DataSource ds = stubMySqlDataSource(state, new CopyOnWriteArrayList<>(), new AtomicInteger());
        DataSourceTransactionManager tm = new DataSourceTransactionManager(ds);
        DeferXJdbcResources resources = new DeferXJdbcResources(
                "overflowDs", ds, ds, "overflowTm", tm, DeferXDatabaseDialect.MYSQL);

        AtomicInteger syncCalls = new AtomicInteger();
        List<Runnable> asyncQueued = new CopyOnWriteArrayList<>();
        Executor recordingAsync = asyncQueued::add;

        DeferXRedisIndex slowRedis = new DeferXRedisIndex() {
            @Override
            public void enqueue(UUID id, long executeAtEpochMillis) {
                syncCalls.incrementAndGet();
                try {
                    Thread.sleep(35L);
                } catch (InterruptedException ex) {
                    Thread.currentThread().interrupt();
                }
            }

            @Override
            public List<UUID> popDue(long cutoffEpochMillis, int batch) {
                return List.of();
            }

            @Override
            public void remove(UUID id) {
            }
        };

        // 整笔提交后同步预算设为 50ms，批量创建 6 个任务，每个耗时 35ms：最多同步执行 2 条，其余必须溢出至异步队列
        JdbcDeferXScheduler scheduler = new JdbcDeferXScheduler(
                resources, simpleRegistry(), new DeferXEventCodec(), new DeferXTaskRepository(resources),
                slowRedis, recordingAsync, 50L);

        TransactionTemplate tx = new TransactionTemplate(tm);
        tx.executeWithoutResult(status -> {
            for (int i = 0; i < 6; i++) {
                scheduler.schedule(new BudgetEvent("batch-" + i), scheduledAt);
            }
        });

        assertThat(syncCalls.get())
                .as("单笔事务批量提交遇慢 Redis 必须在总预算内停止同步等待")
                .isGreaterThanOrEqualTo(1)
                .isLessThan(6);
        assertThat(syncCalls.get() + asyncQueued.size())
                .as("超出总预算的剩余任务必须全部转入异步通道")
                .isEqualTo(6);
        assertThat(asyncQueued).isNotEmpty();
    }

    @Test
    void shouldReconcileRedisWithoutHoldingRowLockAndCorrectConcurrentCancelViaDoubleCheck() throws Exception {
        UUID taskId = UUID.fromString("01900000-0000-7000-8000-000000000103");
        Instant initialAt = Instant.parse("2026-12-28T10:00:00Z");
        Instant laterAt = Instant.parse("2026-12-28T11:00:00Z");

        StubState state = new StubState(taskId, initialAt);
        AtomicInteger forUpdateCount = new AtomicInteger();
        DataSource ds = stubMySqlDataSource(state, new CopyOnWriteArrayList<>(), forUpdateCount);
        DataSourceTransactionManager tm = new DataSourceTransactionManager(ds);
        DeferXJdbcResources resources = new DeferXJdbcResources(
                "reconcileDs", ds, ds, "reconcileTm", tm, DeferXDatabaseDialect.MYSQL);

        AtomicBoolean cancelledDuringEnqueue = new AtomicBoolean(false);
        AtomicInteger enqueueCount = new AtomicInteger();
        AtomicInteger removeCount = new AtomicInteger();
        CountDownLatch removeDone = new CountDownLatch(1);
        DeferXRedisIndex concurrentRedis = new DeferXRedisIndex() {
            @Override
            public void enqueue(UUID id, long executeAtEpochMillis) {
                enqueueCount.incrementAndGet();
                // 模拟在无锁调用 Redis enqueue 期间，另一并发事务完成了 DB cancel
                if (cancelledDuringEnqueue.compareAndSet(false, true)) {
                    state.status = 3;
                }
            }

            @Override
            public List<UUID> popDue(long cutoffEpochMillis, int batch) {
                return List.of();
            }

            @Override
            public void remove(UUID id) {
                removeCount.incrementAndGet();
                removeDone.countDown();
            }
        };

        JdbcDeferXScheduler scheduler = new JdbcDeferXScheduler(
                resources, simpleRegistry(), new DeferXEventCodec(), new DeferXTaskRepository(resources),
                concurrentRedis, Runnable::run);

        RescheduleResult res = scheduler.reschedule(taskId, laterAt);
        assertThat(res).isEqualTo(RescheduleResult.RESCHEDULED);
        // reschedule 业务事务自身有 1 次 FOR UPDATE；对账阶段不得再执行 FOR UPDATE
        assertThat(forUpdateCount.get())
                .as("Redis 对账不得在持有 DB FOR UPDATE 行锁期间等待 Redis IO")
                .isEqualTo(1);
        assertThat(enqueueCount.get()).isEqualTo(1);
        assertThat(removeDone.await(2, TimeUnit.SECONDS)).isTrue();
        assertThat(removeCount.get())
                .as("enqueue 期间任务被并发取消时，非锁定复核必须补发 remove 清除脏索引")
                .isEqualTo(1);
    }

    private static DataSource stubMySqlDataSource(
            StubState state, List<Integer> capturedTimeouts, AtomicInteger forUpdateCount) {
        return (DataSource) Proxy.newProxyInstance(
                DataSource.class.getClassLoader(),
                new Class<?>[]{DataSource.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "getConnection" -> newConnection(state, capturedTimeouts, forUpdateCount);
                    case "toString" -> "SchedulerHardeningStubDs";
                    case "hashCode" -> System.identityHashCode(proxy);
                    case "equals" -> proxy == args[0];
                    default -> defaultReturn(method.getReturnType());
                });
    }

    private static Connection newConnection(
            StubState state, List<Integer> capturedTimeouts, AtomicInteger forUpdateCount) {
        boolean[] autoCommit = {true};
        boolean[] closed = {false};
        return (Connection) Proxy.newProxyInstance(
                Connection.class.getClassLoader(),
                new Class<?>[]{Connection.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "createStatement" -> nowStatement(capturedTimeouts);
                    case "prepareStatement" -> preparedStatement(
                            String.valueOf(args[0]), state, capturedTimeouts, forUpdateCount);
                    case "getAutoCommit" -> autoCommit[0];
                    case "setAutoCommit" -> {
                        autoCommit[0] = (Boolean) args[0];
                        yield null;
                    }
                    case "isClosed" -> closed[0];
                    case "close" -> {
                        closed[0] = true;
                        yield null;
                    }
                    case "commit", "rollback" -> null;
                    default -> defaultReturn(method.getReturnType());
                });
    }

    private static Statement nowStatement(List<Integer> capturedTimeouts) {
        return (Statement) Proxy.newProxyInstance(
                Statement.class.getClassLoader(),
                new Class<?>[]{Statement.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "setQueryTimeout" -> {
                        capturedTimeouts.add((Integer) args[0]);
                        yield null;
                    }
                    case "executeQuery" -> singleStringResultSet(DB_NOW_LITERAL);
                    case "close" -> null;
                    case "isClosed" -> false;
                    default -> defaultReturn(method.getReturnType());
                });
    }

    private static PreparedStatement preparedStatement(
            String sql, StubState state, List<Integer> capturedTimeouts, AtomicInteger forUpdateCount) {
        String upper = sql.toUpperCase(Locale.ROOT);
        boolean insert = upper.startsWith("INSERT ");
        boolean forUpdate = upper.contains("FOR UPDATE");
        boolean selectActive = upper.contains("`STATUS` IN (0, 1)");
        boolean selectMutation = upper.startsWith("SELECT ") && upper.contains("SCHEDULED_AT");
        boolean cancel = upper.contains("`STATUS` = 3");
        boolean reschedule = upper.contains("EXECUTE_AT =");
        return (PreparedStatement) Proxy.newProxyInstance(
                PreparedStatement.class.getClassLoader(),
                new Class<?>[]{PreparedStatement.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "setQueryTimeout" -> {
                        capturedTimeouts.add((Integer) args[0]);
                        yield null;
                    }
                    case "executeQuery" -> {
                        if (forUpdate) {
                            forUpdateCount.incrementAndGet();
                            yield rowResultSet(state);
                        }
                        if (selectActive || selectMutation) {
                            yield rowResultSet(state);
                        }
                        yield emptyResultSet();
                    }
                    case "executeUpdate" -> {
                        if (insert) {
                            yield 1;
                        }
                        if (cancel) {
                            if (state.status == 0) {
                                state.status = 3;
                                yield 1;
                            }
                            yield 0;
                        }
                        if (reschedule) {
                            if (state.status == 0) {
                                state.executeAt = Instant.parse("2026-12-28T11:00:00Z");
                                yield 1;
                            }
                            yield 0;
                        }
                        yield 0;
                    }
                    case "close" -> null;
                    case "isClosed" -> false;
                    default -> defaultReturn(method.getReturnType());
                });
    }

    private static ResultSet rowResultSet(StubState state) {
        boolean[] moved = {false};
        return (ResultSet) Proxy.newProxyInstance(
                ResultSet.class.getClassLoader(),
                new Class<?>[]{ResultSet.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "next" -> !moved[0] && (moved[0] = true);
                    case "getBytes" -> uuidToBytes(state.id);
                    case "getShort" -> state.status;
                    case "getInt" -> "max_attempts".equals(args[0]) ? 3 : 0;
                    case "getString" -> {
                        String col = String.valueOf(args[0]);
                        if ("remark".equals(col)) {
                            yield null;
                        }
                        Instant value = "scheduled_at".equals(col) ? state.scheduledAt : state.executeAt;
                        yield MYSQL_READ.format(LocalDateTime.ofInstant(value, ZoneOffset.UTC));
                    }
                    case "close" -> null;
                    default -> defaultReturn(method.getReturnType());
                });
    }

    private static ResultSet singleStringResultSet(String value) {
        boolean[] moved = {false};
        return (ResultSet) Proxy.newProxyInstance(
                ResultSet.class.getClassLoader(),
                new Class<?>[]{ResultSet.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "next" -> !moved[0] && (moved[0] = true);
                    case "getString" -> value;
                    case "close" -> null;
                    default -> defaultReturn(method.getReturnType());
                });
    }

    private static ResultSet emptyResultSet() {
        return (ResultSet) Proxy.newProxyInstance(
                ResultSet.class.getClassLoader(),
                new Class<?>[]{ResultSet.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "next", "isClosed" -> false;
                    case "close" -> null;
                    default -> defaultReturn(method.getReturnType());
                });
    }

    private static byte[] uuidToBytes(UUID uuid) {
        ByteBuffer buf = ByteBuffer.allocate(16);
        buf.putLong(uuid.getMostSignificantBits());
        buf.putLong(uuid.getLeastSignificantBits());
        return buf.array();
    }

    private static DeferXEventRegistry simpleRegistry() {
        DeferXEventRegistry registry = new DeferXEventRegistry();
        registry.register(new DeferXEventMetadata(
                "BUDGET_EVENT",
                BudgetEvent.class,
                null,
                null,
                "budgetListener",
                null,
                false,
                3,
                Duration.ofSeconds(1),
                Duration.ofSeconds(10)));
        return registry;
    }

    private static Object defaultReturn(Class<?> type) {
        if (!type.isPrimitive()) return null;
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

    private record BudgetEvent(String tag) {
    }

    private static final class StubState {
        final UUID id;
        volatile short status = 0;
        volatile Instant scheduledAt;
        volatile Instant executeAt;

        StubState(UUID id, Instant at) {
            this.id = id;
            this.scheduledAt = at;
            this.executeAt = at;
        }
    }
}
