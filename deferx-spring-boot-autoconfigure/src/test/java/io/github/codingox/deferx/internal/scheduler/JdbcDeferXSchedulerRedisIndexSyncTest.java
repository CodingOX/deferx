package io.github.codingox.deferx.internal.scheduler;

import io.github.codingox.deferx.CancelResult;
import io.github.codingox.deferx.RescheduleResult;
import io.github.codingox.deferx.ScheduleResult;
import io.github.codingox.deferx.internal.event.DeferXEventCodec;
import io.github.codingox.deferx.internal.event.DeferXEventMetadata;
import io.github.codingox.deferx.internal.event.DeferXEventRegistry;
import io.github.codingox.deferx.internal.jdbc.DeferXDatabaseDialect;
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
import java.sql.SQLTransientConnectionException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link JdbcDeferXScheduler} 与 {@link SchedulerRedisIndexMaintainer} / 真实 Spring
 * {@link DataSourceTransactionManager} 衔接验证：
 *
 * <p>纯内存的合并、回滚、500ms 预算溢出与乱序双检由 {@link SchedulerRedisIndexMaintainerUnitTest}
 * 直接覆盖；本测试仅守卫调度器与事务管理器、单连接池防自死锁及维护器关闭委派的真实衔接边界。</p>
 *
 * @author CodingOX
 * @since 2026-12-24
 */
class JdbcDeferXSchedulerRedisIndexSyncTest {

    private static final DateTimeFormatter MYSQL_READ =
            DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSSSSS");
    private static final String DB_NOW_LITERAL = "2026-12-24T09:00:00.000000";

    @Test
    void shouldDelegateCorrectLifecycleCallsToIndexMaintainerAcrossSelfAndOuterTx() {
        UUID taskId = UUID.fromString("01900000-0000-7000-8000-0000000000aa");
        Instant initialAt = Instant.parse("2026-12-24T10:00:00Z");
        Instant laterAt = Instant.parse("2026-12-24T11:00:00Z");

        InMemoryTask task = new InMemoryTask(taskId, initialAt);
        AtomicInteger lockCalls = new AtomicInteger();
        DataSource ds = singleConnectionMySqlDataSource(task, 0, lockCalls);
        DataSourceTransactionManager tm = new DataSourceTransactionManager(ds);
        DeferXJdbcResources resources = new DeferXJdbcResources(
                "seamDs", ds, ds, "seamTm", tm, DeferXDatabaseDialect.MYSQL);

        List<String> events = new ArrayList<>();
        AtomicBoolean closed = new AtomicBoolean(false);
        SchedulerRedisIndexMaintainer spyMaintainer = new SchedulerRedisIndexMaintainer() {
            @Override
            public void registerScheduledInOuterTx(UUID id, Instant executeAt) {
                events.add("outer-schedule:" + id + ":" + executeAt.toEpochMilli());
            }

            @Override
            public void registerMutationInOuterTx(UUID id) {
                events.add("outer-mutation:" + id);
            }

            @Override
            public void enqueueAfterSelfCommit(UUID id, Instant executeAt) {
                events.add("self-enqueue:" + id + ":" + executeAt.toEpochMilli());
            }

            @Override
            public void reconcileAfterSelfCommit(UUID id) {
                events.add("self-reconcile:" + id);
            }

            @Override
            public void close() {
                closed.set(true);
            }
        };

        JdbcDeferXScheduler scheduler = JdbcDeferXScheduler.withIndexMaintainer(
                resources, simpleEventRegistry(), new DeferXEventCodec(),
                new DeferXTaskRepository(resources), spyMaintainer);

        // 1. 自开事务：schedule 不加 FOR UPDATE 且触发 self-enqueue；reschedule/cancel 触发 self-reconcile
        ScheduleResult.Created selfCreated = (ScheduleResult.Created)
                scheduler.schedule(new SimpleSyncEvent("self"), initialAt);
        task.id = selfCreated.taskId();
        assertThat(lockCalls.get()).isZero();
        assertThat(scheduler.reschedule(selfCreated.taskId(), laterAt)).isEqualTo(RescheduleResult.RESCHEDULED);
        assertThat(scheduler.cancel(selfCreated.taskId())).isEqualTo(CancelResult.CANCELLED);
        assertThat(events).containsExactly(
                "self-enqueue:" + selfCreated.taskId() + ":" + initialAt.toEpochMilli(),
                "self-reconcile:" + selfCreated.taskId(),
                "self-reconcile:" + selfCreated.taskId());

        // 2. 外层事务：仅登记 outer-*，不走 self-* 通道
        events.clear();
        task.status = 0;
        task.executeAt = initialAt;
        TransactionTemplate tx = new TransactionTemplate(tm);
        UUID outerId = tx.execute(status -> {
            ScheduleResult.Created created = (ScheduleResult.Created)
                    scheduler.schedule(new SimpleSyncEvent("outer"), initialAt);
            task.id = created.taskId();
            assertThat(scheduler.reschedule(created.taskId(), laterAt)).isEqualTo(RescheduleResult.RESCHEDULED);
            assertThat(scheduler.cancel(created.taskId())).isEqualTo(CancelResult.CANCELLED);
            return created.taskId();
        });
        assertThat(events).containsExactly(
                "outer-schedule:" + outerId + ":" + initialAt.toEpochMilli(),
                "outer-mutation:" + outerId,
                "outer-mutation:" + outerId);

        scheduler.destroy();
        assertThat(closed.get()).isTrue();
    }

    @Test
    void shouldNotSelfDeadlockSingleConnectionPoolWithRealDataSourceTransactionManager() throws Exception {
        UUID taskId = UUID.fromString("01900000-0000-7000-8000-0000000000ee");
        Instant initialAt = Instant.parse("2026-12-24T10:00:00Z");
        Instant laterAt = Instant.parse("2026-12-24T11:00:00Z");
        InMemoryTask task = new InMemoryTask(taskId, initialAt);
        DataSource singleConnDs = singleConnectionMySqlDataSource(task, 0, new AtomicInteger());
        DataSourceTransactionManager tm = new DataSourceTransactionManager(singleConnDs);
        DeferXJdbcResources resources = new DeferXJdbcResources(
                "singleDs", singleConnDs, singleConnDs, "singleTm", tm, DeferXDatabaseDialect.MYSQL);
        RecordingRedisIndex redisIndex = new RecordingRedisIndex();
        DeferXEventRegistry registry = simpleEventRegistry();

        JdbcDeferXScheduler scheduler = new JdbcDeferXScheduler(resources, registry, new DeferXEventCodec(), redisIndex);
        try {
            ScheduleResult.Created created = (ScheduleResult.Created)
                    scheduler.schedule(new SimpleSyncEvent("pool-1"), initialAt);
            task.id = created.taskId();
            assertThat(redisIndex.score(created.taskId())).isEqualTo(initialAt.toEpochMilli());

            assertThat(scheduler.reschedule(created.taskId(), laterAt)).isEqualTo(RescheduleResult.RESCHEDULED);
            assertThat(redisIndex.score(created.taskId())).isEqualTo(laterAt.toEpochMilli());

            assertThat(scheduler.cancel(created.taskId())).isEqualTo(CancelResult.CANCELLED);
            assertThat(redisIndex.score(created.taskId())).isNull();
        } finally {
            scheduler.destroy();
        }

        // 外层事务场景：允许模拟连接池等待归还（2s），验证异步对账绝不自死锁且最终一致
        InMemoryTask outerTask = new InMemoryTask(taskId, initialAt);
        DataSource waitableSingleDs = singleConnectionMySqlDataSource(outerTask, 2_000, new AtomicInteger());
        DataSourceTransactionManager outerTm = new DataSourceTransactionManager(waitableSingleDs);
        DeferXJdbcResources outerResources = new DeferXJdbcResources(
                "outerDs", waitableSingleDs, waitableSingleDs, "outerTm", outerTm, DeferXDatabaseDialect.MYSQL);
        RecordingRedisIndex outerRedis = new RecordingRedisIndex();
        JdbcDeferXScheduler outerScheduler = new JdbcDeferXScheduler(
                outerResources, registry, new DeferXEventCodec(), outerRedis);
        try {
            TransactionTemplate tx = new TransactionTemplate(outerTm);
            UUID createdId = tx.execute(status -> {
                ScheduleResult.Created c = (ScheduleResult.Created)
                        outerScheduler.schedule(new SimpleSyncEvent("outer-tx"), initialAt);
                outerTask.id = c.taskId();
                assertThat(outerScheduler.reschedule(c.taskId(), laterAt)).isEqualTo(RescheduleResult.RESCHEDULED);
                assertThat(outerScheduler.cancel(c.taskId())).isEqualTo(CancelResult.CANCELLED);
                return c.taskId();
            });
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
            while (outerRedis.removeCalls.get() == 0 && System.nanoTime() < deadline) {
                Thread.sleep(10L);
            }
            assertThat(outerRedis.enqueueCalls.get()).isZero();
            assertThat(outerRedis.removeCalls.get()).isEqualTo(1);
            assertThat(outerRedis.score(createdId)).isNull();
        } finally {
            outerScheduler.destroy();
        }
    }

    /**
     * 模拟最大连接数为 1 的连接池：外层连接尚未归还时再次借用立刻抛超时异常，用于验证无自死锁。
     */
    private static DataSource singleConnectionMySqlDataSource(
            InMemoryTask task, long waitMillis, AtomicInteger lockCalls) {
        Semaphore pool = new Semaphore(1);
        return (DataSource) Proxy.newProxyInstance(
                DataSource.class.getClassLoader(),
                new Class<?>[]{DataSource.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "getConnection" -> {
                        boolean acquired = waitMillis > 0
                                ? pool.tryAcquire(waitMillis, TimeUnit.MILLISECONDS)
                                : pool.tryAcquire();
                        if (!acquired) {
                            throw new SQLTransientConnectionException(
                                    "SingleConnectionPool exhausted - self-deadlock detected");
                        }
                        yield newStubConnection(task, lockCalls, pool::release);
                    }
                    case "toString" -> "SingleConnectionPoolDataSource";
                    case "hashCode" -> System.identityHashCode(proxy);
                    case "equals" -> proxy == args[0];
                    default -> defaultReturn(method.getReturnType());
                });
    }

    private static Connection newStubConnection(InMemoryTask task, AtomicInteger lockCalls, Runnable onClose) {
        boolean[] closed = {false};
        boolean[] autoCommit = {true};
        return (Connection) Proxy.newProxyInstance(
                Connection.class.getClassLoader(),
                new Class<?>[]{Connection.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "createStatement" -> nowStatement();
                    case "prepareStatement" -> preparedStatement(String.valueOf(args[0]), task, lockCalls);
                    case "getAutoCommit" -> autoCommit[0];
                    case "setAutoCommit" -> {
                        autoCommit[0] = (Boolean) args[0];
                        yield null;
                    }
                    case "isClosed" -> closed[0];
                    case "close" -> {
                        if (!closed[0]) {
                            closed[0] = true;
                            onClose.run();
                        }
                        yield null;
                    }
                    case "commit", "rollback" -> null;
                    default -> defaultReturn(method.getReturnType());
                });
    }

    private static Statement nowStatement() {
        return (Statement) Proxy.newProxyInstance(
                Statement.class.getClassLoader(),
                new Class<?>[]{Statement.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "executeQuery" -> singleStringResultSet(DB_NOW_LITERAL);
                    case "close" -> null;
                    case "isClosed" -> false;
                    default -> defaultReturn(method.getReturnType());
                });
    }

    private static PreparedStatement preparedStatement(String sql, InMemoryTask task, AtomicInteger lockCalls) {
        String upper = sql.toUpperCase(Locale.ROOT);
        boolean insert = upper.startsWith("INSERT ");
        boolean lock = upper.contains("FOR UPDATE");
        boolean readMutationRow = upper.startsWith("SELECT ") && upper.contains("SCHEDULED_AT");
        boolean cancel = upper.contains("STATUS` = 3") || upper.contains("STATUS = 3");
        boolean reschedule = upper.contains("EXECUTE_AT");
        return (PreparedStatement) Proxy.newProxyInstance(
                PreparedStatement.class.getClassLoader(),
                new Class<?>[]{PreparedStatement.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "executeQuery" -> {
                        if (lock) {
                            lockCalls.incrementAndGet();
                            yield mutationRowResultSet(task);
                        }
                        if (readMutationRow) {
                            yield mutationRowResultSet(task);
                        }
                        yield emptyResultSet();
                    }
                    case "executeUpdate" -> {
                        if (insert) {
                            yield 1;
                        }
                        if (cancel) {
                            yield task.cancel();
                        }
                        if (reschedule) {
                            yield task.reschedule(Instant.parse("2026-12-24T11:00:00Z"));
                        }
                        yield 0;
                    }
                    case "close" -> null;
                    case "isClosed" -> false;
                    default -> defaultReturn(method.getReturnType());
                });
    }

    private static ResultSet mutationRowResultSet(InMemoryTask task) {
        boolean[] moved = {false};
        return (ResultSet) Proxy.newProxyInstance(
                ResultSet.class.getClassLoader(),
                new Class<?>[]{ResultSet.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "next" -> !moved[0] && (moved[0] = true);
                    case "getBytes" -> uuidToBytes(task.id);
                    case "getShort" -> task.status;
                    case "getInt" -> task.attempts;
                    case "getString" -> {
                        String column = String.valueOf(args[0]);
                        Instant value = "scheduled_at".equals(column) ? task.scheduledAt : task.executeAt;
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

    private static Object defaultReturn(Class<?> type) {
        if (!type.isPrimitive()) {
            return null;
        }
        if (type == boolean.class) {
            return false;
        }
        if (type == int.class) {
            return 0;
        }
        if (type == long.class) {
            return 0L;
        }
        if (type == short.class) {
            return (short) 0;
        }
        if (type == byte.class) {
            return (byte) 0;
        }
        if (type == double.class) {
            return 0.0d;
        }
        if (type == float.class) {
            return 0.0f;
        }
        if (type == char.class) {
            return '\0';
        }
        return null;
    }

    private static final class RecordingRedisIndex implements DeferXRedisIndex {

        private final ConcurrentHashMap<UUID, Long> members = new ConcurrentHashMap<>();
        private final AtomicInteger enqueueCalls = new AtomicInteger();
        private final AtomicInteger removeCalls = new AtomicInteger();

        @Override
        public void enqueue(UUID taskId, long executeAtEpochMillis) {
            enqueueCalls.incrementAndGet();
            members.put(taskId, executeAtEpochMillis);
        }

        @Override
        public List<UUID> popDue(long cutoffEpochMillis, int batch) {
            return List.of();
        }

        @Override
        public void remove(UUID taskId) {
            removeCalls.incrementAndGet();
            members.remove(taskId);
        }

        private Long score(UUID taskId) {
            return members.get(taskId);
        }
    }

    private static final class InMemoryTask {
        private volatile UUID id;
        private final int attempts = 0;
        private volatile short status = 0;
        private volatile Instant scheduledAt;
        private volatile Instant executeAt;

        private InMemoryTask(UUID id, Instant at) {
            this.id = id;
            this.scheduledAt = at;
            this.executeAt = at;
        }

        private int reschedule(Instant at) {
            if (status != 0) {
                return 0;
            }
            scheduledAt = at;
            executeAt = at;
            return 1;
        }

        private int cancel() {
            if (status != 0) {
                return 0;
            }
            status = 3;
            return 1;
        }
    }

    private static DeferXEventRegistry simpleEventRegistry() {
        DeferXEventRegistry registry = new DeferXEventRegistry();
        registry.register(DeferXEventMetadata.bind(
                "SIMPLE_SYNC_EVENT",
                SimpleSyncEvent.class,
                null,
                "simpleSyncListener",
                null,
                false,
                3,
                Duration.ofSeconds(1),
                Duration.ofSeconds(10)));
        return registry;
    }

    private record SimpleSyncEvent(String tag) {
    }
}
