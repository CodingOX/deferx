package io.github.codingox.deferx.internal.scheduler;

import io.github.codingox.deferx.CancelResult;
import io.github.codingox.deferx.RescheduleResult;
import io.github.codingox.deferx.internal.event.DeferXEventCodec;
import io.github.codingox.deferx.internal.event.DeferXEventMetadata;
import io.github.codingox.deferx.internal.event.DeferXEventRegistry;
import io.github.codingox.deferx.internal.jdbc.DeferXDatabaseDialect;
import io.github.codingox.deferx.internal.jdbc.DeferXJdbcResources;
import io.github.codingox.deferx.internal.jdbc.DeferXTaskRepository;
import io.github.codingox.deferx.internal.redis.DeferXRedisIndex;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.TransactionStatus;
import org.springframework.transaction.support.SimpleTransactionStatus;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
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
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Redis 成功路径索引同步：提交后回调乱序不得把已取消任务重新写入 ZSET。
 *
 * @author CodingOX
 * @since 2026-12-24
 */
class JdbcDeferXSchedulerRedisIndexSyncTest {

    private static final DateTimeFormatter MYSQL_READ =
            DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSSSSS");
    private static final String DB_NOW_LITERAL = "2026-12-24T09:00:00.000000";

    @Test
    void shouldNotReAddCancelledTaskWhenRescheduleAfterCommitRunsAfterCancel() {
        UUID taskId = UUID.fromString("01900000-0000-7000-8000-0000000000aa");
        Instant originalAt = Instant.parse("2026-12-24T10:00:00Z");
        Instant rescheduledAt = Instant.parse("2026-12-24T11:00:00Z");

        InMemoryTask task = new InMemoryTask(taskId, originalAt);
        DataSource dataSource = stubMySqlDataSource(task);
        HoldAfterCommitTransactionManager transactionManager = new HoldAfterCommitTransactionManager();
        DeferXJdbcResources resources = new DeferXJdbcResources(
                "stubDs",
                dataSource,
                dataSource,
                "stubTm",
                transactionManager,
                DeferXDatabaseDialect.MYSQL);

        RecordingRedisIndex redisIndex = new RecordingRedisIndex();
        redisIndex.enqueue(taskId, originalAt.toEpochMilli());

        JdbcDeferXScheduler scheduler = new JdbcDeferXScheduler(
                resources,
                new DeferXEventRegistry(),
                new DeferXEventCodec(),
                new DeferXTaskRepository(resources),
                redisIndex,
                Runnable::run);

        TransactionTemplate tx = new TransactionTemplate(transactionManager);
        RescheduleResult rescheduleResult = tx.execute(status -> scheduler.reschedule(taskId, rescheduledAt));
        CancelResult cancelResult = tx.execute(status -> scheduler.cancel(taskId));
        assertThat(rescheduleResult).isEqualTo(RescheduleResult.RESCHEDULED);
        assertThat(cancelResult).isEqualTo(CancelResult.CANCELLED);
        assertThat(task.status).isEqualTo((short) 3);
        assertThat(transactionManager.heldCount()).isEqualTo(2);

        // 模拟：取消事务的回调先执行，改期事务的回调后到
        transactionManager.fireHeld(1);
        transactionManager.fireHeld(0);

        assertThat(redisIndex.score(taskId))
                .as("已取消任务不得被迟到的改期回调重新写入 ZSET")
                .isNull();
    }

    @Test
    void shouldDirectlyEnqueueOnScheduleWithoutRequiringForUpdate() {
        UUID taskId = UUID.fromString("01900000-0000-7000-8000-0000000000bb");
        Instant scheduledAt = Instant.parse("2026-12-24T10:00:00Z");
        InMemoryTask task = new InMemoryTask(taskId, scheduledAt);
        AtomicInteger lockCalls = new AtomicInteger();
        DataSource dataSource = stubMySqlDataSource(task, lockCalls);
        HoldAfterCommitTransactionManager transactionManager = new HoldAfterCommitTransactionManager();
        DeferXJdbcResources resources = new DeferXJdbcResources(
                "stubDs", dataSource, dataSource, "stubTm", transactionManager, DeferXDatabaseDialect.MYSQL);
        RecordingRedisIndex redisIndex = new RecordingRedisIndex();
        DeferXEventRegistry registry = simpleEventRegistry();

        JdbcDeferXScheduler scheduler = new JdbcDeferXScheduler(
                resources, registry, new DeferXEventCodec(), new DeferXTaskRepository(resources), redisIndex, Runnable::run);
        var result = scheduler.schedule(new SimpleSyncEvent("ok"), scheduledAt);

        assertThat(result).isInstanceOf(io.github.codingox.deferx.ScheduleResult.Created.class);
        UUID createdId = ((io.github.codingox.deferx.ScheduleResult.Created) result).taskId();
        assertThat(redisIndex.score(createdId)).isEqualTo(scheduledAt.toEpochMilli());
        assertThat(lockCalls.get())
                .as("新建任务提交后应直接入队，不再开启 REQUIRES_NEW 执行 FOR UPDATE")
                .isZero();
    }

    @Test
    void shouldCoalesceScheduleAndCancelInSameTransactionIntoReconcileRemove() {
        UUID taskId = UUID.fromString("01900000-0000-7000-8000-0000000000cc");
        Instant scheduledAt = Instant.parse("2026-12-24T10:00:00Z");
        InMemoryTask task = new InMemoryTask(taskId, scheduledAt);
        AtomicInteger lockCalls = new AtomicInteger();
        DataSource dataSource = stubMySqlDataSource(task, lockCalls);
        HoldAfterCommitTransactionManager transactionManager = new HoldAfterCommitTransactionManager();
        DeferXJdbcResources resources = new DeferXJdbcResources(
                "stubDs", dataSource, dataSource, "stubTm", transactionManager, DeferXDatabaseDialect.MYSQL);
        RecordingRedisIndex redisIndex = new RecordingRedisIndex();
        DeferXEventRegistry registry = simpleEventRegistry();

        JdbcDeferXScheduler scheduler = new JdbcDeferXScheduler(
                resources, registry, new DeferXEventCodec(), new DeferXTaskRepository(resources), redisIndex, Runnable::run);
        TransactionTemplate tx = new TransactionTemplate(transactionManager);
        tx.executeWithoutResult(status -> {
            var created = (io.github.codingox.deferx.ScheduleResult.Created)
                    scheduler.schedule(new SimpleSyncEvent("same-tx"), scheduledAt);
            task.id = created.taskId();
            assertThat(scheduler.cancel(created.taskId())).isEqualTo(CancelResult.CANCELLED);
        });

        transactionManager.fireHeld(0);
        assertThat(redisIndex.enqueueCalls.get())
                .as("同事务内 schedule + cancel 必须合并为对账移除，不得先误 enqueue")
                .isZero();
        assertThat(redisIndex.removeCalls.get()).isEqualTo(1);
        assertThat(redisIndex.score(task.id)).isNull();
    }

    @Test
    void shouldSkipRedisSyncAndUnbindResourceOnRollback() {
        UUID taskId = UUID.fromString("01900000-0000-7000-8000-0000000000dd");
        Instant scheduledAt = Instant.parse("2026-12-24T10:00:00Z");
        InMemoryTask task = new InMemoryTask(taskId, scheduledAt);
        DataSource dataSource = stubMySqlDataSource(task);
        HoldAfterCommitTransactionManager transactionManager = new HoldAfterCommitTransactionManager();
        DeferXJdbcResources resources = new DeferXJdbcResources(
                "stubDs", dataSource, dataSource, "stubTm", transactionManager, DeferXDatabaseDialect.MYSQL);
        RecordingRedisIndex redisIndex = new RecordingRedisIndex();
        DeferXEventRegistry registry = simpleEventRegistry();

        JdbcDeferXScheduler scheduler = new JdbcDeferXScheduler(
                resources, registry, new DeferXEventCodec(), new DeferXTaskRepository(resources), redisIndex, Runnable::run);
        TransactionTemplate tx = new TransactionTemplate(transactionManager);
        tx.executeWithoutResult(status -> {
            scheduler.schedule(new SimpleSyncEvent("rollback"), scheduledAt);
            status.setRollbackOnly();
        });

        transactionManager.fireHeld(0, TransactionSynchronization.STATUS_ROLLED_BACK);
        assertThat(redisIndex.enqueueCalls.get()).isZero();
        assertThat(redisIndex.removeCalls.get()).isZero();
        assertThat(TransactionSynchronizationManager.getResource(scheduler)).isNull();
    }

    @Test
    void shouldNotSelfDeadlockSingleConnectionPoolWithRealDataSourceTransactionManager() throws Exception {
        UUID taskId = UUID.fromString("01900000-0000-7000-8000-0000000000ee");
        Instant initialAt = Instant.parse("2026-12-24T10:00:00Z");
        Instant laterAt = Instant.parse("2026-12-24T11:00:00Z");
        InMemoryTask task = new InMemoryTask(taskId, initialAt);
        DataSource singleConnDs = singleConnectionMySqlDataSource(task, 0);
        DataSourceTransactionManager tm = new DataSourceTransactionManager(singleConnDs);
        DeferXJdbcResources resources = new DeferXJdbcResources(
                "singleDs", singleConnDs, singleConnDs, "singleTm", tm, DeferXDatabaseDialect.MYSQL);
        RecordingRedisIndex redisIndex = new RecordingRedisIndex();
        DeferXEventRegistry registry = simpleEventRegistry();

        JdbcDeferXScheduler scheduler = new JdbcDeferXScheduler(resources, registry, new DeferXEventCodec(), redisIndex);
        try {
            var created = (io.github.codingox.deferx.ScheduleResult.Created)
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
        DataSource waitableSingleDs = singleConnectionMySqlDataSource(outerTask, 2_000);
        DataSourceTransactionManager outerTm = new DataSourceTransactionManager(waitableSingleDs);
        DeferXJdbcResources outerResources = new DeferXJdbcResources(
                "outerDs", waitableSingleDs, waitableSingleDs, "outerTm", outerTm, DeferXDatabaseDialect.MYSQL);
        RecordingRedisIndex outerRedis = new RecordingRedisIndex();
        JdbcDeferXScheduler outerScheduler = new JdbcDeferXScheduler(
                outerResources, registry, new DeferXEventCodec(), outerRedis);
        try {
            TransactionTemplate tx = new TransactionTemplate(outerTm);
            UUID createdId = tx.execute(status -> {
                var c = (io.github.codingox.deferx.ScheduleResult.Created)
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

    private static DataSource stubMySqlDataSource(InMemoryTask task) {
        return stubMySqlDataSource(task, new AtomicInteger());
    }

    private static DataSource stubMySqlDataSource(InMemoryTask task, AtomicInteger lockCalls) {
        Connection connection = newStubConnection(task, lockCalls, () -> {
        });
        return (DataSource) Proxy.newProxyInstance(
                DataSource.class.getClassLoader(),
                new Class<?>[]{DataSource.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "getConnection" -> connection;
                    case "toString" -> "Issue8RedisSyncStubDataSource";
                    case "hashCode" -> System.identityHashCode(proxy);
                    case "equals" -> proxy == args[0];
                    default -> defaultReturn(method.getReturnType());
                });
    }

    /**
     * 模拟最大连接数为 1 的连接池：外层连接尚未归还时再次借用立刻抛超时异常，用于验证无自死锁。
     */
    private static DataSource singleConnectionMySqlDataSource(InMemoryTask task, long waitMillis) {
        Semaphore pool = new Semaphore(1);
        AtomicInteger lockCalls = new AtomicInteger();
        return (DataSource) Proxy.newProxyInstance(
                DataSource.class.getClassLoader(),
                new Class<?>[]{DataSource.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "getConnection" -> {
                        boolean acquired = waitMillis > 0
                                ? pool.tryAcquire(waitMillis, TimeUnit.MILLISECONDS)
                                : pool.tryAcquire();
                        if (!acquired) {
                            throw new SQLTransientConnectionException("SingleConnectionPool exhausted - self-deadlock detected");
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

    /**
     * 提交时只快照 afterCommit 回调，不立刻执行，供测试按任意顺序回放。
     */
    private static final class HoldAfterCommitTransactionManager implements PlatformTransactionManager {

        private final List<List<TransactionSynchronization>> held = new ArrayList<>();
        private final List<Integer> heldStatuses = new ArrayList<>();

        @Override
        public TransactionStatus getTransaction(TransactionDefinition definition) {
            if (TransactionSynchronizationManager.isSynchronizationActive()) {
                return new SimpleTransactionStatus(false);
            }
            TransactionSynchronizationManager.setActualTransactionActive(true);
            TransactionSynchronizationManager.initSynchronization();
            return new SimpleTransactionStatus(true);
        }

        @Override
        public void commit(TransactionStatus status) {
            if (!status.isNewTransaction()) {
                return;
            }
            held.add(List.copyOf(TransactionSynchronizationManager.getSynchronizations()));
            heldStatuses.add(status.isRollbackOnly()
                    ? TransactionSynchronization.STATUS_ROLLED_BACK
                    : TransactionSynchronization.STATUS_COMMITTED);
            TransactionSynchronizationManager.clear();
        }

        @Override
        public void rollback(TransactionStatus status) {
            if (!status.isNewTransaction()) {
                return;
            }
            held.add(List.copyOf(TransactionSynchronizationManager.getSynchronizations()));
            heldStatuses.add(TransactionSynchronization.STATUS_ROLLED_BACK);
            TransactionSynchronizationManager.clear();
        }

        private int heldCount() {
            return held.size();
        }

        private void fireHeld(int commitIndex) {
            fireHeld(commitIndex, heldStatuses.get(commitIndex));
        }

        private void fireHeld(int commitIndex, int completionStatus) {
            if (completionStatus == TransactionSynchronization.STATUS_COMMITTED) {
                for (TransactionSynchronization synchronization : held.get(commitIndex)) {
                    synchronization.afterCommit();
                }
            }
            for (TransactionSynchronization synchronization : held.get(commitIndex)) {
                synchronization.afterCompletion(completionStatus);
            }
        }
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
        registry.register(new DeferXEventMetadata(
                "SIMPLE_SYNC_EVENT",
                SimpleSyncEvent.class,
                null,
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
