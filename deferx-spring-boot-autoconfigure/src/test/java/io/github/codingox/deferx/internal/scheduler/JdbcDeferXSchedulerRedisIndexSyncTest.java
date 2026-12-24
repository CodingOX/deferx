package io.github.codingox.deferx.internal.scheduler;

import io.github.codingox.deferx.CancelResult;
import io.github.codingox.deferx.RescheduleResult;
import io.github.codingox.deferx.internal.event.DeferXEventCodec;
import io.github.codingox.deferx.internal.event.DeferXEventRegistry;
import io.github.codingox.deferx.internal.jdbc.DeferXDatabaseDialect;
import io.github.codingox.deferx.internal.jdbc.DeferXJdbcResources;
import io.github.codingox.deferx.internal.redis.DeferXRedisIndex;
import org.junit.jupiter.api.Test;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.TransactionStatus;
import org.springframework.transaction.support.SimpleTransactionStatus;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import javax.sql.DataSource;
import java.lang.reflect.Proxy;
import java.nio.ByteBuffer;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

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
                redisIndex);

        assertThat(scheduler.reschedule(taskId, rescheduledAt)).isEqualTo(RescheduleResult.RESCHEDULED);
        assertThat(scheduler.cancel(taskId)).isEqualTo(CancelResult.CANCELLED);
        assertThat(task.status).isEqualTo((short) 3);
        assertThat(transactionManager.heldCount()).isEqualTo(2);

        // 模拟：取消事务的 afterCommit 先执行，改期事务的 afterCommit 后到
        transactionManager.fireHeld(1);
        transactionManager.fireHeld(0);

        assertThat(redisIndex.score(taskId))
                .as("已取消任务不得被迟到的改期回调重新写入 ZSET")
                .isNull();
    }

    private static DataSource stubMySqlDataSource(InMemoryTask task) {
        Connection connection = (Connection) Proxy.newProxyInstance(
                Connection.class.getClassLoader(),
                new Class<?>[]{Connection.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "createStatement" -> nowStatement();
                    case "prepareStatement" -> preparedStatement(String.valueOf(args[0]), task);
                    case "getAutoCommit" -> true;
                    case "isClosed" -> false;
                    case "close", "commit", "rollback", "setAutoCommit" -> null;
                    default -> defaultReturn(method.getReturnType());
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

    private static PreparedStatement preparedStatement(String sql, InMemoryTask task) {
        String upper = sql.toUpperCase(Locale.ROOT);
        boolean lock = upper.contains("FOR UPDATE");
        boolean cancel = upper.contains("STATUS` = 3") || upper.contains("STATUS = 3");
        boolean reschedule = upper.contains("EXECUTE_AT");
        return (PreparedStatement) Proxy.newProxyInstance(
                PreparedStatement.class.getClassLoader(),
                new Class<?>[]{PreparedStatement.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "executeQuery" -> lock ? mutationRowResultSet(task) : emptyResultSet();
                    case "executeUpdate" -> {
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
            TransactionSynchronizationManager.clear();
        }

        @Override
        public void rollback(TransactionStatus status) {
            TransactionSynchronizationManager.clear();
        }

        private int heldCount() {
            return held.size();
        }

        private void fireHeld(int commitIndex) {
            for (TransactionSynchronization synchronization : held.get(commitIndex)) {
                synchronization.afterCommit();
            }
        }
    }

    private static final class RecordingRedisIndex implements DeferXRedisIndex {

        private final ConcurrentHashMap<UUID, Long> members = new ConcurrentHashMap<>();

        @Override
        public void enqueue(UUID taskId, long executeAtEpochMillis) {
            members.put(taskId, executeAtEpochMillis);
        }

        @Override
        public List<UUID> popDue(long cutoffEpochMillis, int batch) {
            return List.of();
        }

        @Override
        public void remove(UUID taskId) {
            members.remove(taskId);
        }

        private Long score(UUID taskId) {
            return members.get(taskId);
        }
    }

    private static final class InMemoryTask {
        private final UUID id;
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
}
