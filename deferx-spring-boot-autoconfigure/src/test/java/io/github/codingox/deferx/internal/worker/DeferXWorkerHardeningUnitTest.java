package io.github.codingox.deferx.internal.worker;

import io.github.codingox.deferx.DeferXListener;
import io.github.codingox.deferx.DeferXType;
import io.github.codingox.deferx.autoconfigure.DeferXProperties;
import io.github.codingox.deferx.internal.event.DeferXEventCodec;
import io.github.codingox.deferx.internal.event.DeferXEventMetadata;
import io.github.codingox.deferx.internal.event.DeferXEventRegistry;
import io.github.codingox.deferx.internal.jdbc.DeferXDatabaseDialect;
import io.github.codingox.deferx.internal.jdbc.DeferXJdbcResources;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.HandoffEvent;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.HandoffOutcome;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;

import javax.sql.DataSource;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.nio.ByteBuffer;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 针对 P1-1（续租定时器取消与载荷释放）、P1-5（关停后世代复核不进监听）及
 * P1-6（单槽固定队头锁超时避让与定期回探）的专项 L1 单元测试。
 *
 * @author CodingOX
 * @since 2026-12-28
 */
class DeferXWorkerHardeningUnitTest {

    private static final String NOW_LITERAL = "2026-12-28T00:00:00.000000";
    private static final String PAST_LITERAL = "2020-01-01T00:00:00.000000";

    @Test
    void shouldCancelRenewFutureAndClearQueueImmediatelyAfterShortTaskCompletes() throws Exception {
        UUID taskId = UUID.randomUUID();
        String largePayload = "{\"value\":\"" + "x".repeat(64 * 1024) + "\"}";
        CountDownLatch listenerDone = new CountDownLatch(1);
        AtomicInteger listenerCalls = new AtomicInteger();

        TaskStore store = new TaskStore();
        store.putPending(taskId, "HARDENING_EVENT", largePayload);
        DeferXWorker worker = newWorker(
                store.dataSource(),
                registryFor(event -> {
                    listenerCalls.incrementAndGet();
                    listenerDone.countDown();
                }),
                1,
                Duration.ofMillis(30),
                Duration.ofSeconds(10),
                Duration.ofSeconds(5));

        worker.start();
        try {
            assertThat(listenerDone.await(5, TimeUnit.SECONDS)).isTrue();
            // 等待 completeSuccess 与 finally 清理完成
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
            while (store.statusOf(taskId) != 2 && System.nanoTime() < deadline) {
                Thread.sleep(10L);
            }
            assertThat(store.statusOf(taskId)).isEqualTo((short) 2);
            assertThat(listenerCalls.get()).isEqualTo(1);

            Field renewField = DeferXWorker.class.getDeclaredField("renewScheduler");
            renewField.setAccessible(true);
            ScheduledThreadPoolExecutor renewExecutor = (ScheduledThreadPoolExecutor) renewField.get(worker);
            assertThat(renewExecutor.getRemoveOnCancelPolicy()).isTrue();

            long queueDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
            while (!renewExecutor.getQueue().isEmpty() && System.nanoTime() < queueDeadline) {
                Thread.sleep(10L);
            }
            assertThat(renewExecutor.getQueue())
                    .as("短任务完成后必须立即取消并从续租延迟队列移除，不得滞留到下一次 renew-interval")
                    .isEmpty();

            Field inFlightField = DeferXWorker.class.getDeclaredField("inFlight");
            inFlightField.setAccessible(true);
            Map<?, ?> inFlight = (Map<?, ?>) inFlightField.get(worker);
            assertThat(inFlight).isEmpty();
        } finally {
            worker.stop();
        }
    }

    @Test
    void shouldSkipListenerEntryWhenShutdownOrRestartOccursBeforeHandoff() throws Exception {
        UUID taskId = UUID.randomUUID();
        CountDownLatch enteredBeforeHandoff = new CountDownLatch(1);
        CountDownLatch releaseBeforeHandoff = new CountDownLatch(1);
        AtomicInteger listenerCalls = new AtomicInteger();
        List<HandoffEvent> handoffEvents = new CopyOnWriteArrayList<>();

        TaskStore store = new TaskStore();
        store.putPending(taskId, "HARDENING_EVENT", "{\"value\":\"shutdown-race\"}");
        // 零预算关停，模拟停机超时后甚至立刻重启新世代的极端交错
        DeferXWorker worker = newWorker(
                store.dataSource(),
                registryFor(event -> listenerCalls.incrementAndGet()),
                1,
                Duration.ofMillis(30),
                Duration.ofSeconds(10),
                Duration.ZERO);

        worker.setDiagnosticObserver(new WorkerDiagnostics.WorkerDiagnosticObserver() {
            @Override
            public void onBeforeHandoff(UUID id, UUID claimToken, String eventType) {
                if (taskId.equals(id)) {
                    enteredBeforeHandoff.countDown();
                    try {
                        releaseBeforeHandoff.await(5, TimeUnit.SECONDS);
                    } catch (InterruptedException ex) {
                        Thread.currentThread().interrupt();
                    }
                }
            }

            @Override
            public void onHandoff(HandoffEvent event) {
                handoffEvents.add(event);
            }
        });

        worker.start();
        try {
            assertThat(enteredBeforeHandoff.await(5, TimeUnit.SECONDS)).isTrue();
            // 任务已领取并提交执行池、停在监听接手点之前；此时关停并立即重启新世代
            worker.stop();
            worker.start();
            releaseBeforeHandoff.countDown();

            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
            while (handoffEvents.stream().noneMatch(e -> e.outcome() == HandoffOutcome.SKIPPED_SHUTDOWN)
                    && System.nanoTime() < deadline) {
                Thread.sleep(10L);
            }
            assertThat(handoffEvents)
                    .anySatisfy(e -> {
                        assertThat(e.taskId()).isEqualTo(taskId);
                        assertThat(e.outcome()).isEqualTo(HandoffOutcome.SKIPPED_SHUTDOWN);
                    });
            assertThat(listenerCalls.get())
                    .as("旧世代任务在关停/重启后恢复交接时必须被世代临界区拦截，绝不首次进入业务监听")
                    .isZero();
        } finally {
            releaseBeforeHandoff.countDown();
            worker.stop();
        }
    }

    @Test
    void shouldBackoffLockedHeadTaskAndProcessSubsequentTasksOnSingleSlot() throws Exception {
        UUID lockedHeadId = UUID.fromString("01900000-0000-7000-8000-000000000001");
        UUID healthySecondId = UUID.fromString("01900000-0000-7000-8000-000000000002");
        AtomicBoolean headLocked = new AtomicBoolean(true);
        CountDownLatch secondExecuted = new CountDownLatch(1);
        CountDownLatch headExecutedAfterUnlock = new CountDownLatch(1);

        TaskStore store = new TaskStore();
        store.putPending(lockedHeadId, "HARDENING_EVENT", "{\"value\":\"head\"}");
        store.putPending(healthySecondId, "HARDENING_EVENT", "{\"value\":\"second\"}");
        store.setLockFailurePredicate(id -> lockedHeadId.equals(id) && headLocked.get());

        // 单执行槽（concurrency=1）+ 短扫描间隔（40ms -> 冷却 120ms），验证先跳过锁超时队头消费第二条，再自动回探队头
        DeferXWorker worker = newWorker(
                store.dataSource(),
                registryFor(event -> {
                    if ("second".equals(event.value())) {
                        secondExecuted.countDown();
                    } else if ("head".equals(event.value())) {
                        headExecutedAfterUnlock.countDown();
                    }
                }),
                1,
                Duration.ofMillis(40),
                Duration.ofSeconds(10),
                Duration.ofSeconds(5));

        worker.start();
        try {
            assertThat(secondExecuted.await(5, TimeUnit.SECONDS))
                    .as("队头持续锁超时时，单执行槽 Worker 必须短期避让队头并消费后续无锁任务")
                    .isTrue();
            assertThat(headExecutedAfterUnlock.getCount()).isEqualTo(1);

            // 释放队头锁后，等待冷却过期自动回到队头消费
            headLocked.set(false);
            assertThat(headExecutedAfterUnlock.await(5, TimeUnit.SECONDS))
                    .as("短期避让到期后必须定期回探队头并成功消费")
                    .isTrue();
        } finally {
            worker.stop();
        }
    }

    private static DeferXWorker newWorker(
            DataSource ds,
            DeferXEventRegistry registry,
            int concurrency,
            Duration scanInterval,
            Duration renewInterval,
            Duration shutdownTimeout) {
        DeferXProperties props = new DeferXProperties();
        props.getWorker().setEnabled(true);
        props.getWorker().setConcurrency(concurrency);
        props.getWorker().setScanInterval(scanInterval);
        props.getWorker().setRecoveryInterval(Duration.ofSeconds(30));
        props.getWorker().setShutdownTimeout(shutdownTimeout);
        props.getExecution().setLeaseDuration(Duration.ofSeconds(30));
        props.getExecution().setRenewInterval(renewInterval);
        props.getExecution().setMaxDuration(Duration.ofMinutes(5));
        DataSourceTransactionManager tm = new DataSourceTransactionManager(ds);
        DeferXJdbcResources resources = new DeferXJdbcResources(
                "hardeningDs", ds, ds, "hardeningTm", tm, DeferXDatabaseDialect.MYSQL);
        return new DeferXWorker(resources, registry, props, new DeferXEventCodec(), null);
    }

    private static DeferXEventRegistry registryFor(java.util.function.Consumer<HardeningEvent> handler) throws Exception {
        HardeningListener bean = new HardeningListener(handler);
        Method method = HardeningListener.class.getMethod("onEvent", HardeningEvent.class);
        DeferXEventRegistry registry = new DeferXEventRegistry();
        registry.register(new DeferXEventMetadata(
                "HARDENING_EVENT",
                HardeningEvent.class,
                null,
                bean,
                "hardeningListener",
                method,
                false,
                3,
                Duration.ofMillis(200),
                Duration.ofSeconds(1)));
        return registry;
    }

    @DeferXType("HARDENING_EVENT")
    public record HardeningEvent(String value) {
    }

    public static final class HardeningListener {
        private final java.util.function.Consumer<HardeningEvent> handler;

        HardeningListener(java.util.function.Consumer<HardeningEvent> handler) {
            this.handler = handler;
        }

        @DeferXListener
        public void onEvent(HardeningEvent event) {
            handler.accept(event);
        }
    }

    /**
     * 轻量内存 MySQL 桩数据库：按插入顺序返回 PENDING 任务，支持对指定任务模拟锁等待超时。
     */
    private static final class TaskStore {
        private final List<UUID> order = new CopyOnWriteArrayList<>();
        private final Map<UUID, Row> rows = new ConcurrentHashMap<>();
        private volatile java.util.function.Predicate<UUID> lockFailurePredicate = id -> false;

        void putPending(UUID id, String eventType, String payload) {
            rows.put(id, new Row(id, eventType, payload));
            order.add(id);
        }

        void setLockFailurePredicate(java.util.function.Predicate<UUID> predicate) {
            this.lockFailurePredicate = predicate;
        }

        short statusOf(UUID id) {
            Row row = rows.get(id);
            return row == null ? -1 : row.status;
        }

        DataSource dataSource() {
            return (DataSource) Proxy.newProxyInstance(
                    DataSource.class.getClassLoader(),
                    new Class<?>[]{DataSource.class},
                    (proxy, method, args) -> switch (method.getName()) {
                        case "getConnection" -> newConnection();
                        case "toString" -> "HardeningWorkerStubDs";
                        case "hashCode" -> System.identityHashCode(proxy);
                        case "equals" -> proxy == args[0];
                        default -> defaultReturn(method.getReturnType());
                    });
        }

        private Connection newConnection() {
            boolean[] autoCommit = {true};
            boolean[] closed = {false};
            return (Connection) Proxy.newProxyInstance(
                    Connection.class.getClassLoader(),
                    new Class<?>[]{Connection.class},
                    (proxy, method, args) -> switch (method.getName()) {
                        case "createStatement" -> newStatement();
                        case "prepareStatement" -> newPreparedStatement(String.valueOf(args[0]));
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

        private Statement newStatement() {
            return (Statement) Proxy.newProxyInstance(
                    Statement.class.getClassLoader(),
                    new Class<?>[]{Statement.class},
                    (proxy, method, args) -> switch (method.getName()) {
                        case "executeQuery" -> {
                            String sql = String.valueOf(args[0]).toUpperCase(Locale.ROOT);
                            if (sql.contains("INNODB_LOCK_WAIT_TIMEOUT")) {
                                yield singleLongResultSet(5L);
                            }
                            yield singleStringResultSet(NOW_LITERAL);
                        }
                        case "execute" -> false;
                        case "close" -> null;
                        case "isClosed" -> false;
                        default -> defaultReturn(method.getReturnType());
                    });
        }

        private PreparedStatement newPreparedStatement(String sql) {
            String upper = sql.toUpperCase(Locale.ROOT);
            Object[] params = new Object[16];
            return (PreparedStatement) Proxy.newProxyInstance(
                    PreparedStatement.class.getClassLoader(),
                    new Class<?>[]{PreparedStatement.class},
                    (proxy, method, args) -> switch (method.getName()) {
                        case "setBytes", "setString", "setInt", "setShort", "setObject" -> {
                            int idx = (Integer) args[0];
                            if (idx >= 1 && idx < params.length) {
                                params[idx] = args[1];
                            }
                            yield null;
                        }
                        case "executeQuery" -> {
                            if (upper.contains("WHERE `STATUS` = 0 AND EXECUTE_AT")) {
                                int limit = (Integer) params[2];
                                List<UUID> due = new ArrayList<>();
                                for (UUID id : order) {
                                    Row r = rows.get(id);
                                    if (r != null && r.status == 0) {
                                        due.add(id);
                                        if (due.size() >= limit) {
                                            break;
                                        }
                                    }
                                }
                                yield uuidListResultSet(due);
                            }
                            if (upper.contains("FOR UPDATE")) {
                                UUID id = bytesToUuid((byte[]) params[1]);
                                if (lockFailurePredicate.test(id)) {
                                    throw new SQLException("Lock wait timeout exceeded", "41000", 1205);
                                }
                                Row r = rows.get(id);
                                yield r == null ? emptyResultSet() : lockedRowResultSet(r);
                            }
                            yield emptyResultSet();
                        }
                        case "executeUpdate" -> {
                            if (upper.contains("`STATUS` = 1, ATTEMPTS =")) {
                                UUID id = bytesToUuid((byte[]) params[7]);
                                Row r = rows.get(id);
                                if (r != null && r.status == 0) {
                                    r.status = 1;
                                    r.attempts = (Integer) params[1];
                                    r.claimToken = bytesToUuid((byte[]) params[2]);
                                    r.leaseUntil = "2026-12-28T00:05:00.000000";
                                    yield 1;
                                }
                                yield 0;
                            }
                            if (upper.contains("`STATUS` = 2, FINISHED_AT =")) {
                                UUID id = bytesToUuid((byte[]) params[3]);
                                UUID token = bytesToUuid((byte[]) params[4]);
                                Row r = rows.get(id);
                                if (r != null && r.status == 1 && token.equals(r.claimToken)) {
                                    r.status = 2;
                                    r.claimToken = null;
                                    yield 1;
                                }
                                yield 0;
                            }
                            yield 1;
                        }
                        case "close" -> null;
                        case "isClosed" -> false;
                        default -> defaultReturn(method.getReturnType());
                    });
        }

        private static final class Row {
            final UUID id;
            final String eventType;
            final String payload;
            volatile short status = 0;
            volatile int attempts = 0;
            volatile UUID claimToken;
            volatile String leaseUntil;

            Row(UUID id, String eventType, String payload) {
                this.id = id;
                this.eventType = eventType;
                this.payload = payload;
            }
        }
    }

    private static ResultSet uuidListResultSet(List<UUID> ids) {
        int[] idx = {-1};
        return (ResultSet) Proxy.newProxyInstance(
                ResultSet.class.getClassLoader(),
                new Class<?>[]{ResultSet.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "next" -> ++idx[0] < ids.size();
                    case "getBytes" -> uuidToBytes(ids.get(idx[0]));
                    case "close" -> null;
                    default -> defaultReturn(method.getReturnType());
                });
    }

    private static ResultSet lockedRowResultSet(TaskStore.Row r) {
        boolean[] moved = {false};
        return (ResultSet) Proxy.newProxyInstance(
                ResultSet.class.getClassLoader(),
                new Class<?>[]{ResultSet.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "next" -> !moved[0] && (moved[0] = true);
                    case "getBytes" -> {
                        String col = String.valueOf(args[0]);
                        yield switch (col) {
                            case "id" -> uuidToBytes(r.id);
                            case "event_type" -> r.eventType.getBytes(java.nio.charset.StandardCharsets.UTF_8);
                            case "claim_token" -> r.claimToken == null ? null : uuidToBytes(r.claimToken);
                            default -> null;
                        };
                    }
                    case "getString" -> {
                        String col = String.valueOf(args[0]);
                        yield switch (col) {
                            case "payload" -> r.payload;
                            case "business_key" -> null;
                            case "scheduled_at", "execute_at" -> PAST_LITERAL;
                            case "lease_until", "execution_deadline" -> r.leaseUntil;
                            default -> null;
                        };
                    }
                    case "getShort" -> r.status;
                    case "getInt" -> "attempts".equals(args[0]) ? r.attempts : 3;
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

    private static ResultSet singleLongResultSet(long value) {
        boolean[] moved = {false};
        return (ResultSet) Proxy.newProxyInstance(
                ResultSet.class.getClassLoader(),
                new Class<?>[]{ResultSet.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "next" -> !moved[0] && (moved[0] = true);
                    case "getLong" -> value;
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

    private static UUID bytesToUuid(byte[] bytes) {
        ByteBuffer buf = ByteBuffer.wrap(bytes);
        return new UUID(buf.getLong(), buf.getLong());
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
