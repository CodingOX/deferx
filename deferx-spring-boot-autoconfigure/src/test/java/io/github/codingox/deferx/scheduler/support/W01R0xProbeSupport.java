package io.github.codingox.deferx.scheduler.support;

import io.github.codingox.deferx.internal.worker.WorkerDiagnostics;
import org.springframework.data.redis.connection.RedisConnection;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.connection.RedisScriptingCommands;
import org.springframework.jdbc.datasource.DelegatingDataSource;

import javax.sql.DataSource;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * W-01 / R-01～R-04 共享测试探针支持：严格过滤 {@code deferx-worker} 线程、
 * 在实际调用成功后记录候选上限与返回行数、并校验逐轮诊断不变式。
 *
 * @author CodingOX
 * @since 2026-12-25
 */
public final class W01R0xProbeSupport {

    public static final String WORKER_THREAD_NAME = "deferx-worker";
    public static final String REDIS_DISCOVERY_THREAD_NAME = "deferx-redis-discovery";
    public static final int INTERNAL_CANDIDATE_LIMIT = 32;

    private W01R0xProbeSupport() {
    }

    public static boolean isWorkerThread() {
        return WORKER_THREAD_NAME.equals(Thread.currentThread().getName());
    }

    public static boolean isRedisDiscoveryThread() {
        String name = Thread.currentThread().getName();
        return REDIS_DISCOVERY_THREAD_NAME.equals(name) || WORKER_THREAD_NAME.equals(name);
    }

    public record CandidateCall(int limit, int returnedCount, long timestampNanos) {
    }

    public record IdleWaitRecord(long waitMillis, int availableSlots, String wakeReason, long elapsedNanos) {
    }

    public static final class ListDueProbe {
        public final AtomicBoolean armed = new AtomicBoolean();
        public final List<CandidateCall> calls = new CopyOnWriteArrayList<>();
        public final List<Integer> limits = new CopyOnWriteArrayList<>();
        public final List<Integer> emptyLimits = new CopyOnWriteArrayList<>();

        public void reset() {
            armed.set(false);
            calls.clear();
            limits.clear();
            emptyLimits.clear();
        }

        public DataSource wrap(DataSource target) {
            return new DelegatingDataSource(target) {
                @Override
                public Connection getConnection() throws SQLException {
                    return probeConnection(super.getConnection());
                }

                @Override
                public Connection getConnection(String username, String password) throws SQLException {
                    return probeConnection(super.getConnection(username, password));
                }
            };
        }

        private Connection probeConnection(Connection conn) {
            return (Connection) Proxy.newProxyInstance(
                    Connection.class.getClassLoader(),
                    new Class<?>[]{Connection.class},
                    (proxy, method, args) -> {
                        try {
                            if ("prepareStatement".equals(method.getName())
                                    && args != null && args.length >= 1 && args[0] instanceof String sql
                                    && isListDueSql(sql)) {
                                PreparedStatement ps = (PreparedStatement) method.invoke(conn, args);
                                return probeListDueStatement(ps);
                            }
                            if ("unwrap".equals(method.getName())) {
                                return conn.unwrap((Class<?>) args[0]);
                            }
                            if ("isWrapperFor".equals(method.getName())) {
                                return conn.isWrapperFor((Class<?>) args[0]);
                            }
                            return method.invoke(conn, args);
                        } catch (InvocationTargetException ex) {
                            throw ex.getCause();
                        }
                    });
        }

        private PreparedStatement probeListDueStatement(PreparedStatement ps) {
            int[] bound = new int[8];
            return (PreparedStatement) Proxy.newProxyInstance(
                    PreparedStatement.class.getClassLoader(),
                    new Class<?>[]{PreparedStatement.class},
                    (proxy, method, args) -> {
                        try {
                            if (("setInt".equals(method.getName()) || "setLong".equals(method.getName()))
                                    && args != null && args.length >= 2 && args[1] instanceof Number num) {
                                int index = (Integer) args[0];
                                if (index >= 0 && index < bound.length) {
                                    bound[index] = num.intValue();
                                }
                            }
                            Object result = method.invoke(ps, args);
                            if ("executeQuery".equals(method.getName()) && armed.get() && isWorkerThread()) {
                                int limit = bound[2];
                                if (limit <= 0) {
                                    throw new IllegalStateException("listDue LIMIT 绑定异常，实际=" + limit);
                                }
                                long now = System.nanoTime();
                                int idx = calls.size();
                                limits.add(limit);
                                calls.add(new CandidateCall(limit, 0, now));
                                return probeDueResultSet((ResultSet) result, idx, limit, now);
                            }
                            return result;
                        } catch (InvocationTargetException ex) {
                            throw ex.getCause();
                        }
                    });
        }

        private ResultSet probeDueResultSet(ResultSet rs, int callIndex, int limit, long timestampNanos) {
            AtomicInteger rows = new AtomicInteger();
            AtomicBoolean closedOrDone = new AtomicBoolean();
            return (ResultSet) Proxy.newProxyInstance(
                    ResultSet.class.getClassLoader(),
                    new Class<?>[]{ResultSet.class},
                    (proxy, method, args) -> {
                        try {
                            Object result = method.invoke(rs, args);
                            if ("next".equals(method.getName())) {
                                if (Boolean.TRUE.equals(result)) {
                                    int count = rows.incrementAndGet();
                                    calls.set(callIndex, new CandidateCall(limit, count, timestampNanos));
                                } else if (closedOrDone.compareAndSet(false, true) && rows.get() == 0) {
                                    emptyLimits.add(limit);
                                }
                            } else if ("close".equals(method.getName())
                                    && closedOrDone.compareAndSet(false, true) && rows.get() == 0) {
                                emptyLimits.add(limit);
                            }
                            return result;
                        } catch (InvocationTargetException ex) {
                            throw ex.getCause();
                        }
                    });
        }
    }

    public static boolean isListDueSql(String sql) {
        String normalized = sql.replace("`", "").toLowerCase(Locale.ROOT);
        return normalized.contains("from deferx_task")
                && normalized.contains("limit ?")
                && normalized.contains("status = 0")
                && normalized.contains("execute_at")
                && !normalized.contains("lease_until");
    }

    public static final class LuaPopProbe {
        public final AtomicBoolean armed = new AtomicBoolean();
        public final List<CandidateCall> calls = new CopyOnWriteArrayList<>();
        public final List<Integer> batches = new CopyOnWriteArrayList<>();
        public final List<Integer> emptyBatches = new CopyOnWriteArrayList<>();

        public void reset() {
            armed.set(false);
            calls.clear();
            batches.clear();
            emptyBatches.clear();
        }

        public RedisConnectionFactory wrap(RedisConnectionFactory raw) {
            return (RedisConnectionFactory) Proxy.newProxyInstance(
                    RedisConnectionFactory.class.getClassLoader(),
                    new Class<?>[]{RedisConnectionFactory.class},
                    (proxy, method, args) -> {
                        try {
                            if ("getConnection".equals(method.getName())
                                    && (args == null || args.length == 0)) {
                                return probeConnection(raw.getConnection());
                            }
                            return method.invoke(raw, args);
                        } catch (InvocationTargetException ex) {
                            throw ex.getCause();
                        }
                    });
        }

        private RedisConnection probeConnection(RedisConnection conn) {
            return (RedisConnection) Proxy.newProxyInstance(
                    RedisConnection.class.getClassLoader(),
                    new Class<?>[]{RedisConnection.class},
                    (proxy, method, args) -> {
                        try {
                            Integer popBatch = ("eval".equals(method.getName()) || "evalSha".equals(method.getName()))
                                    ? extractPopBatch(args) : null;
                            Object result = method.invoke(conn, args);
                            // 仅在调用成功后记录，避免 evalSha 抛 NOSCRIPT 回退 eval 时双计
                            if (popBatch != null) {
                                recordSuccess(popBatch, result);
                            }
                            if ("scriptingCommands".equals(method.getName()) && result != null) {
                                return probeScripting(result);
                            }
                            return result;
                        } catch (InvocationTargetException ex) {
                            throw ex.getCause();
                        }
                    });
        }

        private RedisScriptingCommands probeScripting(Object commands) {
            return (RedisScriptingCommands) Proxy.newProxyInstance(
                    RedisScriptingCommands.class.getClassLoader(),
                    new Class<?>[]{RedisScriptingCommands.class},
                    (proxy, method, args) -> {
                        try {
                            Integer popBatch = ("eval".equals(method.getName()) || "evalSha".equals(method.getName()))
                                    ? extractPopBatch(args) : null;
                            Object result = method.invoke(commands, args);
                            if (popBatch != null) {
                                recordSuccess(popBatch, result);
                            }
                            return result;
                        } catch (InvocationTargetException ex) {
                            throw ex.getCause();
                        }
                    });
        }

        private Integer extractPopBatch(Object[] args) {
            if (!armed.get() || !isRedisDiscoveryThread() || args == null || args.length < 4) {
                return null;
            }
            if (!(args[2] instanceof Integer numKeys) || numKeys != 1) {
                return null;
            }
            if (!(args[3] instanceof byte[][] keysAndArgs) || keysAndArgs.length != 3) {
                return null;
            }
            int batch = Integer.parseInt(new String(keysAndArgs[2], StandardCharsets.UTF_8));
            if (batch <= 0) {
                throw new IllegalStateException("Lua POP batch 绑定异常，实际=" + batch);
            }
            return batch;
        }

        private void recordSuccess(int batch, Object result) {
            int returned = result instanceof Collection<?> c ? c.size() : 0;
            batches.add(batch);
            calls.add(new CandidateCall(batch, returned, System.nanoTime()));
            if (returned == 0) {
                emptyBatches.add(batch);
            }
        }
    }

    public static final class DiscoveryRecorder implements WorkerDiagnostics.WorkerDiagnosticObserver {
        public final List<WorkerDiagnostics.DiscoveryEvent> discoveries = new CopyOnWriteArrayList<>();
        public final List<WorkerDiagnostics.HandoffEvent> handoffs = new CopyOnWriteArrayList<>();
        public final List<IdleWaitRecord> idleWaits = new CopyOnWriteArrayList<>();
        private final AtomicBoolean armed = new AtomicBoolean();
        private volatile long currentWaitMillis;
        private volatile int currentWaitSlots;
        private volatile int targetIdleSlots = -1;
        private volatile CountDownLatch idleEnteredLatch = new CountDownLatch(1);
        private volatile CountDownLatch idleExitedLatch = new CountDownLatch(1);
        private volatile boolean matchingIdleEntered;
        private volatile BooleanSupplier emptyObservedCheck;
        private volatile Runnable onMatchingIdleEntered;
        private volatile Runnable onMatchingIdleExited;

        public void reset() {
            armed.set(false);
            discoveries.clear();
            handoffs.clear();
            idleWaits.clear();
            targetIdleSlots = -1;
            matchingIdleEntered = false;
            emptyObservedCheck = null;
            onMatchingIdleEntered = null;
            onMatchingIdleExited = null;
            idleEnteredLatch = new CountDownLatch(1);
            idleExitedLatch = new CountDownLatch(1);
        }

        public void arm() {
            armed.set(true);
        }

        public void watchIdleWindow(
                int expectedFullSlots,
                BooleanSupplier emptyObserved,
                Runnable snapshotOnEnter,
                Runnable snapshotOnExit) {
            this.matchingIdleEntered = false;
            this.idleEnteredLatch = new CountDownLatch(1);
            this.idleExitedLatch = new CountDownLatch(1);
            this.emptyObservedCheck = emptyObserved;
            this.onMatchingIdleEntered = snapshotOnEnter;
            this.onMatchingIdleExited = snapshotOnExit;
            this.targetIdleSlots = expectedFullSlots;
        }

        public CountDownLatch idleEnteredLatch() {
            return idleEnteredLatch;
        }

        public CountDownLatch idleExitedLatch() {
            return idleExitedLatch;
        }

        @Override
        public void onDiscovery(WorkerDiagnostics.DiscoveryEvent event) {
            if (armed.get()) {
                discoveries.add(event);
            }
        }

        @Override
        public void onHandoff(WorkerDiagnostics.HandoffEvent event) {
            if (armed.get()) {
                handoffs.add(event);
            }
        }

        @Override
        public void onIdleWaitEntered(long waitMillis, int availableSlots) {
            currentWaitMillis = waitMillis;
            currentWaitSlots = availableSlots;
            BooleanSupplier check = emptyObservedCheck;
            if (targetIdleSlots > 0 && !matchingIdleEntered && availableSlots == targetIdleSlots
                    && (check == null || check.getAsBoolean())) {
                matchingIdleEntered = true;
                Runnable hook = onMatchingIdleEntered;
                if (hook != null) {
                    hook.run();
                }
                idleEnteredLatch.countDown();
            }
        }

        @Override
        public void onIdleWaitExited(String wakeReason, long elapsedNanos) {
            if (armed.get()) {
                idleWaits.add(new IdleWaitRecord(currentWaitMillis, currentWaitSlots, wakeReason, elapsedNanos));
            }
            if (matchingIdleEntered && idleExitedLatch.getCount() > 0) {
                Runnable hook = onMatchingIdleExited;
                if (hook != null) {
                    hook.run();
                }
                idleExitedLatch.countDown();
            }
        }

        public List<WorkerDiagnostics.DiscoveryEvent> snapshotDiscoveries() {
            return new ArrayList<>(discoveries);
        }
    }

    public static void assertDiscoveryInvariant(WorkerDiagnostics.DiscoveryEvent event, int concurrency) {
        int maxAllowed = Math.min(event.availableSlotsBeforeReserve(), Math.min(concurrency, INTERNAL_CANDIDATE_LIMIT));
        assertThat(event.reservedSlots())
                .as("reserved <= min(availableBefore, concurrency, 32): %s", event)
                .isBetween(1, maxAllowed);
        assertThat(event.candidateRequestLimit())
                .as("requestLimit <= reserved: %s", event)
                .isBetween(1, event.reservedSlots());
        assertThat(event.returnedCount())
                .as("returned <= requestLimit: %s", event)
                .isBetween(0, event.candidateRequestLimit());
    }
}
