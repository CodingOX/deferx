package io.github.codingox.deferx.internal.worker;

import io.github.codingox.deferx.autoconfigure.DeferXProperties;
import io.github.codingox.deferx.internal.event.DeferXEventCodec;
import io.github.codingox.deferx.internal.event.DeferXEventMetadata;
import io.github.codingox.deferx.internal.event.DeferXEventRegistry;
import io.github.codingox.deferx.internal.jdbc.DeferXDatabaseDialect;
import io.github.codingox.deferx.internal.jdbc.DeferXJdbcResources;
import io.github.codingox.deferx.internal.jdbc.DeferXTaskRepository;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.TerminalFailureCategory;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.TerminalFailureEvent;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.TerminalFailureSubReason;
import org.junit.jupiter.api.Test;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.TransactionStatus;
import org.springframework.transaction.support.SimpleTransactionStatus;

import javax.sql.DataSource;
import java.lang.reflect.Constructor;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import java.util.Locale;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 工单 #14 切片 2 L1 单元测试：
 * 验证 {@code ATTEMPTS_EXHAUSTED} 下 {@code DECODE} / {@code ROUTE_MISSING} 子原因、
 * 单行脱敏日志格式以及观察者与日志出口异常隔离。
 *
 * @author CodingOX
 * @since 2026-12-24
 */
class DeferXWorkerTerminalFailureDiagnosticsUnitTest {

    private static final String NOW_LITERAL = "2026-12-24T00:00:00.000000";
    private static final String PAST_LITERAL = "2020-01-01T00:00:00.000000";
    private static final String FUTURE_LITERAL = "2026-12-24T00:00:30.000000";

    @Test
    void shouldEmitDecodeAndRouteMissingTerminalSubReasonsWithSanitizedLogsAndIsolateSinkErrors() throws Exception {
        // 1. ROUTE_MISSING + 额度耗尽 (attempts == maxAttempts == 1)
        UUID routeTaskId = UUID.randomUUID();
        UUID routeToken = UUID.randomUUID();
        List<TerminalFailureEvent> events = new CopyOnWriteArrayList<>();
        List<String> logs = new CopyOnWriteArrayList<>();

        DeferXWorker worker = newWorker(
                newStubMySqlDataSource(routeTaskId, "NO_ROUTE_EVENT", "{\"s\":\"SECRET_PAYLOAD\"}",
                        (short) 1, routeToken, 1, 1),
                new DeferXEventRegistry());
        worker.setTerminalFailureLogSink(logs::add);
        worker.setDiagnosticObserver(new WorkerDiagnostics.WorkerDiagnosticObserver() {
            @Override
            public void onTerminalFailure(TerminalFailureEvent event) {
                events.add(event);
            }
        });

        invokeExecuteClaimed(worker, routeTaskId, routeToken, "NO_ROUTE_EVENT", "{\"s\":\"SECRET_PAYLOAD\"}",
                "BIZ_KEY_SECRET", 1, 1);

        assertThat(events).singleElement().satisfies(e -> {
            assertThat(e.category()).isEqualTo(TerminalFailureCategory.ATTEMPTS_EXHAUSTED);
            assertThat(e.subReason()).isEqualTo(TerminalFailureSubReason.ROUTE_MISSING);
            assertThat(e.sanitizedLastError()).isEqualTo("ROUTE:missing");
        });
        assertThat(logs).singleElement().satisfies(line -> {
            assertThat(line).contains("event=deferx.task.terminal_failed")
                    .contains("category=ATTEMPTS_EXHAUSTED")
                    .contains("subReason=ROUTE_MISSING")
                    .contains("lastError=ROUTE:missing")
                    .doesNotContain("\n").doesNotContain("\r").doesNotContain("\u0000")
                    .doesNotContain("SECRET_PAYLOAD")
                    .doesNotContain("BIZ_KEY_SECRET");
        });
        assertThat(worker.observabilitySnapshot().terminalFailureCounts().get(
                new WorkerObservability.TerminalFailureCounterKey(
                        "NO_ROUTE_EVENT",
                        TerminalFailureCategory.ATTEMPTS_EXHAUSTED,
                        TerminalFailureSubReason.ROUTE_MISSING)))
                .isEqualTo(1L);

        // 2. DECODE + 额度耗尽 + 观察者与日志出口同时抛异常（绝不传播）
        UUID decodeTaskId = UUID.randomUUID();
        UUID decodeToken = UUID.randomUUID();
        DeferXEventRegistry registry = new DeferXEventRegistry();
        Method handler = SampleListener.class.getDeclaredMethod("onEvent", SampleEvent.class);
        registry.register(new DeferXEventMetadata(
                "SAMPLE_DECODE_FAIL",
                SampleEvent.class,
                null,
                new SampleListener(),
                "sampleListener",
                handler,
                false,
                2,
                Duration.ofSeconds(1),
                Duration.ofSeconds(5)));

        DeferXWorker decodeWorker = newWorker(
                newStubMySqlDataSource(decodeTaskId, "SAMPLE_DECODE_FAIL", "{RAW_EX_MSG_SECRET",
                        (short) 1, decodeToken, 2, 2),
                registry);
        List<TerminalFailureEvent> decodeEvents = new CopyOnWriteArrayList<>();
        decodeWorker.setTerminalFailureLogSink(line -> {
            throw new RuntimeException("sink boom");
        });
        decodeWorker.setDiagnosticObserver(new WorkerDiagnostics.WorkerDiagnosticObserver() {
            @Override
            public void onTerminalFailure(TerminalFailureEvent event) {
                decodeEvents.add(event);
                throw new RuntimeException("observer boom");
            }
        });

        invokeExecuteClaimed(decodeWorker, decodeTaskId, decodeToken, "SAMPLE_DECODE_FAIL",
                "{RAW_EX_MSG_SECRET", null, 2, 2);

        assertThat(decodeEvents).singleElement().satisfies(e -> {
            assertThat(e.category()).isEqualTo(TerminalFailureCategory.ATTEMPTS_EXHAUSTED);
            assertThat(e.subReason()).isEqualTo(TerminalFailureSubReason.DECODE);
            assertThat(e.sanitizedLastError()).startsWith("DECODE:").doesNotContain("RAW_EX_MSG_SECRET");
        });
        assertThat(decodeWorker.observabilitySnapshot().terminalFailureCounts().get(
                new WorkerObservability.TerminalFailureCounterKey(
                        "SAMPLE_DECODE_FAIL",
                        TerminalFailureCategory.ATTEMPTS_EXHAUSTED,
                        TerminalFailureSubReason.DECODE)))
                .isEqualTo(1L);
    }

    @Test
    void shouldSanitizeControlCharsInTerminalFailureLog() {
        TerminalFailureEvent evt = new TerminalFailureEvent(
                UUID.randomUUID(), UUID.randomUUID(),
                "ORDER_X\r\ncategory=NON_RETRYABLE\u0000\u001B\u2028\u2029\u0085 END", 1, 1,
                TerminalFailureCategory.NON_RETRYABLE, TerminalFailureSubReason.LISTENER,
                "LISTENER:Boom\nkey=val\t\u001Bline2", java.time.Instant.parse("2026-12-24T00:00:00Z"));
        String line = WorkerObservability.formatTerminalFailureLog(evt);
        assertThat(line)
                .doesNotContain("\r").doesNotContain("\n").doesNotContain("\u0000")
                .doesNotContain("\u001B").doesNotContain("\u2028").doesNotContain("\u2029").doesNotContain("\u0085")
                .doesNotContain("eventType=ORDER_X\r\n")
                .contains("event=deferx.task.terminal_failed")
                .contains("eventType=ORDER_X__category_NON_RETRYABLE______END")
                .contains("lastError=LISTENER:Boom_key_val__line2");
        // 确保整个单行日志中不会额外多出伪造的 category= 字段
        assertThat(line.split("category=")).hasSize(2);
    }

    @Test
    void shouldEmitLeaseExpiredExhaustedWithRouteMissingOnUnroutedRecovery() throws Exception {
        UUID taskId = UUID.randomUUID();
        UUID token = UUID.randomUUID();
        List<TerminalFailureEvent> events = new CopyOnWriteArrayList<>();
        List<String> logs = new CopyOnWriteArrayList<>();

        DeferXWorker worker = newWorker(
                newStubMySqlDataSource(taskId, "UNROUTED_EXPIRED_EVENT", "{\"v\":1}",
                        (short) 1, token, 3, 3, "2020-01-01T00:00:00.000000"),
                new DeferXEventRegistry());
        worker.setTerminalFailureLogSink(logs::add);
        worker.setDiagnosticObserver(new WorkerDiagnostics.WorkerDiagnosticObserver() {
            @Override
            public void onTerminalFailure(TerminalFailureEvent event) {
                events.add(event);
            }
        });

        Method recoverOne = DeferXWorker.class.getDeclaredMethod("recoverOne", UUID.class);
        recoverOne.setAccessible(true);
        recoverOne.invoke(worker, taskId);

        assertThat(events).singleElement().satisfies(e -> {
            assertThat(e.category()).isEqualTo(TerminalFailureCategory.LEASE_EXPIRED_EXHAUSTED);
            assertThat(e.subReason()).isEqualTo(TerminalFailureSubReason.ROUTE_MISSING);
            assertThat(e.sanitizedLastError()).isEqualTo("ROUTE:missing");
        });
        assertThat(logs).singleElement().satisfies(line -> assertThat(line)
                .contains("category=LEASE_EXPIRED_EXHAUSTED")
                .contains("subReason=ROUTE_MISSING")
                .contains("lastError=ROUTE:missing"));
    }

    @Test
    void shouldOnlyReturnFailedRowsInFindTerminalFailedById() {
        List<String> capturedSql = new CopyOnWriteArrayList<>();
        short[] currentStatus = {0};
        DataSource ds = (DataSource) Proxy.newProxyInstance(
                DataSource.class.getClassLoader(),
                new Class<?>[]{DataSource.class},
                (p, m, a) -> switch (m.getName()) {
                    case "getConnection" -> (Connection) Proxy.newProxyInstance(
                            Connection.class.getClassLoader(),
                            new Class<?>[]{Connection.class},
                            (cp, cm, ca) -> switch (cm.getName()) {
                                case "prepareStatement" -> {
                                    String sql = String.valueOf(ca[0]);
                                    capturedSql.add(sql);
                                    yield (PreparedStatement) Proxy.newProxyInstance(
                                            PreparedStatement.class.getClassLoader(),
                                            new Class<?>[]{PreparedStatement.class},
                                            (pp, pm, pa) -> switch (pm.getName()) {
                                                case "executeQuery" -> currentStatus[0] == 4
                                                        ? emptyResultSet()
                                                        : emptyResultSet();
                                                case "close" -> null;
                                                case "isClosed" -> false;
                                                default -> defaultReturn(pm.getReturnType());
                                            });
                                }
                                case "getAutoCommit" -> true;
                                case "isClosed" -> false;
                                case "close", "commit", "rollback", "setAutoCommit" -> null;
                                default -> defaultReturn(cm.getReturnType());
                            });
                    case "hashCode" -> System.identityHashCode(p);
                    case "equals" -> p == a[0];
                    default -> defaultReturn(m.getReturnType());
                });
        PlatformTransactionManager tm = new PlatformTransactionManager() {
            @Override
            public TransactionStatus getTransaction(TransactionDefinition definition) {
                return new SimpleTransactionStatus();
            }

            @Override
            public void commit(TransactionStatus status) {
            }

            @Override
            public void rollback(TransactionStatus status) {
            }
        };
        DeferXTaskRepository repo = new DeferXTaskRepository(
                new DeferXJdbcResources("stubDs", ds, ds, "stubTm", tm, DeferXDatabaseDialect.MYSQL));

        for (short nonFailedStatus : new short[]{0, 1, 2, 3}) {
            currentStatus[0] = nonFailedStatus;
            assertThat(repo.findTerminalFailedById(UUID.randomUUID()))
                    .as("status=%s 的任务不得被 findTerminalFailedById 返回", nonFailedStatus)
                    .isEmpty();
        }
        assertThat(capturedSql).allSatisfy(sql -> {
            assertThat(sql).contains("`status` = 4");
            assertThat(sql).doesNotContain("payload").doesNotContain("business_key").doesNotContain("remark");
        });
    }

    record SampleEvent(String name) {
    }

    static class SampleListener {
        public void onEvent(SampleEvent event) {
        }
    }

    private static void invokeExecuteClaimed(
            DeferXWorker worker, UUID taskId, UUID token, String eventType,
            String payload, String businessKey, int attempts, int maxAttempts) throws Exception {
        Class<?> claimedType = null;
        for (Class<?> nested : DeferXWorker.class.getDeclaredClasses()) {
            if ("ClaimedTask".equals(nested.getSimpleName())) {
                claimedType = nested;
                break;
            }
        }
        Constructor<?> ctor = claimedType.getDeclaredConstructor(
                UUID.class, UUID.class, String.class, String.class, String.class, int.class, int.class);
        ctor.setAccessible(true);
        Object claimed = ctor.newInstance(taskId, token, eventType, payload, businessKey, attempts, maxAttempts);
        Method exec = DeferXWorker.class.getDeclaredMethod("executeClaimed", claimedType);
        exec.setAccessible(true);
        exec.invoke(worker, claimed);
    }

    private static DeferXWorker newWorker(DataSource ds, DeferXEventRegistry registry) {
        DeferXProperties props = new DeferXProperties();
        props.getWorker().setEnabled(true);
        props.getWorker().setConcurrency(1);
        props.getWorker().setScanInterval(Duration.ofSeconds(1));
        props.getWorker().setRecoveryInterval(Duration.ofSeconds(1));
        props.getWorker().setShutdownTimeout(Duration.ofSeconds(1));
        props.getExecution().setLeaseDuration(Duration.ofSeconds(5));
        props.getExecution().setRenewInterval(Duration.ofSeconds(2));
        props.getExecution().setMaxDuration(Duration.ofSeconds(10));
        PlatformTransactionManager tm = new PlatformTransactionManager() {
            @Override
            public TransactionStatus getTransaction(TransactionDefinition definition) {
                return new SimpleTransactionStatus();
            }

            @Override
            public void commit(TransactionStatus status) {
            }

            @Override
            public void rollback(TransactionStatus status) {
            }
        };
        return new DeferXWorker(
                new DeferXJdbcResources("stubDs", ds, ds, "stubTm", tm, DeferXDatabaseDialect.MYSQL),
                registry, props, new DeferXEventCodec(), null);
    }

    private static DataSource newStubMySqlDataSource(
            UUID taskId, String eventType, String payload, short status, UUID token, int attempts, int maxAttempts) {
        return newStubMySqlDataSource(taskId, eventType, payload, status, token, attempts, maxAttempts, FUTURE_LITERAL);
    }

    private static DataSource newStubMySqlDataSource(
            UUID taskId, String eventType, String payload, short status, UUID token,
            int attempts, int maxAttempts, String leaseUntil) {
        Connection conn = (Connection) Proxy.newProxyInstance(
                Connection.class.getClassLoader(),
                new Class<?>[]{Connection.class},
                (p, m, a) -> switch (m.getName()) {
                    case "createStatement" -> newStatementProxy();
                    case "prepareStatement" -> newPreparedStatementProxy(
                            String.valueOf(a[0]), taskId, eventType, payload, status, token,
                            attempts, maxAttempts, leaseUntil);
                    case "getAutoCommit" -> true;
                    case "isClosed" -> false;
                    case "close", "commit", "rollback", "setAutoCommit" -> null;
                    default -> defaultReturn(m.getReturnType());
                });
        return (DataSource) Proxy.newProxyInstance(
                DataSource.class.getClassLoader(),
                new Class<?>[]{DataSource.class},
                (p, m, a) -> switch (m.getName()) {
                    case "getConnection" -> conn;
                    case "hashCode" -> System.identityHashCode(p);
                    case "equals" -> p == a[0];
                    default -> defaultReturn(m.getReturnType());
                });
    }

    private static Statement newStatementProxy() {
        return (Statement) Proxy.newProxyInstance(
                Statement.class.getClassLoader(),
                new Class<?>[]{Statement.class},
                (p, m, a) -> switch (m.getName()) {
                    case "executeQuery" -> {
                        String sql = String.valueOf(a[0]).toUpperCase(Locale.ROOT);
                        yield sql.contains("UTC_TIMESTAMP") ? singleNowResultSet() : emptyResultSet();
                    }
                    case "close" -> null;
                    case "isClosed" -> false;
                    default -> defaultReturn(m.getReturnType());
                });
    }

    private static PreparedStatement newPreparedStatementProxy(
            String sql, UUID taskId, String eventType, String payload,
            short status, UUID token, int attempts, int maxAttempts, String leaseUntil) {
        String upper = sql.toUpperCase(Locale.ROOT);
        AtomicBoolean returned = new AtomicBoolean(false);
        return (PreparedStatement) Proxy.newProxyInstance(
                PreparedStatement.class.getClassLoader(),
                new Class<?>[]{PreparedStatement.class},
                (p, m, a) -> switch (m.getName()) {
                    case "executeQuery" -> upper.contains("FOR UPDATE")
                            ? lockedRowResultSet(taskId, eventType, payload, status, token,
                                    attempts, maxAttempts, leaseUntil, returned)
                            : emptyResultSet();
                    case "executeUpdate" -> 1;
                    case "close" -> null;
                    case "isClosed" -> false;
                    default -> defaultReturn(m.getReturnType());
                });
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
                });
    }

    private static ResultSet lockedRowResultSet(
            UUID taskId, String eventType, String payload, short status,
            UUID token, int attempts, int maxAttempts, String leaseUntil, AtomicBoolean returned) {
        return (ResultSet) Proxy.newProxyInstance(
                ResultSet.class.getClassLoader(),
                new Class<?>[]{ResultSet.class},
                (p, m, a) -> switch (m.getName()) {
                    case "next" -> returned.compareAndSet(false, true);
                    case "getBytes" -> switch (String.valueOf(a[0])) {
                        case "id" -> uuidToBytes(taskId);
                        case "event_type" -> eventType.getBytes(StandardCharsets.UTF_8);
                        case "claim_token" -> token == null ? null : uuidToBytes(token);
                        default -> null;
                    };
                    case "getString" -> switch (String.valueOf(a[0])) {
                        case "payload" -> payload;
                        case "scheduled_at", "execute_at" -> PAST_LITERAL;
                        case "lease_until" -> leaseUntil;
                        default -> null;
                    };
                    case "getShort" -> status;
                    case "getInt" -> "attempts".equals(String.valueOf(a[0])) ? attempts : maxAttempts;
                    case "close" -> null;
                    default -> defaultReturn(m.getReturnType());
                });
    }

    private static ResultSet emptyResultSet() {
        return (ResultSet) Proxy.newProxyInstance(
                ResultSet.class.getClassLoader(),
                new Class<?>[]{ResultSet.class},
                (p, m, a) -> switch (m.getName()) {
                    case "next", "isClosed" -> false;
                    case "close" -> null;
                    default -> defaultReturn(m.getReturnType());
                });
    }

    private static byte[] uuidToBytes(UUID uuid) {
        ByteBuffer buf = ByteBuffer.allocate(16);
        buf.putLong(uuid.getMostSignificantBits());
        buf.putLong(uuid.getLeastSignificantBits());
        return buf.array();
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
}
