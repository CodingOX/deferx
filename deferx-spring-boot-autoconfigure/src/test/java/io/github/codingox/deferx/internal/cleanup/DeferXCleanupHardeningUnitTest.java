package io.github.codingox.deferx.internal.cleanup;

import io.github.codingox.deferx.autoconfigure.DeferXProperties;
import io.github.codingox.deferx.internal.jdbc.DeferXDatabaseDialect;
import io.github.codingox.deferx.internal.jdbc.DeferXDbTimeouts;
import io.github.codingox.deferx.internal.jdbc.DeferXJdbcResources;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;

import javax.sql.DataSource;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Locale;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 针对 P1-3（默认清理器取时、候选查询与分批删除施加有限 SQL/锁等待超时）的 L1 单元测试。
 *
 * @author CodingOX
 * @since 2026-12-28
 */
class DeferXCleanupHardeningUnitTest {

    private static final Instant FIXED_DB_NOW = Instant.parse("2026-12-28T02:00:00.123Z");

    @Test
    void shouldApplyBoundedQueryTimeoutAndPostgresLocalLockTimeoutDuringCleanup() {
        UUID candidateId = UUID.randomUUID();
        List<Integer> statementTimeouts = new CopyOnWriteArrayList<>();
        List<String> executedSqls = new CopyOnWriteArrayList<>();
        AtomicBoolean returnedOnce = new AtomicBoolean(false);
        AtomicInteger txBegins = new AtomicInteger();
        AtomicInteger txCommits = new AtomicInteger();

        DataSource ds = (DataSource) Proxy.newProxyInstance(
                DataSource.class.getClassLoader(),
                new Class<?>[]{DataSource.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "getConnection" -> newPostgresConnection(
                            candidateId, statementTimeouts, executedSqls, returnedOnce, txBegins, txCommits);
                    case "toString" -> "CleanupPgTimeoutStubDs";
                    case "hashCode" -> System.identityHashCode(proxy);
                    case "equals" -> proxy == args[0];
                    default -> defaultReturn(method.getReturnType());
                });

        DataSourceTransactionManager tm = new DataSourceTransactionManager(ds);
        DeferXJdbcResources resources = new DeferXJdbcResources(
                "cleanupPgDs", ds, ds, "cleanupPgTm", tm, DeferXDatabaseDialect.POSTGRESQL);
        DeferXProperties props = new DeferXProperties();
        props.getCleanup().setEnabled(true);
        props.getCleanup().setSuccessRetention(Duration.ofDays(7));
        props.getCleanup().setCancelledRetention(Duration.ofDays(7));
        props.getCleanup().setFailedRetention("never");

        DeferXCleanup cleanup = new DeferXCleanup(resources, props);
        int deleted = cleanup.runOnce();

        assertThat(deleted).isEqualTo(1);
        assertThat(txBegins.get())
                .as("JdbcCleanupTaskStore 必须通过 REQUIRES_NEW 独立短事务执行终态删除")
                .isEqualTo(1);
        assertThat(txCommits.get()).isEqualTo(1);
        assertThat(statementTimeouts)
                .as("清理器取时、候选查询及删除语句均必须设置有限 queryTimeout")
                .isNotEmpty()
                .allSatisfy(sec -> assertThat(sec).isGreaterThan(0)
                        .isLessThanOrEqualTo(DeferXDbTimeouts.defaults().txTimeoutSeconds()));
        assertThat(executedSqls)
                .as("PostgreSQL 清理删除短事务必须设置事务级 lock_timeout 与 statement_timeout")
                .anyMatch(sql -> sql.contains("set_config('lock_timeout'")
                        && sql.contains("set_config('statement_timeout'"));
    }

    private static Connection newPostgresConnection(
            UUID candidateId,
            List<Integer> statementTimeouts,
            List<String> executedSqls,
            AtomicBoolean returnedOnce,
            AtomicInteger txBegins,
            AtomicInteger txCommits) {
        boolean[] autoCommit = {true};
        boolean[] closed = {false};
        return (Connection) Proxy.newProxyInstance(
                Connection.class.getClassLoader(),
                new Class<?>[]{Connection.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "createStatement" -> (Statement) Proxy.newProxyInstance(
                            Statement.class.getClassLoader(),
                            new Class<?>[]{Statement.class},
                            (sp, sm, sa) -> switch (sm.getName()) {
                                case "setQueryTimeout" -> {
                                    statementTimeouts.add((Integer) sa[0]);
                                    yield null;
                                }
                                case "executeQuery" -> {
                                    String sql = String.valueOf(sa[0]);
                                    executedSqls.add(sql);
                                    if (sql.contains("set_config('lock_timeout'")) {
                                        yield twoStringsResultSet("5s", "10s");
                                    }
                                    yield nowResultSet();
                                }
                                case "close" -> null;
                                case "isClosed" -> false;
                                default -> defaultReturn(sm.getReturnType());
                            });
                    case "prepareStatement" -> {
                        String sql = String.valueOf(args[0]);
                        executedSqls.add(sql);
                        String upper = sql.toUpperCase(Locale.ROOT);
                        yield (PreparedStatement) Proxy.newProxyInstance(
                                PreparedStatement.class.getClassLoader(),
                                new Class<?>[]{PreparedStatement.class},
                                (pp, pm, pa) -> switch (pm.getName()) {
                                    case "setQueryTimeout" -> {
                                        statementTimeouts.add((Integer) pa[0]);
                                        yield null;
                                    }
                                    case "executeQuery" -> {
                                        if (upper.startsWith("SELECT ID FROM DEFERX_TASK")
                                                && returnedOnce.compareAndSet(false, true)) {
                                            yield singleUuidResultSet(candidateId);
                                        }
                                        yield emptyResultSet();
                                    }
                                    case "executeUpdate" -> 1;
                                    case "close" -> null;
                                    case "isClosed" -> false;
                                    default -> defaultReturn(pm.getReturnType());
                                });
                    }
                    case "getAutoCommit" -> autoCommit[0];
                    case "setAutoCommit" -> {
                        boolean next = (Boolean) args[0];
                        if (autoCommit[0] && !next) {
                            txBegins.incrementAndGet();
                        }
                        autoCommit[0] = next;
                        yield null;
                    }
                    case "isClosed" -> closed[0];
                    case "close" -> {
                        closed[0] = true;
                        yield null;
                    }
                    case "commit" -> {
                        txCommits.incrementAndGet();
                        yield null;
                    }
                    case "rollback" -> null;
                    default -> defaultReturn(method.getReturnType());
                });
    }

    private static ResultSet nowResultSet() {
        boolean[] moved = {false};
        return (ResultSet) Proxy.newProxyInstance(
                ResultSet.class.getClassLoader(),
                new Class<?>[]{ResultSet.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "next" -> !moved[0] && (moved[0] = true);
                    case "getObject" -> OffsetDateTime.ofInstant(FIXED_DB_NOW, ZoneOffset.UTC);
                    case "close" -> null;
                    default -> defaultReturn(method.getReturnType());
                });
    }

    private static ResultSet twoStringsResultSet(String first, String second) {
        boolean[] moved = {false};
        return (ResultSet) Proxy.newProxyInstance(
                ResultSet.class.getClassLoader(),
                new Class<?>[]{ResultSet.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "next" -> !moved[0] && (moved[0] = true);
                    case "getString" -> ((Integer) args[0]) == 1 ? first : second;
                    case "close" -> null;
                    default -> defaultReturn(method.getReturnType());
                });
    }

    private static ResultSet singleUuidResultSet(UUID id) {
        boolean[] moved = {false};
        return (ResultSet) Proxy.newProxyInstance(
                ResultSet.class.getClassLoader(),
                new Class<?>[]{ResultSet.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "next" -> !moved[0] && (moved[0] = true);
                    case "getObject" -> id;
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
