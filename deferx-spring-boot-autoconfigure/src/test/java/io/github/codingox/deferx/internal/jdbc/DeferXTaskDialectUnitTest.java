package io.github.codingox.deferx.internal.jdbc;

import org.junit.jupiter.api.Test;

import javax.sql.DataSource;
import java.lang.reflect.Proxy;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@link DeferXTaskDialect} 双库方言行为 L1 单元测试：
 * 覆盖 UUID/Instant 读写绑定、DB 时间查询、会话/事务超时控制与恢复、活跃唯一键冲突插入、
 * MySQL {@code MAX_EXECUTION_TIME} 提示及具名方言 SQL 差异。
 *
 * @author CodingOX
 * @since 2026-12-28
 */
class DeferXTaskDialectUnitTest {

    @Test
    void shouldBindAndReadUuidAndInstantDifferentlyPerDialectIncludingNullAndYear1000Boundary() throws Exception {
        UUID taskId = UUID.fromString("01941234-5678-7abc-8def-0123456789ab");
        Instant boundary = Instant.parse("1000-01-01T00:00:00.123Z");

        DeferXTaskDialect mysql = DeferXTaskDialect.forDialect(DeferXDatabaseDialect.MYSQL, 10_000L);
        DeferXTaskDialect pg = DeferXTaskDialect.forDialect(DeferXDatabaseDialect.POSTGRESQL, 10_000L);

        // 1. MySQL 写入绑定：BINARY(16) + UTC 字面量 + NULL 类型
        Map<Integer, Object> mysqlBound = new HashMap<>();
        Map<Integer, Integer> mysqlNulls = new HashMap<>();
        PreparedStatement mysqlPs = recordingPreparedStatement(mysqlBound, mysqlNulls);
        mysql.bindUuid(mysqlPs, 1, taskId);
        mysql.bindUuid(mysqlPs, 2, null);
        mysql.bindInstant(mysqlPs, 3, boundary);
        mysql.bindInstant(mysqlPs, 4, null);

        byte[] expectedBytes = ByteBuffer.allocate(16)
                .putLong(taskId.getMostSignificantBits())
                .putLong(taskId.getLeastSignificantBits())
                .array();
        assertThat((byte[]) mysqlBound.get(1)).isEqualTo(expectedBytes);
        assertThat(mysqlNulls.get(2)).isEqualTo(Types.BINARY);
        assertThat(mysqlBound.get(3)).isEqualTo("1000-01-01 00:00:00.123");
        assertThat(mysqlNulls.get(4)).isEqualTo(Types.VARCHAR);

        // 2. MySQL 读回：BINARY(16) + DATE_FORMAT 6 位微秒串 + null
        ResultSet mysqlRs = (ResultSet) Proxy.newProxyInstance(
                ResultSet.class.getClassLoader(),
                new Class<?>[]{ResultSet.class},
                (p, m, a) -> switch (m.getName()) {
                    case "getBytes" -> (a[0].equals(1) || "id".equals(a[0])) ? expectedBytes : null;
                    case "getString" -> "scheduled_at".equals(a[0]) ? "1000-01-01T00:00:00.123000" : null;
                    default -> defaultReturn(m.getReturnType());
                });
        assertThat(mysql.readUuid(mysqlRs, 1)).isEqualTo(taskId);
        assertThat(mysql.readUuid(mysqlRs, "id")).isEqualTo(taskId);
        assertThat(mysql.readUuid(mysqlRs, "claim_token")).isNull();
        assertThat(mysql.readInstant(mysqlRs, "scheduled_at")).isEqualTo(boundary);
        assertThat(mysql.readInstant(mysqlRs, "finished_at")).isNull();

        // 3. PostgreSQL 写入绑定：原生 UUID / OffsetDateTime + NULL 类型
        Map<Integer, Object> pgBound = new HashMap<>();
        Map<Integer, Integer> pgNulls = new HashMap<>();
        PreparedStatement pgPs = recordingPreparedStatement(pgBound, pgNulls);
        pg.bindUuid(pgPs, 1, taskId);
        pg.bindUuid(pgPs, 2, null);
        pg.bindInstant(pgPs, 3, boundary);
        pg.bindInstant(pgPs, 4, null);

        assertThat(pgBound.get(1)).isEqualTo(taskId);
        assertThat(pgNulls.get(2)).isEqualTo(Types.OTHER);
        assertThat(pgBound.get(3)).isEqualTo(OffsetDateTime.ofInstant(boundary, ZoneOffset.UTC));
        assertThat(pgNulls.get(4)).isEqualTo(Types.TIMESTAMP_WITH_TIMEZONE);

        // 4. PostgreSQL 读回：原生 UUID / OffsetDateTime + null
        ResultSet pgRs = (ResultSet) Proxy.newProxyInstance(
                ResultSet.class.getClassLoader(),
                new Class<?>[]{ResultSet.class},
                (p, m, a) -> switch (m.getName()) {
                    case "getObject" -> {
                        if (a[0].equals(1) || "id".equals(a[0])) {
                            yield taskId;
                        }
                        if ("scheduled_at".equals(a[0])) {
                            yield OffsetDateTime.ofInstant(boundary, ZoneOffset.UTC);
                        }
                        yield null;
                    }
                    default -> defaultReturn(m.getReturnType());
                });
        assertThat(pg.readUuid(pgRs, 1)).isEqualTo(taskId);
        assertThat(pg.readUuid(pgRs, "id")).isEqualTo(taskId);
        assertThat(pg.readUuid(pgRs, "claim_token")).isNull();
        assertThat(pg.readInstant(pgRs, "scheduled_at")).isEqualTo(boundary);
        assertThat(pg.readInstant(pgRs, "finished_at")).isNull();
    }

    @Test
    void shouldQueryDbNowAndInvokeTimeoutConfiguratorPerDialect() throws Exception {
        Instant expected = Instant.parse("2026-12-28T06:30:45.789Z");

        AtomicReference<String> mysqlSql = new AtomicReference<>();
        AtomicInteger mysqlConfigCount = new AtomicInteger();
        Connection mysqlConn = singleStatementConnection(sql -> {
            mysqlSql.set(sql);
            return singleRowResultSet("2026-12-28T06:30:45.789000", null);
        });
        DeferXTaskDialect mysql = DeferXTaskDialect.forDialect(DeferXDatabaseDialect.MYSQL, 5_000L);
        Instant mysqlNow = mysql.queryDbNow(mysqlConn, stmt -> mysqlConfigCount.incrementAndGet());
        assertThat(mysqlNow).isEqualTo(expected);
        assertThat(mysqlSql.get()).contains("UTC_TIMESTAMP(3)");
        assertThat(mysqlConfigCount.get()).isEqualTo(1);

        AtomicReference<String> pgSql = new AtomicReference<>();
        AtomicInteger pgConfigCount = new AtomicInteger();
        Connection pgConn = singleStatementConnection(sql -> {
            pgSql.set(sql);
            return singleRowResultSet(null, OffsetDateTime.ofInstant(expected, ZoneOffset.UTC));
        });
        DeferXTaskDialect pg = DeferXTaskDialect.forDialect(DeferXDatabaseDialect.POSTGRESQL, 5_000L);
        Instant pgNow = pg.queryDbNow(pgConn, stmt -> pgConfigCount.incrementAndGet());
        assertThat(pgNow).isEqualTo(expected);
        assertThat(pgSql.get()).contains("clock_timestamp()");
        assertThat(pgConfigCount.get()).isEqualTo(1);
    }

    @Test
    void shouldTightenAndRestoreMySqlLockWaitAndRespectExistingTighterValue() throws Exception {
        DeferXDbTimeouts timeouts = new DeferXDbTimeouts(
                Duration.ofSeconds(5), Duration.ofSeconds(10), Duration.ofSeconds(15));
        DeferXTaskDialect mysql = DeferXTaskDialect.forDialect(DeferXDatabaseDialect.MYSQL, 10_000L);
        DeferXDbTimeouts.ConnectionTimeoutInfo connInfo =
                new DeferXDbTimeouts.ConnectionTimeoutInfo(30_000L, "test-pool");

        // 1. 原会话值 50s > 5s：收紧至 5s，close() 时恢复为 50s（幂等只恢复一次）
        List<String> executed1 = new ArrayList<>();
        AtomicBoolean released1 = new AtomicBoolean(false);
        Connection conn1 = mySqlSessionTimeoutConnection(50L, executed1, null, released1);
        DataSource ds1 = stubDataSource(conn1);

        DeferXTaskRepository.TxTimeoutScope scope1 = mysql.applyWorkerTxTimeouts(
                ds1, conn1, timeouts, connInfo, stmt -> {});
        assertThat(scope1.snapshot().lockWaitTimeoutMillis()).isEqualTo(5_000L);
        assertThat(scope1.snapshot().lockWaitTimeoutSource()).isEqualTo("mysql.session(innodb_lock_wait_timeout)");
        assertThat(executed1).containsExactly(
                "SELECT @@SESSION.innodb_lock_wait_timeout",
                "SET SESSION innodb_lock_wait_timeout = 5");

        scope1.close();
        scope1.close(); // 幂等
        assertThat(executed1).containsExactly(
                "SELECT @@SESSION.innodb_lock_wait_timeout",
                "SET SESSION innodb_lock_wait_timeout = 5",
                "SET SESSION innodb_lock_wait_timeout = 50");
        assertThat(released1.get()).isTrue();

        // 2. 原会话值 2s <= 5s：尊重更紧值，不修改也不恢复
        List<String> executed2 = new ArrayList<>();
        AtomicBoolean released2 = new AtomicBoolean(false);
        Connection conn2 = mySqlSessionTimeoutConnection(2L, executed2, null, released2);
        DataSource ds2 = stubDataSource(conn2);

        try (DeferXTaskRepository.TxTimeoutScope scope2 = mysql.applyWorkerTxTimeouts(
                ds2, conn2, timeouts, connInfo, stmt -> {})) {
            assertThat(scope2.snapshot().lockWaitTimeoutMillis()).isEqualTo(2_000L);
            assertThat(scope2.snapshot().lockWaitTimeoutSource()).isEqualTo("mysql.session(existing-tighter)");
        }
        assertThat(executed2).containsExactly("SELECT @@SESSION.innodb_lock_wait_timeout");
        assertThat(released2.get()).isTrue();

        // 3. SET SESSION 失败时触发恢复，且恢复异常不得覆盖主异常
        SQLException primaryFailure = new SQLException("set session failed", "HY000", 1234);
        List<String> executed3 = new ArrayList<>();
        Connection conn3 = mySqlSessionTimeoutConnection(50L, executed3, primaryFailure, new AtomicBoolean());
        assertThatThrownBy(() -> mysql.applyWorkerTxTimeouts(
                stubDataSource(conn3), conn3, timeouts, connInfo, stmt -> {}))
                .isSameAs(primaryFailure);
        assertThat(executed3).containsExactly(
                "SELECT @@SESSION.innodb_lock_wait_timeout",
                "SET SESSION innodb_lock_wait_timeout = 5",
                "SET SESSION innodb_lock_wait_timeout = 50");
    }

    @Test
    void shouldApplyPostgresLocalTimeoutsAndDistinguishReadOnlySqlSources() throws Exception {
        DeferXDbTimeouts timeouts = new DeferXDbTimeouts(
                Duration.ofSeconds(5), Duration.ofSeconds(10), Duration.ofSeconds(15));
        DeferXTaskDialect pg = DeferXTaskDialect.forDialect(DeferXDatabaseDialect.POSTGRESQL, 10_000L);
        DeferXTaskDialect mysql = DeferXTaskDialect.forDialect(DeferXDatabaseDialect.MYSQL, 10_000L);

        assertThat(mysql.readOnlySqlTimeoutSource()).isEqualTo("jdbc.queryTimeout+mysql.MAX_EXECUTION_TIME");
        assertThat(pg.readOnlySqlTimeoutSource()).isEqualTo("jdbc.queryTimeout");

        AtomicReference<String> executedSql = new AtomicReference<>();
        Connection conn = (Connection) Proxy.newProxyInstance(
                Connection.class.getClassLoader(),
                new Class<?>[]{Connection.class},
                (p, m, a) -> switch (m.getName()) {
                    case "createStatement" -> (Statement) Proxy.newProxyInstance(
                            Statement.class.getClassLoader(),
                            new Class<?>[]{Statement.class},
                            (sp, sm, sa) -> switch (sm.getName()) {
                                case "executeQuery" -> {
                                    executedSql.set((String) sa[0]);
                                    yield twoStringsResultSet("3s", "8500ms");
                                }
                                case "close" -> null;
                                default -> defaultReturn(sm.getReturnType());
                            });
                    case "close" -> null;
                    default -> defaultReturn(m.getReturnType());
                });

        DeferXDbTimeouts.ConnectionTimeoutInfo connInfo =
                new DeferXDbTimeouts.ConnectionTimeoutInfo(30_000L, "pg-pool");
        try (DeferXTaskRepository.TxTimeoutScope scope = pg.applyWorkerTxTimeouts(
                stubDataSource(conn), conn, timeouts, connInfo, stmt -> {})) {
            assertThat(executedSql.get())
                    .contains("set_config('lock_timeout'")
                    .contains("set_config('statement_timeout'")
                    .contains(", true)");
            assertThat(scope.snapshot().lockWaitTimeoutMillis()).isEqualTo(3_000L);
            assertThat(scope.snapshot().lockWaitTimeoutSource()).isEqualTo("pg.set_config(lock_timeout,local)");
            assertThat(scope.snapshot().sqlTimeoutMillis()).isEqualTo(8_500L);
            assertThat(scope.snapshot().sqlTimeoutSource()).isEqualTo("pg.set_config(statement_timeout,local)");
        }
    }

    @Test
    void shouldHandleActiveKeyConflictDifferentlyInInsertPendingTask() throws Exception {
        UUID taskId = UUID.randomUUID();
        byte[] eventType = "ORDER_TIMEOUT".getBytes(StandardCharsets.UTF_8);
        byte[] activeKey = "ord-1".getBytes(StandardCharsets.UTF_8);
        Instant now = Instant.parse("2026-12-28T07:00:00.000Z");

        // 1. PostgreSQL：有 activeKey 走 ON CONFLICT DO NOTHING；无 activeKey 走普通 INSERT
        DeferXTaskDialect pg = DeferXTaskDialect.forDialect(DeferXDatabaseDialect.POSTGRESQL, 10_000L);
        AtomicReference<String> pgCapturedSql = new AtomicReference<>();

        Connection pgConflictConn = insertConnection(pgCapturedSql, 0, null);
        boolean pgKeyedConflict = pg.insertPendingTask(
                pgConflictConn, taskId, eventType, "ord-1", activeKey, "{}", null, now, 3, now, stmt -> {});
        assertThat(pgKeyedConflict).isFalse();
        assertThat(pgCapturedSql.get()).contains("ON CONFLICT (event_type, active_key) DO NOTHING");

        Connection pgKeylessConn = insertConnection(pgCapturedSql, 1, null);
        boolean pgKeylessInserted = pg.insertPendingTask(
                pgKeylessConn, taskId, eventType, null, null, "{}", null, now, 3, now, stmt -> {});
        assertThat(pgKeylessInserted).isTrue();
        assertThat(pgCapturedSql.get()).doesNotContain("ON CONFLICT");

        // 2. MySQL：有 activeKey 且命中 uk_deferx_task_active 返回 false；主键冲突仍抛出
        DeferXTaskDialect mysql = DeferXTaskDialect.forDialect(DeferXDatabaseDialect.MYSQL, 10_000L);
        AtomicReference<String> mysqlCapturedSql = new AtomicReference<>();
        SQLException activeDup = new SQLException(
                "Duplicate entry 'x' for key 'deferx_task.uk_deferx_task_active'", "23000", 1062);
        Connection mysqlDupConn = insertConnection(mysqlCapturedSql, 0, activeDup);
        boolean mysqlKeyedConflict = mysql.insertPendingTask(
                mysqlDupConn, taskId, eventType, "ord-1", activeKey, "{}", null, now, 3, now, stmt -> {});
        assertThat(mysqlKeyedConflict).isFalse();
        assertThat(mysqlCapturedSql.get()).contains("`status`").doesNotContain("ON CONFLICT");

        SQLException pkDup = new SQLException("Duplicate entry 'x' for key 'PRIMARY'", "23000", 1062);
        Connection mysqlPkConn = insertConnection(mysqlCapturedSql, 0, pkDup);
        assertThatThrownBy(() -> mysql.insertPendingTask(
                mysqlPkConn, taskId, eventType, "ord-1", activeKey, "{}", null, now, 3, now, stmt -> {}))
                .isSameAs(pkDup);
    }

    @Test
    void shouldInjectMysqlMaxExecutionTimeOnlyOnScanQueriesAndBuildDeleteFinishedSql() {
        DeferXTaskDialect mysql = DeferXTaskDialect.forDialect(DeferXDatabaseDialect.MYSQL, 7_500L);
        DeferXTaskDialect pg = DeferXTaskDialect.forDialect(DeferXDatabaseDialect.POSTGRESQL, 7_500L);

        assertThat(mysql.listDueSql()).startsWith("SELECT /*+ MAX_EXECUTION_TIME(7500) */ id FROM deferx_task");
        assertThat(mysql.listExpiredProcessingSql())
                .startsWith("SELECT /*+ MAX_EXECUTION_TIME(7500) */ id FROM deferx_task");
        assertThat(mysql.listFinishedSql()).startsWith("SELECT /*+ MAX_EXECUTION_TIME(7500) */ id FROM deferx_task");
        assertThat(mysql.lockByIdForUpdateSql()).doesNotContain("MAX_EXECUTION_TIME");

        assertThat(pg.listDueSql()).doesNotContain("MAX_EXECUTION_TIME").contains("status = 0");
        assertThat(pg.listExpiredProcessingSql()).doesNotContain("MAX_EXECUTION_TIME").contains("status = 1");
        assertThat(pg.listFinishedSql()).doesNotContain("MAX_EXECUTION_TIME").contains("status = ?");

        assertThat(mysql.buildDeleteFinishedSql(3))
                .isEqualTo("DELETE FROM deferx_task WHERE id IN (?,?,?) AND `status` = ? "
                        + "AND finished_at IS NOT NULL AND finished_at < ?");
        assertThat(pg.buildDeleteFinishedSql(2))
                .isEqualTo("DELETE FROM deferx_task WHERE id IN (?,?) AND status = ? "
                        + "AND finished_at IS NOT NULL AND finished_at < ?");
    }

    // ==================== 测试桩工具 ====================

    @FunctionalInterface
    private interface SqlQueryStub {
        ResultSet execute(String sql) throws SQLException;
    }

    private static PreparedStatement recordingPreparedStatement(
            Map<Integer, Object> bound, Map<Integer, Integer> nulls) {
        return (PreparedStatement) Proxy.newProxyInstance(
                PreparedStatement.class.getClassLoader(),
                new Class<?>[]{PreparedStatement.class},
                (p, m, a) -> switch (m.getName()) {
                    case "setBytes", "setString", "setObject", "setInt", "setShort" -> {
                        bound.put((Integer) a[0], a[1]);
                        yield null;
                    }
                    case "setNull" -> {
                        nulls.put((Integer) a[0], (Integer) a[1]);
                        yield null;
                    }
                    case "close" -> null;
                    default -> defaultReturn(m.getReturnType());
                });
    }

    private static Connection singleStatementConnection(SqlQueryStub stub) {
        return (Connection) Proxy.newProxyInstance(
                Connection.class.getClassLoader(),
                new Class<?>[]{Connection.class},
                (p, m, a) -> switch (m.getName()) {
                    case "createStatement" -> (Statement) Proxy.newProxyInstance(
                            Statement.class.getClassLoader(),
                            new Class<?>[]{Statement.class},
                            (sp, sm, sa) -> switch (sm.getName()) {
                                case "executeQuery" -> stub.execute((String) sa[0]);
                                case "close" -> null;
                                default -> defaultReturn(sm.getReturnType());
                            });
                    case "close" -> null;
                    default -> defaultReturn(m.getReturnType());
                });
    }

    private static Connection mySqlSessionTimeoutConnection(
            long currentLockWaitSec,
            List<String> executedSqls,
            SQLException setSessionFailure,
            AtomicBoolean closed) {
        return (Connection) Proxy.newProxyInstance(
                Connection.class.getClassLoader(),
                new Class<?>[]{Connection.class},
                (p, m, a) -> switch (m.getName()) {
                    case "createStatement" -> (Statement) Proxy.newProxyInstance(
                            Statement.class.getClassLoader(),
                            new Class<?>[]{Statement.class},
                            (sp, sm, sa) -> switch (sm.getName()) {
                                case "executeQuery" -> {
                                    executedSqls.add((String) sa[0]);
                                    yield singleLongResultSet(currentLockWaitSec);
                                }
                                case "execute" -> {
                                    String sql = (String) sa[0];
                                    executedSqls.add(sql);
                                    if (setSessionFailure != null && sql.contains("= 5")) {
                                        throw setSessionFailure;
                                    }
                                    if (setSessionFailure != null && sql.contains("= 50")) {
                                        throw new SQLException("restore also failed", "HY000", 5678);
                                    }
                                    yield false;
                                }
                                case "close" -> null;
                                default -> defaultReturn(sm.getReturnType());
                            });
                    case "isClosed" -> closed.get();
                    case "close" -> {
                        closed.set(true);
                        yield null;
                    }
                    default -> defaultReturn(m.getReturnType());
                });
    }

    private static Connection insertConnection(
            AtomicReference<String> capturedSql, int updateCount, SQLException failure) {
        return (Connection) Proxy.newProxyInstance(
                Connection.class.getClassLoader(),
                new Class<?>[]{Connection.class},
                (p, m, a) -> switch (m.getName()) {
                    case "prepareStatement" -> {
                        capturedSql.set((String) a[0]);
                        yield (PreparedStatement) Proxy.newProxyInstance(
                                PreparedStatement.class.getClassLoader(),
                                new Class<?>[]{PreparedStatement.class},
                                (pp, pm, pa) -> switch (pm.getName()) {
                                    case "executeUpdate" -> {
                                        if (failure != null) {
                                            throw failure;
                                        }
                                        yield updateCount;
                                    }
                                    case "close" -> null;
                                    default -> defaultReturn(pm.getReturnType());
                                });
                    }
                    case "close" -> null;
                    default -> defaultReturn(m.getReturnType());
                });
    }

    private static DataSource stubDataSource(Connection connection) {
        return (DataSource) Proxy.newProxyInstance(
                DataSource.class.getClassLoader(),
                new Class<?>[]{DataSource.class},
                (p, m, a) -> switch (m.getName()) {
                    case "getConnection" -> connection;
                    case "toString" -> "DialectStubDs";
                    case "hashCode" -> System.identityHashCode(p);
                    case "equals" -> p == a[0];
                    default -> defaultReturn(m.getReturnType());
                });
    }

    private static ResultSet singleRowResultSet(String stringVal, Object objectVal) {
        boolean[] moved = {false};
        return (ResultSet) Proxy.newProxyInstance(
                ResultSet.class.getClassLoader(),
                new Class<?>[]{ResultSet.class},
                (p, m, a) -> switch (m.getName()) {
                    case "next" -> !moved[0] && (moved[0] = true);
                    case "getString" -> stringVal;
                    case "getObject" -> objectVal;
                    case "close" -> null;
                    default -> defaultReturn(m.getReturnType());
                });
    }

    private static ResultSet singleLongResultSet(long value) {
        boolean[] moved = {false};
        return (ResultSet) Proxy.newProxyInstance(
                ResultSet.class.getClassLoader(),
                new Class<?>[]{ResultSet.class},
                (p, m, a) -> switch (m.getName()) {
                    case "next" -> !moved[0] && (moved[0] = true);
                    case "getLong" -> value;
                    case "close" -> null;
                    default -> defaultReturn(m.getReturnType());
                });
    }

    private static ResultSet twoStringsResultSet(String first, String second) {
        boolean[] moved = {false};
        return (ResultSet) Proxy.newProxyInstance(
                ResultSet.class.getClassLoader(),
                new Class<?>[]{ResultSet.class},
                (p, m, a) -> switch (m.getName()) {
                    case "next" -> !moved[0] && (moved[0] = true);
                    case "getString" -> ((Integer) a[0]) == 1 ? first : second;
                    case "close" -> null;
                    default -> defaultReturn(m.getReturnType());
                });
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
}
