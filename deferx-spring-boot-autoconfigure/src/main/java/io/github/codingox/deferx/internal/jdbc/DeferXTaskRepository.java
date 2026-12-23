package io.github.codingox.deferx.internal.jdbc;

import org.springframework.jdbc.CannotGetJdbcConnectionException;
import org.springframework.jdbc.datasource.DataSourceUtils;

import javax.sql.DataSource;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.UUID;

/**
 * {@code deferx_task} 双库持久化访问层（本工单仅实现 DB 取时与新建待执行任务插入）。
 *
 * <p>通过 {@link DataSourceUtils} 获取与释放连接，确保自动加入当前 Spring 同数据源本地事务；
 * MySQL 时间列采用 UTC 字面量格式化绑定与读回，彻底规避 1000-01-01 的 Julian/Gregorian 日历偏移
 * 以及客户端会话时区差异。</p>
 *
 * @author CodingOX
 * @since 2026-12-23
 */
public final class DeferXTaskRepository {

    private static final DateTimeFormatter MYSQL_WRITE_UTC =
            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS").withZone(ZoneOffset.UTC);
    private static final DateTimeFormatter MYSQL_READ_UTC =
            DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSSSSS");

    private static final String MYSQL_NOW_SQL =
            "SELECT DATE_FORMAT(UTC_TIMESTAMP(3), '%Y-%m-%dT%H:%i:%s.%f')";
    private static final String POSTGRES_NOW_SQL =
            "SELECT date_trunc('milliseconds', clock_timestamp())";

    private static final String MYSQL_INSERT_SQL = """
            INSERT INTO deferx_task (
                id, event_type, business_key, active_key, payload, remark,
                `status`, scheduled_at, execute_at, attempts, max_attempts,
                claim_token, claimed_at, lease_until, execution_deadline,
                last_error, created_at, updated_at, finished_at
            ) VALUES (?, ?, ?, ?, ?, ?, 0, ?, ?, 0, ?, NULL, NULL, NULL, NULL, NULL, ?, ?, NULL)
            """;

    // 无业务标识插入绝不走活跃键冲突分支，维持普通 INSERT
    private static final String POSTGRES_INSERT_KEYLESS_SQL = """
            INSERT INTO deferx_task (
                id, event_type, business_key, active_key, payload, remark,
                status, scheduled_at, execute_at, attempts, max_attempts,
                claim_token, claimed_at, lease_until, execution_deadline,
                last_error, created_at, updated_at, finished_at
            ) VALUES (?, ?, ?, ?, ?, ?, 0, ?, ?, 0, ?, NULL, NULL, NULL, NULL, NULL, ?, ?, NULL)
            """;

    // 有业务标识插入仅针对 (event_type, active_key) 定向 ON CONFLICT DO NOTHING，
    // 避免活跃唯一冲突触发 PG 25P02 中止外层事务，同时保留主键冲突/锁超时/死锁原样传播
    private static final String POSTGRES_INSERT_KEYED_SQL = """
            INSERT INTO deferx_task (
                id, event_type, business_key, active_key, payload, remark,
                status, scheduled_at, execute_at, attempts, max_attempts,
                claim_token, claimed_at, lease_until, execution_deadline,
                last_error, created_at, updated_at, finished_at
            ) VALUES (?, ?, ?, ?, ?, ?, 0, ?, ?, 0, ?, NULL, NULL, NULL, NULL, NULL, ?, ?, NULL)
            ON CONFLICT (event_type, active_key) DO NOTHING
            """;

    private final DataSource dataSource;
    private final DeferXDatabaseDialect dialect;

    public DeferXTaskRepository(DeferXJdbcResources resources) {
        // 统一使用事务管理器绑定的 DataSource 引用，确保与 TransactionSynchronizationManager 资源键一致
        this.dataSource = resources.transactionDataSource();
        this.dialect = resources.dialect();
    }

    /**
     * 在当前连接上采样数据库 UTC 毫秒时间。
     */
    public Instant queryDbNow() {
        Connection conn = DataSourceUtils.getConnection(dataSource);
        try {
            if (dialect == DeferXDatabaseDialect.MYSQL) {
                try (Statement stmt = conn.createStatement();
                     ResultSet rs = stmt.executeQuery(MYSQL_NOW_SQL)) {
                    rs.next();
                    return LocalDateTime.parse(rs.getString(1), MYSQL_READ_UTC).toInstant(ZoneOffset.UTC);
                }
            }
            try (Statement stmt = conn.createStatement();
                 ResultSet rs = stmt.executeQuery(POSTGRES_NOW_SQL)) {
                rs.next();
                return rs.getObject(1, OffsetDateTime.class).toInstant();
            }
        } catch (SQLException ex) {
            throw new IllegalStateException("查询数据库 UTC 当前时间失败: " + ex.getMessage(), ex);
        } finally {
            DataSourceUtils.releaseConnection(conn, dataSource);
        }
    }

    /**
     * 插入一条新建的 PENDING 任务行。
     *
     * @return {@code true} 表示写入成功；{@code false} 表示有业务标识且明确命中活跃唯一约束冲突（不抛出异常以保护外层事务）
     */
    public boolean insertPendingTask(
            UUID taskId,
            String eventTypeName,
            String businessKey,
            byte[] activeKey,
            String payload,
            String remark,
            Instant scheduledAt,
            int maxAttempts,
            Instant dbNow) {
        if ((businessKey == null) != (activeKey == null)) {
            throw new IllegalArgumentException("businessKey 与 activeKey 必须同时为空或同时非空");
        }
        byte[] eventTypeBytes = eventTypeName.getBytes(StandardCharsets.UTF_8);
        Connection conn = DataSourceUtils.getConnection(dataSource);
        try {
            if (dialect == DeferXDatabaseDialect.MYSQL) {
                return insertMySql(conn, taskId, eventTypeBytes, businessKey, activeKey, payload, remark,
                        scheduledAt, maxAttempts, dbNow);
            } else {
                return insertPostgres(conn, taskId, eventTypeBytes, businessKey, activeKey, payload, remark,
                        scheduledAt, maxAttempts, dbNow);
            }
        } catch (CannotGetJdbcConnectionException ex) {
            throw ex;
        } catch (SQLException ex) {
            throw new IllegalStateException("写入 deferx_task 失败: " + ex.getMessage(), ex);
        } finally {
            DataSourceUtils.releaseConnection(conn, dataSource);
        }
    }

    private static boolean insertMySql(
            Connection conn,
            UUID taskId,
            byte[] eventTypeBytes,
            String businessKey,
            byte[] activeKey,
            String payload,
            String remark,
            Instant scheduledAt,
            int maxAttempts,
            Instant dbNow) throws SQLException {
        String scheduledLiteral = MYSQL_WRITE_UTC.format(scheduledAt);
        String nowLiteral = MYSQL_WRITE_UTC.format(dbNow);
        try (PreparedStatement ps = conn.prepareStatement(MYSQL_INSERT_SQL)) {
            ps.setBytes(1, uuidToBytes(taskId));
            ps.setBytes(2, eventTypeBytes);
            bindNullableString(ps, 3, businessKey);
            bindNullableBytes(ps, 4, activeKey);
            ps.setString(5, payload);
            bindNullableString(ps, 6, remark);
            ps.setString(7, scheduledLiteral);
            ps.setString(8, scheduledLiteral);
            ps.setInt(9, maxAttempts);
            ps.setString(10, nowLiteral);
            ps.setString(11, nowLiteral);
            ps.executeUpdate();
            return true;
        } catch (SQLException ex) {
            // 仅在有业务标识且明确命中 MySQL 活跃唯一键冲突时返回 false，避免异常离开事务边界污染外层事务
            if (activeKey != null && MySqlActiveKeyConflictClassifier.isActiveKeyConflict(ex)) {
                return false;
            }
            throw ex;
        }
    }

    private static boolean insertPostgres(
            Connection conn,
            UUID taskId,
            byte[] eventTypeBytes,
            String businessKey,
            byte[] activeKey,
            String payload,
            String remark,
            Instant scheduledAt,
            int maxAttempts,
            Instant dbNow) throws SQLException {
        OffsetDateTime scheduledUtc = OffsetDateTime.ofInstant(scheduledAt, ZoneOffset.UTC);
        OffsetDateTime nowUtc = OffsetDateTime.ofInstant(dbNow, ZoneOffset.UTC);
        String sql = activeKey != null ? POSTGRES_INSERT_KEYED_SQL : POSTGRES_INSERT_KEYLESS_SQL;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setObject(1, taskId);
            ps.setBytes(2, eventTypeBytes);
            bindNullableString(ps, 3, businessKey);
            bindNullableBytes(ps, 4, activeKey);
            ps.setString(5, payload);
            bindNullableString(ps, 6, remark);
            ps.setObject(7, scheduledUtc);
            ps.setObject(8, scheduledUtc);
            ps.setInt(9, maxAttempts);
            ps.setObject(10, nowUtc);
            ps.setObject(11, nowUtc);
            return ps.executeUpdate() == 1;
        }
    }

    private static void bindNullableString(PreparedStatement ps, int index, String value) throws SQLException {
        if (value == null) {
            ps.setNull(index, Types.VARCHAR);
        } else {
            ps.setString(index, value);
        }
    }

    private static void bindNullableBytes(PreparedStatement ps, int index, byte[] value) throws SQLException {
        if (value == null) {
            ps.setNull(index, Types.BINARY);
        } else {
            ps.setBytes(index, value);
        }
    }

    private static byte[] uuidToBytes(UUID uuid) {
        ByteBuffer buffer = ByteBuffer.allocate(16);
        buffer.putLong(uuid.getMostSignificantBits());
        buffer.putLong(uuid.getLeastSignificantBits());
        return buffer.array();
    }
}
