package io.github.codingox.deferx.scheduler.support;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Types;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.UUID;

/**
 * 工单 #12 清理容器测试夹具：按方言写入语义一致的 deferx_task 行。
 *
 * @author CodingOX
 * @since 2026-12-24
 */
public final class CleanupFixtureWriter {

    public enum Dialect {
        MYSQL,
        POSTGRES
    }

    private static final DateTimeFormatter MYSQL_UTC =
            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS").withZone(ZoneOffset.UTC);
    private static final byte[] DEFAULT_EVENT_TYPE = "CLEANUP_PROBE".getBytes(StandardCharsets.UTF_8);

    private CleanupFixtureWriter() {
    }

    public static void insert(
            Connection conn,
            Dialect dialect,
            UUID id,
            short status,
            Instant scheduledAt,
            Instant finishedAt,
            int attempts,
            UUID claimToken) throws SQLException {
        insert(conn, dialect, id, "CLEANUP_PROBE", null, status, scheduledAt, finishedAt, attempts, claimToken);
    }

    public static void insert(
            Connection conn,
            Dialect dialect,
            UUID id,
            short status,
            Instant scheduledAt,
            Instant finishedAt,
            int attempts) throws SQLException {
        insert(conn, dialect, id, status, scheduledAt, finishedAt, attempts, null);
    }

    public static void insert(
            Connection conn,
            Dialect dialect,
            UUID id,
            String eventType,
            String businessKey,
            short status,
            Instant scheduledAt,
            Instant finishedAt,
            int attempts,
            UUID claimToken) throws SQLException {
        byte[] eventTypeBytes = eventType == null ? DEFAULT_EVENT_TYPE : eventType.getBytes(StandardCharsets.UTF_8);
        boolean active = status == 0 || status == 1;
        byte[] activeKey = (active && businessKey != null) ? businessKey.getBytes(StandardCharsets.UTF_8) : null;
        if (dialect == Dialect.MYSQL) {
            insertMysql(conn, id, eventTypeBytes, businessKey, activeKey, status, scheduledAt, finishedAt, attempts, claimToken);
            return;
        }
        insertPostgres(conn, id, eventTypeBytes, businessKey, activeKey, status, scheduledAt, finishedAt, attempts, claimToken);
    }

    private static void insertMysql(
            Connection conn,
            UUID id,
            byte[] eventType,
            String businessKey,
            byte[] activeKey,
            short status,
            Instant scheduledAt,
            Instant finishedAt,
            int attempts,
            UUID claimToken) throws SQLException {
        String sql = """
                INSERT INTO deferx_task (
                    id, event_type, business_key, active_key, payload, remark,
                    `status`, scheduled_at, execute_at, attempts, max_attempts,
                    claim_token, claimed_at, lease_until, execution_deadline,
                    last_error, created_at, updated_at, finished_at
                ) VALUES (?, ?, ?, ?, '{}', NULL, ?, ?, ?, ?, 5,
                          ?, ?, ?, ?, NULL, ?, ?, ?)
                """;
        String scheduled = MYSQL_UTC.format(scheduledAt);
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setBytes(1, uuidToBytes(id));
            ps.setBytes(2, eventType);
            bindNullableString(ps, 3, businessKey);
            bindNullableBytes(ps, 4, activeKey);
            ps.setShort(5, status);
            ps.setString(6, scheduled);
            ps.setString(7, scheduled);
            ps.setInt(8, attempts);
            if (claimToken == null) {
                ps.setBytes(9, null);
                ps.setString(10, null);
                ps.setString(11, null);
                ps.setString(12, null);
            } else {
                // 双库统一语义：PROCESSING 必须满足 claimed_at < lease_until <= execution_deadline
                String leaseUntil = MYSQL_UTC.format(scheduledAt.plusSeconds(30));
                String deadline = MYSQL_UTC.format(scheduledAt.plusSeconds(60));
                ps.setBytes(9, uuidToBytes(claimToken));
                ps.setString(10, scheduled);
                ps.setString(11, leaseUntil);
                ps.setString(12, deadline);
            }
            ps.setString(13, scheduled);
            ps.setString(14, scheduled);
            if (finishedAt == null) {
                ps.setString(15, null);
            } else {
                ps.setString(15, MYSQL_UTC.format(finishedAt));
            }
            ps.executeUpdate();
        }
    }

    private static void insertPostgres(
            Connection conn,
            UUID id,
            byte[] eventType,
            String businessKey,
            byte[] activeKey,
            short status,
            Instant scheduledAt,
            Instant finishedAt,
            int attempts,
            UUID claimToken) throws SQLException {
        String sql = """
                INSERT INTO deferx_task (
                    id, event_type, business_key, active_key, payload, remark,
                    status, scheduled_at, execute_at, attempts, max_attempts,
                    claim_token, claimed_at, lease_until, execution_deadline,
                    last_error, created_at, updated_at, finished_at
                ) VALUES (?, ?, ?, ?, '{}', NULL, ?, ?, ?, ?, 5,
                          ?, ?, ?, ?, NULL, ?, ?, ?)
                """;
        OffsetDateTime scheduled = OffsetDateTime.ofInstant(scheduledAt, ZoneOffset.UTC);
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setObject(1, id);
            ps.setBytes(2, eventType);
            bindNullableString(ps, 3, businessKey);
            bindNullableBytes(ps, 4, activeKey);
            ps.setShort(5, status);
            ps.setObject(6, scheduled);
            ps.setObject(7, scheduled);
            ps.setInt(8, attempts);
            if (claimToken == null) {
                ps.setObject(9, null);
                ps.setObject(10, null);
                ps.setObject(11, null);
                ps.setObject(12, null);
            } else {
                // PROCESSING 必须满足 ck_deferx_task_lease：claimed_at < lease_until <= execution_deadline。
                OffsetDateTime leaseUntil = scheduled.plusSeconds(30);
                OffsetDateTime deadline = scheduled.plusSeconds(60);
                ps.setObject(9, claimToken);
                ps.setObject(10, scheduled);
                ps.setObject(11, leaseUntil);
                ps.setObject(12, deadline);
            }
            ps.setObject(13, scheduled);
            ps.setObject(14, scheduled);
            if (finishedAt == null) {
                ps.setObject(15, null);
            } else {
                ps.setObject(15, OffsetDateTime.ofInstant(finishedAt, ZoneOffset.UTC));
            }
            ps.executeUpdate();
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

    public static byte[] uuidToBytes(UUID uuid) {
        ByteBuffer buffer = ByteBuffer.allocate(16);
        buffer.putLong(uuid.getMostSignificantBits());
        buffer.putLong(uuid.getLeastSignificantBits());
        return buffer.array();
    }
}
