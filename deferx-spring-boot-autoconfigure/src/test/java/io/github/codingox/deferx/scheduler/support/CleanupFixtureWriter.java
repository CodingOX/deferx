package io.github.codingox.deferx.scheduler.support;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.UUID;

/**
 * 工单 #12 清理容器测试夹具：按方言写入指定状态与 finished_at 的 deferx_task 行。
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
    private static final byte[] EVENT_TYPE = "CLEANUP_PROBE".getBytes(StandardCharsets.UTF_8);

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
        if (dialect == Dialect.MYSQL) {
            insertMysql(conn, id, status, scheduledAt, finishedAt, attempts, claimToken);
            return;
        }
        insertPostgres(conn, id, status, scheduledAt, finishedAt, attempts, claimToken);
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

    private static void insertMysql(
            Connection conn,
            UUID id,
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
                ) VALUES (?, ?, NULL, NULL, '{}', NULL, ?, ?, ?, ?, 5,
                          ?, ?, NULL, NULL, NULL, ?, ?, ?)
                """;
        String scheduled = MYSQL_UTC.format(scheduledAt);
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setBytes(1, uuidToBytes(id));
            ps.setBytes(2, EVENT_TYPE);
            ps.setShort(3, status);
            ps.setString(4, scheduled);
            ps.setString(5, scheduled);
            ps.setInt(6, attempts);
            if (claimToken == null) {
                ps.setBytes(7, null);
                ps.setString(8, null);
            } else {
                ps.setBytes(7, uuidToBytes(claimToken));
                ps.setString(8, scheduled);
            }
            ps.setString(9, scheduled);
            ps.setString(10, scheduled);
            if (finishedAt == null) {
                ps.setString(11, null);
            } else {
                ps.setString(11, MYSQL_UTC.format(finishedAt));
            }
            ps.executeUpdate();
        }
    }

    private static void insertPostgres(
            Connection conn,
            UUID id,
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
                ) VALUES (?, ?, NULL, NULL, '{}', NULL, ?, ?, ?, ?, 5,
                          ?, ?, ?, ?, NULL, ?, ?, ?)
                """;
        OffsetDateTime scheduled = OffsetDateTime.ofInstant(scheduledAt, ZoneOffset.UTC);
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setObject(1, id);
            ps.setBytes(2, EVENT_TYPE);
            ps.setShort(3, status);
            ps.setObject(4, scheduled);
            ps.setObject(5, scheduled);
            ps.setInt(6, attempts);
            if (claimToken == null) {
                ps.setObject(7, null);
                ps.setObject(8, null);
                ps.setObject(9, null);
                ps.setObject(10, null);
            } else {
                // PROCESSING 必须满足 ck_deferx_task_lease：claimed_at < lease_until <= execution_deadline。
                OffsetDateTime leaseUntil = scheduled.plusSeconds(30);
                OffsetDateTime deadline = scheduled.plusSeconds(60);
                ps.setObject(7, claimToken);
                ps.setObject(8, scheduled);
                ps.setObject(9, leaseUntil);
                ps.setObject(10, deadline);
            }
            ps.setObject(11, scheduled);
            ps.setObject(12, scheduled);
            if (finishedAt == null) {
                ps.setObject(13, null);
            } else {
                ps.setObject(13, OffsetDateTime.ofInstant(finishedAt, ZoneOffset.UTC));
            }
            ps.executeUpdate();
        }
    }

    public static byte[] uuidToBytes(UUID uuid) {
        ByteBuffer buffer = ByteBuffer.allocate(16);
        buffer.putLong(uuid.getMostSignificantBits());
        buffer.putLong(uuid.getLeastSignificantBits());
        return buffer.array();
    }
}
