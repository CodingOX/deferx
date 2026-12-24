package io.github.codingox.deferx.scheduler;

import io.github.codingox.deferx.probe.AuthoritativeDdlLoader;
import io.github.codingox.deferx.probe.BaselineDatabaseContainers;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Timeout;
import org.testcontainers.containers.MySQLContainer;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 工单 #14 切片 2：MySQL 5.7.44 最终失败诊断容器测试。
 *
 * @author CodingOX
 * @since 2026-12-24
 */
class MySqlIssue14TerminalFailureDiagnosticsContainerTest
        extends AbstractIssue14TerminalFailureDiagnosticsContainerTest {

    private static final DateTimeFormatter MYSQL_WRITE_UTC =
            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS").withZone(ZoneOffset.UTC);
    private static final DateTimeFormatter MYSQL_READ_UTC =
            DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSSSSS");

    private static MySQLContainer<?> mysql;

    @BeforeAll
    @Timeout(240)
    static void startContainer() throws SQLException {
        mysql = BaselineDatabaseContainers.newMySqlContainer();
        mysql.start();
        try (Connection conn = DriverManager.getConnection(
                mysql.getJdbcUrl(), mysql.getUsername(), mysql.getPassword())) {
            var snap = BaselineDatabaseContainers.inspect(mysql, conn, "SELECT VERSION()");
            System.out.println(snap.formatForLog(
                    "MySQL-Issue14Slice2", AuthoritativeDdlLoader.MYSQL_DDL_RELATIVE_PATH));
            AuthoritativeDdlLoader.execute(conn, AuthoritativeDdlLoader.resolveMySqlDdlPath());
        }
    }

    @AfterAll
    static void stopContainer() {
        if (mysql != null) {
            mysql.stop();
        }
    }

    @Override
    protected String jdbcUrl() {
        return mysql.getJdbcUrl();
    }

    @Override
    protected String username() {
        return mysql.getUsername();
    }

    @Override
    protected String password() {
        return mysql.getPassword();
    }

    @Override
    protected String driverClassName() {
        return mysql.getDriverClassName();
    }

    @Override
    protected Connection openIndependentConnection() throws SQLException {
        return DriverManager.getConnection(mysql.getJdbcUrl(), mysql.getUsername(), mysql.getPassword());
    }

    @Override
    protected short readStatus(Connection conn, UUID taskId) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("SELECT `status` FROM deferx_task WHERE id = ?")) {
            ps.setBytes(1, uuidToBytes(taskId));
            try (ResultSet rs = ps.executeQuery()) {
                assertThat(rs.next()).isTrue();
                return rs.getShort(1);
            }
        }
    }

    @Override
    protected Instant readDbNow(Connection conn) throws SQLException {
        try (Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT DATE_FORMAT(UTC_TIMESTAMP(3), '%Y-%m-%dT%H:%i:%s.%f')")) {
            assertThat(rs.next()).isTrue();
            return LocalDateTime.parse(rs.getString(1), MYSQL_READ_UTC).toInstant(ZoneOffset.UTC);
        }
    }

    @Override
    protected void insertExpiredProcessing(
            Connection conn, UUID taskId, String eventType, String businessKey, String payload,
            String remark, int attempts, int maxAttempts, Instant expiredAt) throws SQLException {
        String sql = """
                INSERT INTO deferx_task (
                    id, event_type, business_key, active_key, payload, remark,
                    `status`, scheduled_at, execute_at, attempts, max_attempts,
                    claim_token, claimed_at, lease_until, execution_deadline,
                    last_error, created_at, updated_at, finished_at
                ) VALUES (?, ?, ?, ?, ?, ?, 1, ?, ?, ?, ?, ?, ?, ?, ?, NULL, ?, ?, NULL)
                """;
        String past = MYSQL_WRITE_UTC.format(expiredAt.minusSeconds(10));
        String exp = MYSQL_WRITE_UTC.format(expiredAt);
        String deadline = MYSQL_WRITE_UTC.format(expiredAt.plusSeconds(30));
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setBytes(1, uuidToBytes(taskId));
            ps.setBytes(2, eventType.getBytes(StandardCharsets.UTF_8));
            ps.setString(3, businessKey);
            ps.setBytes(4, businessKey.getBytes(StandardCharsets.UTF_8));
            ps.setString(5, payload);
            ps.setString(6, remark);
            ps.setString(7, past);
            ps.setString(8, past);
            ps.setInt(9, attempts);
            ps.setInt(10, maxAttempts);
            ps.setBytes(11, uuidToBytes(UUID.randomUUID()));
            ps.setString(12, past);
            ps.setString(13, exp);
            ps.setString(14, deadline);
            ps.setString(15, past);
            ps.setString(16, past);
            ps.executeUpdate();
        }
    }

    @Override
    protected String dbLabel() {
        return "mysql-5.7.44";
    }

    private static byte[] uuidToBytes(UUID uuid) {
        ByteBuffer buf = ByteBuffer.allocate(16);
        buf.putLong(uuid.getMostSignificantBits());
        buf.putLong(uuid.getLeastSignificantBits());
        return buf.array();
    }
}
