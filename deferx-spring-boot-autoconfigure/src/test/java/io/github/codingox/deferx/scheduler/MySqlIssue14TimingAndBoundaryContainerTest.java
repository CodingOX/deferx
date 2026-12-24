package io.github.codingox.deferx.scheduler;

import io.github.codingox.deferx.probe.AuthoritativeDdlLoader;
import io.github.codingox.deferx.probe.BaselineDatabaseContainers;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Timeout;
import org.testcontainers.containers.MySQLContainer;

import java.nio.ByteBuffer;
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
 * 工单 #14 切片 3：MySQL 5.7.44 成功时延与边界容器测试。
 *
 * @author CodingOX
 * @since 2026-12-24
 */
class MySqlIssue14TimingAndBoundaryContainerTest extends AbstractIssue14TimingAndBoundaryContainerTest {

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
                    "MySQL-Issue14Slice3", AuthoritativeDdlLoader.MYSQL_DDL_RELATIVE_PATH));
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
    protected Instant readDbNow(Connection conn) throws SQLException {
        try (Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT DATE_FORMAT(UTC_TIMESTAMP(3), '%Y-%m-%dT%H:%i:%s.%f')")) {
            assertThat(rs.next()).isTrue();
            return LocalDateTime.parse(rs.getString(1), MYSQL_READ_UTC).toInstant(ZoneOffset.UTC);
        }
    }

    @Override
    protected TimingRow readTimingRow(Connection conn, UUID taskId) throws SQLException {
        String sql = """
                SELECT `status`, attempts,
                       DATE_FORMAT(scheduled_at, '%Y-%m-%dT%H:%i:%s.%f') AS scheduled_at,
                       DATE_FORMAT(finished_at, '%Y-%m-%dT%H:%i:%s.%f') AS finished_at
                FROM deferx_task WHERE id = ?
                """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setBytes(1, uuidToBytes(taskId));
            try (ResultSet rs = ps.executeQuery()) {
                assertThat(rs.next()).isTrue();
                String scheduledRaw = rs.getString("scheduled_at");
                String finishedRaw = rs.getString("finished_at");
                return new TimingRow(
                        rs.getShort("status"),
                        rs.getInt("attempts"),
                        scheduledRaw == null ? null : parseUtc(scheduledRaw),
                        finishedRaw == null ? null : parseUtc(finishedRaw));
            }
        }
    }

    @Override
    protected String dbLabel() {
        return "mysql-5.7.44";
    }

    private static Instant parseUtc(String raw) {
        return LocalDateTime.parse(raw, MYSQL_READ_UTC).toInstant(ZoneOffset.UTC);
    }

    private static byte[] uuidToBytes(UUID uuid) {
        ByteBuffer buf = ByteBuffer.allocate(16);
        buf.putLong(uuid.getMostSignificantBits());
        buf.putLong(uuid.getLeastSignificantBits());
        return buf.array();
    }
}
