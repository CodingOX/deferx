package io.github.codingox.deferx.scheduler;

import io.github.codingox.deferx.probe.AuthoritativeDdlLoader;
import io.github.codingox.deferx.probe.BaselineDatabaseContainers;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Timeout;
import org.testcontainers.containers.GenericContainer;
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
 * 工单 #14 切片 1：MySQL 5.7.44 + Redis 6.2.24 C3 五阶段归因容器测试。
 *
 * @author CodingOX
 * @since 2026-12-24
 */
class MySqlIssue14C3StagesContainerTest extends AbstractIssue14C3StagesContainerTest {

    private static final DateTimeFormatter MYSQL_WRITE_UTC =
            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS").withZone(ZoneOffset.UTC);
    private static final DateTimeFormatter MYSQL_READ_UTC =
            DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSSSSS");

    private static MySQLContainer<?> mysql;
    private static GenericContainer<?> redis;

    @BeforeAll
    @Timeout(240)
    static void startContainers() throws SQLException {
        mysql = BaselineDatabaseContainers.newMySqlContainer();
        mysql.start();
        redis = newRedisContainer();
        redis.start();
        try (Connection conn = DriverManager.getConnection(
                mysql.getJdbcUrl(), mysql.getUsername(), mysql.getPassword())) {
            var snap = BaselineDatabaseContainers.inspect(mysql, conn, "SELECT VERSION()");
            System.out.println(snap.formatForLog(
                    "MySQL-Issue14Slice1", AuthoritativeDdlLoader.MYSQL_DDL_RELATIVE_PATH));
            AuthoritativeDdlLoader.execute(conn, AuthoritativeDdlLoader.resolveMySqlDdlPath());
        }
    }

    @AfterAll
    static void stopContainers() {
        if (redis != null) {
            redis.stop();
        }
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
    protected String redisHost() {
        return redis.getHost();
    }

    @Override
    protected int redisPort() {
        return redis.getMappedPort(6379);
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
    protected void insertRawTask(
            Connection conn, UUID taskId, String eventType, String payload, Instant executeAt, int maxAttempts)
            throws SQLException {
        String sql = """
                INSERT INTO deferx_task (
                    id, event_type, business_key, active_key, payload, remark,
                    `status`, scheduled_at, execute_at, attempts, max_attempts,
                    claim_token, claimed_at, lease_until, execution_deadline,
                    last_error, created_at, updated_at, finished_at
                ) VALUES (?, ?, NULL, NULL, ?, NULL, 0, ?, ?, 0, ?, NULL, NULL, NULL, NULL, NULL, ?, ?, NULL)
                """;
        String ts = MYSQL_WRITE_UTC.format(executeAt);
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setBytes(1, uuidToBytes(taskId));
            ps.setBytes(2, eventType.getBytes(java.nio.charset.StandardCharsets.UTF_8));
            ps.setString(3, payload);
            ps.setString(4, ts);
            ps.setString(5, ts);
            ps.setInt(6, maxAttempts);
            ps.setString(7, ts);
            ps.setString(8, ts);
            ps.executeUpdate();
        }
    }

    @Override
    protected void forceMarkProcessing(Connection conn, UUID taskId, UUID otherToken) throws SQLException {
        Instant now = readDbNow(conn);
        String sql = """
                UPDATE deferx_task SET `status` = 1, attempts = 1, claim_token = ?,
                    claimed_at = ?, lease_until = ?, execution_deadline = ?, updated_at = ?
                WHERE id = ?
                """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setBytes(1, uuidToBytes(otherToken));
            ps.setString(2, MYSQL_WRITE_UTC.format(now));
            ps.setString(3, MYSQL_WRITE_UTC.format(now.plusSeconds(30)));
            ps.setString(4, MYSQL_WRITE_UTC.format(now.plusSeconds(60)));
            ps.setString(5, MYSQL_WRITE_UTC.format(now));
            ps.setBytes(6, uuidToBytes(taskId));
            ps.executeUpdate();
        }
    }

    @Override
    protected short readTaskStatus(Connection conn, UUID taskId) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("SELECT `status` FROM deferx_task WHERE id = ?")) {
            ps.setBytes(1, uuidToBytes(taskId));
            try (ResultSet rs = ps.executeQuery()) {
                assertThat(rs.next()).isTrue();
                return rs.getShort(1);
            }
        }
    }

    @Override
    protected int readTaskAttempts(Connection conn, UUID taskId) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("SELECT attempts FROM deferx_task WHERE id = ?")) {
            ps.setBytes(1, uuidToBytes(taskId));
            try (ResultSet rs = ps.executeQuery()) {
                assertThat(rs.next()).isTrue();
                return rs.getInt(1);
            }
        }
    }

    @Override
    protected void bindUuidForLock(PreparedStatement ps, UUID id) throws SQLException {
        ps.setBytes(1, uuidToBytes(id));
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
