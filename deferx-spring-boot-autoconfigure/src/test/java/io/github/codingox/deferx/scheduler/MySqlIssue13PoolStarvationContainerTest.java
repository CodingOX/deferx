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
 * 工单 #13 切片 3：MySQL 5.7.44 连接池饥饿双池对照容器测试。
 *
 * @author CodingOX
 * @since 2026-12-24
 */
class MySqlIssue13PoolStarvationContainerTest extends AbstractIssue13PoolStarvationContainerTest {

    private static final DateTimeFormatter MYSQL_READ_UTC =
            DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSSSSS");

    private static MySQLContainer<?> container;

    @BeforeAll
    @Timeout(240)
    static void startContainer() throws SQLException {
        container = BaselineDatabaseContainers.newMySqlContainer();
        container.start();

        try (Connection conn = DriverManager.getConnection(
                container.getJdbcUrl(), container.getUsername(), container.getPassword())) {
            BaselineDatabaseContainers.DatabaseMetadataSnapshot snap =
                    BaselineDatabaseContainers.inspect(container, conn, "SELECT VERSION()");
            System.out.println(snap.formatForLog(
                    "MySQL-Issue13Slice3", AuthoritativeDdlLoader.MYSQL_DDL_RELATIVE_PATH));
            AuthoritativeDdlLoader.execute(conn, AuthoritativeDdlLoader.resolveMySqlDdlPath());
        }
    }

    @AfterAll
    static void stopContainer() {
        if (container != null) {
            container.stop();
        }
    }

    @Override
    protected String jdbcUrl() {
        return container.getJdbcUrl();
    }

    @Override
    protected String username() {
        return container.getUsername();
    }

    @Override
    protected String password() {
        return container.getPassword();
    }

    @Override
    protected String driverClassName() {
        return container.getDriverClassName();
    }

    @Override
    protected Connection openIndependentConnection() throws SQLException {
        return DriverManager.getConnection(container.getJdbcUrl(), container.getUsername(), container.getPassword());
    }

    @Override
    protected Instant readDbNow(Connection observer) throws SQLException {
        try (Statement stmt = observer.createStatement();
             ResultSet rs = stmt.executeQuery(
                     "SELECT DATE_FORMAT(UTC_TIMESTAMP(3), '%Y-%m-%dT%H:%i:%s.%f')")) {
            assertThat(rs.next()).isTrue();
            return parseMysqlUtc(rs.getString(1));
        }
    }

    @Override
    protected TaskSnapshot readTaskSnapshot(Connection observer, UUID taskId) throws SQLException {
        String sql = """
                SELECT `status`, attempts, claim_token, active_key, last_error,
                       DATE_FORMAT(execute_at, '%Y-%m-%dT%H:%i:%s.%f') AS execute_at,
                       DATE_FORMAT(lease_until, '%Y-%m-%dT%H:%i:%s.%f') AS lease_until,
                       DATE_FORMAT(finished_at, '%Y-%m-%dT%H:%i:%s.%f') AS finished_at
                FROM deferx_task WHERE id = ?
                """;
        try (PreparedStatement ps = observer.prepareStatement(sql)) {
            ps.setBytes(1, uuidToBytes(taskId));
            try (ResultSet rs = ps.executeQuery()) {
                assertThat(rs.next()).as("独立连接应查到任务 %s", taskId).isTrue();
                byte[] tokenBytes = rs.getBytes("claim_token");
                byte[] activeKeyBytes = rs.getBytes("active_key");
                String executeRaw = rs.getString("execute_at");
                String leaseRaw = rs.getString("lease_until");
                String finishedRaw = rs.getString("finished_at");
                return new TaskSnapshot(
                        rs.getShort("status"),
                        rs.getInt("attempts"),
                        tokenBytes == null ? null : bytesToUuid(tokenBytes),
                        executeRaw == null ? null : parseMysqlUtc(executeRaw),
                        leaseRaw == null ? null : parseMysqlUtc(leaseRaw),
                        rs.getString("last_error"),
                        finishedRaw == null ? null : parseMysqlUtc(finishedRaw),
                        activeKeyBytes != null
                );
            }
        }
    }

    @Override
    protected String dbLabel() {
        return "mysql-5.7.44";
    }

    private static Instant parseMysqlUtc(String raw) {
        return LocalDateTime.parse(raw, MYSQL_READ_UTC).toInstant(ZoneOffset.UTC);
    }

    private static byte[] uuidToBytes(UUID uuid) {
        ByteBuffer buf = ByteBuffer.allocate(16);
        buf.putLong(uuid.getMostSignificantBits());
        buf.putLong(uuid.getLeastSignificantBits());
        return buf.array();
    }

    private static UUID bytesToUuid(byte[] bytes) {
        ByteBuffer buf = ByteBuffer.wrap(bytes);
        return new UUID(buf.getLong(), buf.getLong());
    }
}
