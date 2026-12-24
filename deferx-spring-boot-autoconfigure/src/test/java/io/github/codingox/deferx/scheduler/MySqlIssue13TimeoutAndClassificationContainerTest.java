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
 * 工单 #13 切片 1：MySQL 5.7.44 容器测试。
 *
 * @author CodingOX
 * @since 2026-12-24
 */
class MySqlIssue13TimeoutAndClassificationContainerTest extends AbstractIssue13TimeoutAndClassificationContainerTest {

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
                    "MySQL-Issue13Slice1", AuthoritativeDdlLoader.MYSQL_DDL_RELATIVE_PATH));
            AuthoritativeDdlLoader.execute(conn, AuthoritativeDdlLoader.resolveMySqlDdlPath());
            try (Statement stmt = conn.createStatement()) {
                stmt.execute("""
                        CREATE TABLE demo_orders (
                            order_id BIGINT NOT NULL PRIMARY KEY,
                            closed TINYINT NOT NULL
                        ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4
                        """);
            }
        }
        try (Connection root = DriverManager.getConnection(
                container.getJdbcUrl(), "root", container.getPassword());
             Statement grant = root.createStatement()) {
            grant.execute("GRANT PROCESS ON *.* TO 'deferx_test'@'%'");
            grant.execute("FLUSH PRIVILEGES");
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
    protected int readSessionId(Connection conn) throws SQLException {
        try (Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT CONNECTION_ID()")) {
            assertThat(rs.next()).isTrue();
            return rs.getInt(1);
        }
    }

    @Override
    protected Instant lockRowForUpdateAndReadDbNow(Connection holder, UUID taskId) throws SQLException {
        try (PreparedStatement ps = holder.prepareStatement(
                "SELECT id, DATE_FORMAT(UTC_TIMESTAMP(3), '%Y-%m-%dT%H:%i:%s.%f') AS db_now "
                        + "FROM deferx_task WHERE id = ? FOR UPDATE")) {
            ps.setBytes(1, uuidToBytes(taskId));
            try (ResultSet rs = ps.executeQuery()) {
                assertThat(rs.next()).as("持锁连接必须锁到目标行").isTrue();
                return parseMysqlUtc(rs.getString("db_now"));
            }
        }
    }

    @Override
    protected TaskLeaseRow readTaskLease(Connection conn, UUID taskId) throws SQLException {
        String sql = """
                SELECT `status`, attempts, claim_token,
                       DATE_FORMAT(lease_until, '%Y-%m-%dT%H:%i:%s.%f') AS lease_until
                FROM deferx_task WHERE id = ?
                """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setBytes(1, uuidToBytes(taskId));
            try (ResultSet rs = ps.executeQuery()) {
                assertThat(rs.next()).as("独立连接应查到任务 %s", taskId).isTrue();
                byte[] tokenBytes = rs.getBytes("claim_token");
                String leaseRaw = rs.getString("lease_until");
                return new TaskLeaseRow(
                        rs.getShort("status"),
                        rs.getInt("attempts"),
                        tokenBytes == null ? null : bytesToUuid(tokenBytes),
                        leaseRaw == null ? null : parseMysqlUtc(leaseRaw)
                );
            }
        }
    }

    @Override
    protected LockWaitSnapshot readLockWaitBlockedBy(Connection observer, int holderSessionId) throws SQLException {
        String sql = """
                SELECT waiter.ID AS waiting_thread,
                       waiter.STATE AS waiting_state,
                       waiter.INFO AS waiting_query
                FROM information_schema.processlist waiter
                INNER JOIN information_schema.processlist holder ON holder.ID = ?
                WHERE waiter.ID <> ?
                  AND waiter.ID <> CONNECTION_ID()
                  AND waiter.COMMAND = 'Query'
                  AND waiter.INFO LIKE '%FROM deferx_task%'
                  AND waiter.INFO LIKE '%FOR UPDATE%'
                """;
        try (PreparedStatement ps = observer.prepareStatement(sql)) {
            ps.setInt(1, holderSessionId);
            ps.setInt(2, holderSessionId);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return null;
                }
                return new LockWaitSnapshot(
                        rs.getLong("waiting_thread"),
                        rs.getString("waiting_state"),
                        rs.getString("waiting_query")
                );
            }
        }
    }

    @Override
    protected String readEffectiveDefaultLockTimeout(Connection observer) throws SQLException {
        try (Statement stmt = observer.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT @@SESSION.innodb_lock_wait_timeout")) {
            assertThat(rs.next()).isTrue();
            return rs.getLong(1) + "s";
        }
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
    protected String expectedDefaultLockTimeoutAfterRestore() {
        return "50s";
    }

    @Override
    protected String expectedLockWaitSource() {
        return "mysql.session(innodb_lock_wait_timeout)";
    }

    @Override
    protected String expectedSqlTimeoutSource() {
        return "jdbc.queryTimeout";
    }

    @Override
    protected String expectedLockTimeoutDetailMarker() {
        return "1205";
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
