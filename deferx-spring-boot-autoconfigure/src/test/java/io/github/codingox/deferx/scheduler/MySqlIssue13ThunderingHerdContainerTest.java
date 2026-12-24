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
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 工单 #13 切片 4：MySQL 5.7.44 多副本集中到期争抢与主键行锁等待受控对照容器测试。
 *
 * @author CodingOX
 * @since 2026-12-24
 */
class MySqlIssue13ThunderingHerdContainerTest extends AbstractIssue13ThunderingHerdContainerTest {

    private static final DateTimeFormatter MYSQL_WRITE_UTC =
            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS").withZone(ZoneOffset.UTC);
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
                    "MySQL-Issue13Slice4", AuthoritativeDdlLoader.MYSQL_DDL_RELATIVE_PATH));
            AuthoritativeDdlLoader.execute(conn, AuthoritativeDdlLoader.resolveMySqlDdlPath());
        }
        // 隔离临时容器内为测试账号授予 PROCESS 权限，以便在 information_schema.processlist 查看其他会话 INFO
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
    protected Instant readDbNow(Connection observer) throws SQLException {
        try (Statement stmt = observer.createStatement();
             ResultSet rs = stmt.executeQuery(
                     "SELECT DATE_FORMAT(UTC_TIMESTAMP(3), '%Y-%m-%dT%H:%i:%s.%f')")) {
            assertThat(rs.next()).isTrue();
            return parseMysqlUtc(rs.getString(1));
        }
    }

    @Override
    protected int countTasksByStatus(Connection observer, short status) throws SQLException {
        try (PreparedStatement ps = observer.prepareStatement(
                "SELECT COUNT(*) FROM deferx_task WHERE `status` = ?")) {
            ps.setShort(1, status);
            try (ResultSet rs = ps.executeQuery()) {
                assertThat(rs.next()).isTrue();
                return rs.getInt(1);
            }
        }
    }

    @Override
    protected List<TaskSnapshot> readAllTaskSnapshots(Connection observer) throws SQLException {
        String sql = """
                SELECT id, `status`, attempts, claim_token, active_key,
                       DATE_FORMAT(execute_at, '%Y-%m-%dT%H:%i:%s.%f') AS execute_at,
                       DATE_FORMAT(lease_until, '%Y-%m-%dT%H:%i:%s.%f') AS lease_until,
                       DATE_FORMAT(finished_at, '%Y-%m-%dT%H:%i:%s.%f') AS finished_at
                FROM deferx_task
                ORDER BY execute_at, id
                """;
        List<TaskSnapshot> rows = new ArrayList<>();
        try (Statement stmt = observer.createStatement(); ResultSet rs = stmt.executeQuery(sql)) {
            while (rs.next()) {
                rows.add(mapRow(rs));
            }
        }
        return rows;
    }

    @Override
    protected TaskSnapshot readTaskSnapshot(Connection observer, UUID taskId) throws SQLException {
        String sql = """
                SELECT id, `status`, attempts, claim_token, active_key,
                       DATE_FORMAT(execute_at, '%Y-%m-%dT%H:%i:%s.%f') AS execute_at,
                       DATE_FORMAT(lease_until, '%Y-%m-%dT%H:%i:%s.%f') AS lease_until,
                       DATE_FORMAT(finished_at, '%Y-%m-%dT%H:%i:%s.%f') AS finished_at
                FROM deferx_task WHERE id = ?
                """;
        try (PreparedStatement ps = observer.prepareStatement(sql)) {
            ps.setBytes(1, uuidToBytes(taskId));
            try (ResultSet rs = ps.executeQuery()) {
                assertThat(rs.next()).as("独立连接应查到任务 %s", taskId).isTrue();
                return mapRow(rs);
            }
        }
    }

    @Override
    protected long readSessionId(Connection conn) throws SQLException {
        try (Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT CONNECTION_ID()")) {
            assertThat(rs.next()).isTrue();
            return rs.getLong(1);
        }
    }

    @Override
    protected Instant lockRowForUpdate(Connection holder, UUID taskId) throws SQLException {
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
    protected LockWaitSnapshot readLockWaitBlockedBy(Connection observer, long holderSessionId) throws SQLException {
        String sql = """
                SELECT r.trx_mysql_thread_id AS waiting_thread,
                       CONCAT('blocking=', b.trx_mysql_thread_id,
                              ',state=', COALESCE(p.STATE, 'UNKNOWN')) AS waiting_state,
                       p.INFO AS waiting_query
                FROM information_schema.innodb_lock_waits w
                INNER JOIN information_schema.innodb_trx r ON r.trx_id = w.requesting_trx_id
                INNER JOIN information_schema.innodb_trx b ON b.trx_id = w.blocking_trx_id
                LEFT JOIN information_schema.processlist p ON p.ID = r.trx_mysql_thread_id
                WHERE b.trx_mysql_thread_id = ?
                  AND r.trx_mysql_thread_id <> CONNECTION_ID()
                  AND r.trx_state = 'LOCK WAIT'
                """;
        try (PreparedStatement ps = observer.prepareStatement(sql)) {
            ps.setLong(1, holderSessionId);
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
    protected void markClaimedByHolder(
            Connection holder, UUID taskId, UUID token, Instant dbNow, Instant leaseUntil, Instant deadline)
            throws SQLException {
        String sql = """
                UPDATE deferx_task SET
                    `status` = 1, attempts = 1, claim_token = ?,
                    claimed_at = ?, lease_until = ?, execution_deadline = ?, updated_at = ?
                WHERE id = ? AND `status` = 0
                """;
        try (PreparedStatement ps = holder.prepareStatement(sql)) {
            ps.setBytes(1, uuidToBytes(token));
            ps.setString(2, MYSQL_WRITE_UTC.format(dbNow));
            ps.setString(3, MYSQL_WRITE_UTC.format(leaseUntil));
            ps.setString(4, MYSQL_WRITE_UTC.format(deadline));
            ps.setString(5, MYSQL_WRITE_UTC.format(dbNow));
            ps.setBytes(6, uuidToBytes(taskId));
            int updated = ps.executeUpdate();
            assertThat(updated).as("持锁连接 A 更新任务为 PROCESSING 应影响 1 行").isEqualTo(1);
        }
    }

    @Override
    protected String readEffectiveLockWaitTimeoutLabel(Connection observer) throws SQLException {
        try (Statement stmt = observer.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT @@innodb_lock_wait_timeout")) {
            assertThat(rs.next()).isTrue();
            return "innodb_lock_wait_timeout=" + rs.getInt(1) + "s";
        }
    }

    @Override
    protected String dbLabel() {
        return "mysql-5.7.44";
    }

    private static TaskSnapshot mapRow(ResultSet rs) throws SQLException {
        byte[] tokenBytes = rs.getBytes("claim_token");
        byte[] activeKeyBytes = rs.getBytes("active_key");
        String executeRaw = rs.getString("execute_at");
        String leaseRaw = rs.getString("lease_until");
        String finishedRaw = rs.getString("finished_at");
        return new TaskSnapshot(
                bytesToUuid(rs.getBytes("id")),
                rs.getShort("status"),
                rs.getInt("attempts"),
                tokenBytes == null ? null : bytesToUuid(tokenBytes),
                executeRaw == null ? null : parseMysqlUtc(executeRaw),
                leaseRaw == null ? null : parseMysqlUtc(leaseRaw),
                finishedRaw == null ? null : parseMysqlUtc(finishedRaw),
                activeKeyBytes != null
        );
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
