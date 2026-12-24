package io.github.codingox.deferx.scheduler;

import io.github.codingox.deferx.probe.AuthoritativeDdlLoader;
import io.github.codingox.deferx.probe.BaselineDatabaseContainers;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Timeout;
import org.testcontainers.containers.PostgreSQLContainer;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 工单 #13 切片 4：PostgreSQL 15.20 多副本集中到期争抢与主键行锁等待受控对照容器测试。
 *
 * @author CodingOX
 * @since 2026-12-24
 */
class PostgresIssue13ThunderingHerdContainerTest extends AbstractIssue13ThunderingHerdContainerTest {

    private static PostgreSQLContainer<?> container;

    @BeforeAll
    @Timeout(240)
    static void startContainer() throws SQLException {
        container = BaselineDatabaseContainers.newPostgresContainer();
        container.start();

        try (Connection conn = DriverManager.getConnection(
                container.getJdbcUrl(), container.getUsername(), container.getPassword())) {
            BaselineDatabaseContainers.DatabaseMetadataSnapshot snap =
                    BaselineDatabaseContainers.inspect(container, conn, "SELECT version()");
            System.out.println(snap.formatForLog(
                    "PG-Issue13Slice4", AuthoritativeDdlLoader.POSTGRES_DDL_RELATIVE_PATH));
            AuthoritativeDdlLoader.execute(conn, AuthoritativeDdlLoader.resolvePostgresDdlPath());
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
             ResultSet rs = stmt.executeQuery("SELECT date_trunc('milliseconds', clock_timestamp())")) {
            assertThat(rs.next()).isTrue();
            return rs.getObject(1, OffsetDateTime.class).toInstant();
        }
    }

    @Override
    protected int countTasksByStatus(Connection observer, short status) throws SQLException {
        try (PreparedStatement ps = observer.prepareStatement(
                "SELECT COUNT(*) FROM deferx_task WHERE status = ?")) {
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
                SELECT id, status, attempts, claim_token, active_key,
                       execute_at, lease_until, finished_at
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
                SELECT id, status, attempts, claim_token, active_key,
                       execute_at, lease_until, finished_at
                FROM deferx_task WHERE id = ?
                """;
        try (PreparedStatement ps = observer.prepareStatement(sql)) {
            ps.setObject(1, taskId);
            try (ResultSet rs = ps.executeQuery()) {
                assertThat(rs.next()).as("独立连接应查到任务 %s", taskId).isTrue();
                return mapRow(rs);
            }
        }
    }

    @Override
    protected long readSessionId(Connection conn) throws SQLException {
        try (Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT pg_backend_pid()")) {
            assertThat(rs.next()).isTrue();
            return rs.getInt(1);
        }
    }

    @Override
    protected Instant lockRowForUpdate(Connection holder, UUID taskId) throws SQLException {
        try (PreparedStatement ps = holder.prepareStatement(
                "SELECT id, date_trunc('milliseconds', clock_timestamp()) AS db_now "
                        + "FROM deferx_task WHERE id = ? FOR UPDATE")) {
            ps.setObject(1, taskId);
            try (ResultSet rs = ps.executeQuery()) {
                assertThat(rs.next()).as("持锁连接必须锁到目标行").isTrue();
                return rs.getObject("db_now", OffsetDateTime.class).toInstant();
            }
        }
    }

    @Override
    protected LockWaitSnapshot readLockWaitBlockedBy(Connection observer, long holderSessionId) throws SQLException {
        String sql = """
                SELECT a.pid AS waiting_pid,
                       a.wait_event_type || ':' || a.wait_event AS waiting_state,
                       a.query AS waiting_query
                FROM pg_stat_activity a
                WHERE a.datname = current_database()
                  AND a.pid <> pg_backend_pid()
                  AND a.wait_event_type = 'Lock'
                  AND ? = ANY (pg_blocking_pids(a.pid))
                """;
        try (PreparedStatement ps = observer.prepareStatement(sql)) {
            ps.setInt(1, (int) holderSessionId);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return null;
                }
                return new LockWaitSnapshot(
                        rs.getInt("waiting_pid"),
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
                    status = 1, attempts = 1, claim_token = ?,
                    claimed_at = ?, lease_until = ?, execution_deadline = ?, updated_at = ?
                WHERE id = ? AND status = 0
                """;
        try (PreparedStatement ps = holder.prepareStatement(sql)) {
            ps.setObject(1, token);
            ps.setObject(2, dbNow.atOffset(ZoneOffset.UTC));
            ps.setObject(3, leaseUntil.atOffset(ZoneOffset.UTC));
            ps.setObject(4, deadline.atOffset(ZoneOffset.UTC));
            ps.setObject(5, dbNow.atOffset(ZoneOffset.UTC));
            ps.setObject(6, taskId);
            int updated = ps.executeUpdate();
            assertThat(updated).as("持锁连接 A 更新任务为 PROCESSING 应影响 1 行").isEqualTo(1);
        }
    }

    @Override
    protected String readEffectiveLockWaitTimeoutLabel(Connection observer) throws SQLException {
        try (Statement stmt = observer.createStatement();
             ResultSet rs = stmt.executeQuery("SHOW lock_timeout")) {
            assertThat(rs.next()).isTrue();
            return "lock_timeout=" + rs.getString(1);
        }
    }

    @Override
    protected String dbLabel() {
        return "postgres-15.20";
    }

    private static TaskSnapshot mapRow(ResultSet rs) throws SQLException {
        OffsetDateTime executeAt = rs.getObject("execute_at", OffsetDateTime.class);
        OffsetDateTime lease = rs.getObject("lease_until", OffsetDateTime.class);
        OffsetDateTime finished = rs.getObject("finished_at", OffsetDateTime.class);
        byte[] activeKeyBytes = rs.getBytes("active_key");
        return new TaskSnapshot(
                rs.getObject("id", UUID.class),
                rs.getShort("status"),
                rs.getInt("attempts"),
                rs.getObject("claim_token", UUID.class),
                executeAt == null ? null : executeAt.toInstant(),
                lease == null ? null : lease.toInstant(),
                finished == null ? null : finished.toInstant(),
                activeKeyBytes != null
        );
    }
}
