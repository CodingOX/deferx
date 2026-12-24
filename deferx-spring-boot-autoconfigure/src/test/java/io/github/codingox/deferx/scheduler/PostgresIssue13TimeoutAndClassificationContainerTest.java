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
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 工单 #13 切片 1：PostgreSQL 15.20 容器测试。
 *
 * @author CodingOX
 * @since 2026-12-24
 */
class PostgresIssue13TimeoutAndClassificationContainerTest extends AbstractIssue13TimeoutAndClassificationContainerTest {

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
                    "PG-Issue13Slice1", AuthoritativeDdlLoader.POSTGRES_DDL_RELATIVE_PATH));
            AuthoritativeDdlLoader.execute(conn, AuthoritativeDdlLoader.resolvePostgresDdlPath());
            try (Statement stmt = conn.createStatement()) {
                stmt.execute("""
                        CREATE TABLE demo_orders (
                            order_id BIGINT NOT NULL PRIMARY KEY,
                            closed SMALLINT NOT NULL
                        )
                        """);
            }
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
             ResultSet rs = stmt.executeQuery("SELECT pg_backend_pid()")) {
            assertThat(rs.next()).isTrue();
            return rs.getInt(1);
        }
    }

    @Override
    protected Instant lockRowForUpdateAndReadDbNow(Connection holder, UUID taskId) throws SQLException {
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
    protected TaskLeaseRow readTaskLease(Connection conn, UUID taskId) throws SQLException {
        String sql = """
                SELECT status, attempts, claim_token, lease_until
                FROM deferx_task WHERE id = ?
                """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setObject(1, taskId);
            try (ResultSet rs = ps.executeQuery()) {
                assertThat(rs.next()).as("独立连接应查到任务 %s", taskId).isTrue();
                OffsetDateTime lease = rs.getObject("lease_until", OffsetDateTime.class);
                return new TaskLeaseRow(
                        rs.getShort("status"),
                        rs.getInt("attempts"),
                        rs.getObject("claim_token", UUID.class),
                        lease == null ? null : lease.toInstant()
                );
            }
        }
    }

    @Override
    protected LockWaitSnapshot readLockWaitBlockedBy(Connection observer, int holderSessionId) throws SQLException {
        String sql = """
                SELECT a.pid AS waiting_pid,
                       a.wait_event_type || ':' || a.wait_event AS wait_detail,
                       a.query AS waiting_query
                FROM pg_stat_activity a
                WHERE a.datname = current_database()
                  AND a.pid <> pg_backend_pid()
                  AND a.wait_event_type = 'Lock'
                  AND ? = ANY (pg_blocking_pids(a.pid))
                """;
        try (PreparedStatement ps = observer.prepareStatement(sql)) {
            ps.setInt(1, holderSessionId);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return null;
                }
                return new LockWaitSnapshot(
                        rs.getInt("waiting_pid"),
                        rs.getString("wait_detail"),
                        rs.getString("waiting_query")
                );
            }
        }
    }

    @Override
    protected String readEffectiveDefaultLockTimeout(Connection observer) throws SQLException {
        try (Statement stmt = observer.createStatement();
             ResultSet rs = stmt.executeQuery("SHOW lock_timeout")) {
            assertThat(rs.next()).isTrue();
            return rs.getString(1);
        }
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
    protected String expectedDefaultLockTimeoutAfterRestore() {
        return "0";
    }

    @Override
    protected String expectedLockWaitSource() {
        return "pg.set_config(lock_timeout,local)";
    }

    @Override
    protected String expectedSqlTimeoutSource() {
        return "pg.set_config(statement_timeout,local)";
    }

    @Override
    protected String expectedLockTimeoutDetailMarker() {
        return "55P03";
    }
}
