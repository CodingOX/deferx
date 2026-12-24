package io.github.codingox.deferx.scheduler;

import io.github.codingox.deferx.probe.AuthoritativeDdlLoader;
import io.github.codingox.deferx.probe.BaselineDatabaseContainers;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Timeout;
import org.testcontainers.containers.PostgreSQLContainer;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 工单 #14 切片 2：PostgreSQL 15.20 最终失败诊断容器测试。
 *
 * @author CodingOX
 * @since 2026-12-24
 */
class PostgresIssue14TerminalFailureDiagnosticsContainerTest
        extends AbstractIssue14TerminalFailureDiagnosticsContainerTest {

    private static PostgreSQLContainer<?> postgres;

    @BeforeAll
    @Timeout(240)
    static void startContainer() throws SQLException {
        postgres = BaselineDatabaseContainers.newPostgresContainer();
        postgres.start();
        try (Connection conn = DriverManager.getConnection(
                postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword())) {
            var snap = BaselineDatabaseContainers.inspect(postgres, conn, "SELECT version()");
            System.out.println(snap.formatForLog(
                    "PG-Issue14Slice2", AuthoritativeDdlLoader.POSTGRES_DDL_RELATIVE_PATH));
            AuthoritativeDdlLoader.execute(conn, AuthoritativeDdlLoader.resolvePostgresDdlPath());
        }
    }

    @AfterAll
    static void stopContainer() {
        if (postgres != null) {
            postgres.stop();
        }
    }

    @Override
    protected String jdbcUrl() {
        return postgres.getJdbcUrl();
    }

    @Override
    protected String username() {
        return postgres.getUsername();
    }

    @Override
    protected String password() {
        return postgres.getPassword();
    }

    @Override
    protected String driverClassName() {
        return postgres.getDriverClassName();
    }

    @Override
    protected Connection openIndependentConnection() throws SQLException {
        return DriverManager.getConnection(postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
    }

    @Override
    protected short readStatus(Connection conn, UUID taskId) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("SELECT status FROM deferx_task WHERE id = ?")) {
            ps.setObject(1, taskId);
            try (ResultSet rs = ps.executeQuery()) {
                assertThat(rs.next()).isTrue();
                return rs.getShort(1);
            }
        }
    }

    @Override
    protected Instant readDbNow(Connection conn) throws SQLException {
        try (Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT date_trunc('milliseconds', clock_timestamp())")) {
            assertThat(rs.next()).isTrue();
            return rs.getObject(1, OffsetDateTime.class).toInstant();
        }
    }

    @Override
    protected void insertExpiredProcessing(
            Connection conn, UUID taskId, String eventType, String businessKey, String payload,
            String remark, int attempts, int maxAttempts, Instant expiredAt) throws SQLException {
        String sql = """
                INSERT INTO deferx_task (
                    id, event_type, business_key, active_key, payload, remark,
                    status, scheduled_at, execute_at, attempts, max_attempts,
                    claim_token, claimed_at, lease_until, execution_deadline,
                    last_error, created_at, updated_at, finished_at
                ) VALUES (?, ?, ?, ?, ?, ?, 1, ?, ?, ?, ?, ?, ?, ?, ?, NULL, ?, ?, NULL)
                """;
        OffsetDateTime past = OffsetDateTime.ofInstant(expiredAt.minusSeconds(10), ZoneOffset.UTC);
        OffsetDateTime exp = OffsetDateTime.ofInstant(expiredAt, ZoneOffset.UTC);
        OffsetDateTime deadline = OffsetDateTime.ofInstant(expiredAt.plusSeconds(30), ZoneOffset.UTC);
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setObject(1, taskId);
            ps.setBytes(2, eventType.getBytes(StandardCharsets.UTF_8));
            ps.setString(3, businessKey);
            ps.setBytes(4, businessKey.getBytes(StandardCharsets.UTF_8));
            ps.setString(5, payload);
            ps.setString(6, remark);
            ps.setObject(7, past);
            ps.setObject(8, past);
            ps.setInt(9, attempts);
            ps.setInt(10, maxAttempts);
            ps.setObject(11, UUID.randomUUID());
            ps.setObject(12, past);
            ps.setObject(13, exp);
            ps.setObject(14, deadline);
            ps.setObject(15, past);
            ps.setObject(16, past);
            ps.executeUpdate();
        }
    }

    @Override
    protected String dbLabel() {
        return "postgres-15.20";
    }
}
