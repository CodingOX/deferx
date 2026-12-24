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
 * 工单 #14 切片 3：PostgreSQL 15.20 成功时延与边界容器测试。
 *
 * @author CodingOX
 * @since 2026-12-24
 */
class PostgresIssue14TimingAndBoundaryContainerTest extends AbstractIssue14TimingAndBoundaryContainerTest {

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
                    "PG-Issue14Slice3", AuthoritativeDdlLoader.POSTGRES_DDL_RELATIVE_PATH));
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
    protected Instant readDbNow(Connection conn) throws SQLException {
        try (Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT date_trunc('milliseconds', clock_timestamp())")) {
            assertThat(rs.next()).isTrue();
            return rs.getObject(1, OffsetDateTime.class).toInstant();
        }
    }

    @Override
    protected TimingRow readTimingRow(Connection conn, UUID taskId) throws SQLException {
        String sql = """
                SELECT status, attempts, scheduled_at, finished_at
                FROM deferx_task WHERE id = ?
                """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setObject(1, taskId);
            try (ResultSet rs = ps.executeQuery()) {
                assertThat(rs.next()).isTrue();
                OffsetDateTime scheduled = rs.getObject("scheduled_at", OffsetDateTime.class);
                OffsetDateTime finished = rs.getObject("finished_at", OffsetDateTime.class);
                return new TimingRow(
                        rs.getShort("status"),
                        rs.getInt("attempts"),
                        scheduled == null ? null : scheduled.toInstant(),
                        finished == null ? null : finished.toInstant());
            }
        }
    }

    @Override
    protected String dbLabel() {
        return "postgres-15.20";
    }
}
