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
 * 工单 #13 切片 3：PostgreSQL 15.20 连接池饥饿双池对照容器测试。
 *
 * @author CodingOX
 * @since 2026-12-24
 */
class PostgresIssue13PoolStarvationContainerTest extends AbstractIssue13PoolStarvationContainerTest {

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
                    "PG-Issue13Slice3", AuthoritativeDdlLoader.POSTGRES_DDL_RELATIVE_PATH));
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
    protected TaskSnapshot readTaskSnapshot(Connection observer, UUID taskId) throws SQLException {
        String sql = """
                SELECT status, attempts, claim_token, active_key, last_error,
                       execute_at, lease_until, finished_at
                FROM deferx_task WHERE id = ?
                """;
        try (PreparedStatement ps = observer.prepareStatement(sql)) {
            ps.setObject(1, taskId);
            try (ResultSet rs = ps.executeQuery()) {
                assertThat(rs.next()).as("独立连接应查到任务 %s", taskId).isTrue();
                OffsetDateTime executeAt = rs.getObject("execute_at", OffsetDateTime.class);
                OffsetDateTime lease = rs.getObject("lease_until", OffsetDateTime.class);
                OffsetDateTime finished = rs.getObject("finished_at", OffsetDateTime.class);
                byte[] activeKeyBytes = rs.getBytes("active_key");
                return new TaskSnapshot(
                        rs.getShort("status"),
                        rs.getInt("attempts"),
                        rs.getObject("claim_token", UUID.class),
                        executeAt == null ? null : executeAt.toInstant(),
                        lease == null ? null : lease.toInstant(),
                        rs.getString("last_error"),
                        finished == null ? null : finished.toInstant(),
                        activeKeyBytes != null
                );
            }
        }
    }

    @Override
    protected String dbLabel() {
        return "postgres-15.20";
    }
}
