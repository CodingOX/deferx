package io.github.codingox.deferx.scheduler;

import io.github.codingox.deferx.probe.AuthoritativeDdlLoader;
import io.github.codingox.deferx.probe.BaselineDatabaseContainers;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Timeout;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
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
 * W-03 附小对照：PostgreSQL 15.20 双库容器实测（已开始监听在关停窗口内完成、超时停续租由 B 接管、在途续租按最终 DB 租约恢复）。
 *
 * @author CodingOX
 * @since 2026-12-28
 */
class PostgresW03ShutdownInFlightListenerContainerTest extends AbstractW03ShutdownInFlightListenerContainerTest {

    private static PostgreSQLContainer<?> container;

    @BeforeAll
    @Timeout(240)
    static void startUp() throws SQLException {
        container = BaselineDatabaseContainers.newPostgresContainer();
        container.start();

        try (Connection conn = DriverManager.getConnection(
                container.getJdbcUrl(), container.getUsername(), container.getPassword())) {
            BaselineDatabaseContainers.DatabaseMetadataSnapshot snap =
                    BaselineDatabaseContainers.inspect(container, conn, "SELECT version()");
            System.out.println(snap.formatForLog(
                    "PG-W03ShutdownInFlight", AuthoritativeDdlLoader.POSTGRES_DDL_RELATIVE_PATH));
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
    static void tearDown() {
        if (container != null) {
            container.stop();
        }
    }

    @Override
    protected String label() {
        return "W03-PG";
    }

    @Override
    protected Connection openIndependentConnection() throws SQLException {
        return DriverManager.getConnection(container.getJdbcUrl(), container.getUsername(), container.getPassword());
    }

    @Override
    protected DriverManagerDataSource newReplicaDataSource() {
        DriverManagerDataSource ds = new DriverManagerDataSource(
                container.getJdbcUrl(), container.getUsername(), container.getPassword());
        ds.setDriverClassName(container.getDriverClassName());
        return ds;
    }

    @Override
    protected TaskRow readTask(Connection conn, UUID taskId) throws SQLException {
        String sql = """
                SELECT status, attempts, claim_token, execute_at, claimed_at,
                       lease_until, execution_deadline, finished_at
                FROM deferx_task WHERE id = ?
                """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setObject(1, taskId);
            try (ResultSet rs = ps.executeQuery()) {
                assertThat(rs.next()).as("独立连接应查到任务 %s", taskId).isTrue();
                return new TaskRow(
                        rs.getShort("status"),
                        rs.getInt("attempts"),
                        rs.getObject("claim_token", UUID.class),
                        toInstant(rs.getObject("execute_at", OffsetDateTime.class)),
                        toInstant(rs.getObject("claimed_at", OffsetDateTime.class)),
                        toInstant(rs.getObject("lease_until", OffsetDateTime.class)),
                        toInstant(rs.getObject("execution_deadline", OffsetDateTime.class)),
                        toInstant(rs.getObject("finished_at", OffsetDateTime.class))
                );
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

    private static Instant toInstant(OffsetDateTime value) {
        return value == null ? null : value.toInstant();
    }
}
