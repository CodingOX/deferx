package io.github.codingox.deferx.scheduler;

import io.github.codingox.deferx.probe.AuthoritativeDdlLoader;
import io.github.codingox.deferx.probe.BaselineDatabaseContainers;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Timeout;
import org.testcontainers.containers.GenericContainer;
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
 * 工单 #14 切片 1：PostgreSQL 15.20 + Redis 6.2.24 C3 五阶段归因容器测试。
 *
 * @author CodingOX
 * @since 2026-12-24
 */
class PostgresIssue14C3StagesContainerTest extends AbstractIssue14C3StagesContainerTest {

    private static PostgreSQLContainer<?> postgres;
    private static GenericContainer<?> redis;

    @BeforeAll
    @Timeout(240)
    static void startContainers() throws SQLException {
        postgres = BaselineDatabaseContainers.newPostgresContainer();
        postgres.start();
        redis = newRedisContainer();
        redis.start();
        try (Connection conn = DriverManager.getConnection(
                postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword())) {
            var snap = BaselineDatabaseContainers.inspect(postgres, conn, "SELECT version()");
            System.out.println(snap.formatForLog(
                    "PG-Issue14Slice1", AuthoritativeDdlLoader.POSTGRES_DDL_RELATIVE_PATH));
            AuthoritativeDdlLoader.execute(conn, AuthoritativeDdlLoader.resolvePostgresDdlPath());
        }
    }

    @AfterAll
    static void stopContainers() {
        if (redis != null) {
            redis.stop();
        }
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
    protected String redisHost() {
        return redis.getHost();
    }

    @Override
    protected int redisPort() {
        return redis.getMappedPort(6379);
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
    protected void insertRawTask(
            Connection conn, UUID taskId, String eventType, String payload, Instant executeAt, int maxAttempts)
            throws SQLException {
        String sql = """
                INSERT INTO deferx_task (
                    id, event_type, business_key, active_key, payload, remark,
                    status, scheduled_at, execute_at, attempts, max_attempts,
                    claim_token, claimed_at, lease_until, execution_deadline,
                    last_error, created_at, updated_at, finished_at
                ) VALUES (?, ?, NULL, NULL, ?, NULL, 0, ?, ?, 0, ?, NULL, NULL, NULL, NULL, NULL, ?, ?, NULL)
                """;
        OffsetDateTime ts = OffsetDateTime.ofInstant(executeAt, ZoneOffset.UTC);
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setObject(1, taskId);
            ps.setBytes(2, eventType.getBytes(StandardCharsets.UTF_8));
            ps.setString(3, payload);
            ps.setObject(4, ts);
            ps.setObject(5, ts);
            ps.setInt(6, maxAttempts);
            ps.setObject(7, ts);
            ps.setObject(8, ts);
            ps.executeUpdate();
        }
    }

    @Override
    protected void forceMarkProcessing(Connection conn, UUID taskId, UUID otherToken) throws SQLException {
        Instant now = readDbNow(conn);
        String sql = """
                UPDATE deferx_task SET status = 1, attempts = 1, claim_token = ?,
                    claimed_at = ?, lease_until = ?, execution_deadline = ?, updated_at = ?
                WHERE id = ?
                """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setObject(1, otherToken);
            ps.setObject(2, OffsetDateTime.ofInstant(now, ZoneOffset.UTC));
            ps.setObject(3, OffsetDateTime.ofInstant(now.plusSeconds(30), ZoneOffset.UTC));
            ps.setObject(4, OffsetDateTime.ofInstant(now.plusSeconds(60), ZoneOffset.UTC));
            ps.setObject(5, OffsetDateTime.ofInstant(now, ZoneOffset.UTC));
            ps.setObject(6, taskId);
            ps.executeUpdate();
        }
    }

    @Override
    protected short readTaskStatus(Connection conn, UUID taskId) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("SELECT status FROM deferx_task WHERE id = ?")) {
            ps.setObject(1, taskId);
            try (ResultSet rs = ps.executeQuery()) {
                assertThat(rs.next()).isTrue();
                return rs.getShort(1);
            }
        }
    }

    @Override
    protected int readTaskAttempts(Connection conn, UUID taskId) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("SELECT attempts FROM deferx_task WHERE id = ?")) {
            ps.setObject(1, taskId);
            try (ResultSet rs = ps.executeQuery()) {
                assertThat(rs.next()).isTrue();
                return rs.getInt(1);
            }
        }
    }

    @Override
    protected void bindUuidForLock(PreparedStatement ps, UUID id) throws SQLException {
        ps.setObject(1, id);
    }

    @Override
    protected String dbLabel() {
        return "postgres-15.20";
    }
}
