package io.github.codingox.deferx.scheduler;

import io.github.codingox.deferx.probe.AuthoritativeDdlLoader;
import io.github.codingox.deferx.probe.BaselineDatabaseContainers;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Timeout;
import org.springframework.data.redis.connection.RedisStandaloneConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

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
 * PostgreSQL 15.20 + Redis 6.2.24 加速路径下的 W-02 过期恢复、C2 失败重试/终态失败与 C1 兼容发布容器测试。
 *
 * @author CodingOX
 * @since 2026-12-28
 */
class PostgresRedisPathW02C2C1ContainerTest extends AbstractRedisPathW02C2C1ContainerTest {

    private static PostgreSQLContainer<?> postgres;
    private static GenericContainer<?> redis;
    private static LettuceConnectionFactory observerFactory;
    private static StringRedisTemplate observerTemplate;

    @BeforeAll
    @Timeout(240)
    static void startUp() throws SQLException {
        postgres = BaselineDatabaseContainers.newPostgresContainer();
        postgres.start();
        redis = new GenericContainer<>(DockerImageName.parse(REDIS_62_IMAGE)).withExposedPorts(6379);
        redis.start();

        observerFactory = new LettuceConnectionFactory(
                new RedisStandaloneConfiguration(redis.getHost(), redis.getMappedPort(6379)));
        observerFactory.afterPropertiesSet();
        observerTemplate = new StringRedisTemplate();
        observerTemplate.setConnectionFactory(observerFactory);
        observerTemplate.afterPropertiesSet();

        try (Connection conn = DriverManager.getConnection(
                postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword())) {
            BaselineDatabaseContainers.DatabaseMetadataSnapshot snap =
                    BaselineDatabaseContainers.inspect(postgres, conn, "SELECT version()");
            System.out.println(snap.formatForLog(
                    "PG-RedisPathW02C2C1", AuthoritativeDdlLoader.POSTGRES_DDL_RELATIVE_PATH));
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
        if (observerFactory != null) {
            observerFactory.destroy();
        }
        if (redis != null) {
            redis.stop();
        }
        if (postgres != null) {
            postgres.stop();
        }
    }

    @Override
    protected String label() {
        return "PG-Redis";
    }

    @Override
    protected Connection openIndependentConnection() throws SQLException {
        return DriverManager.getConnection(postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
    }

    @Override
    protected DriverManagerDataSource newReplicaDataSource() {
        DriverManagerDataSource ds = new DriverManagerDataSource(
                postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
        ds.setDriverClassName(postgres.getDriverClassName());
        return ds;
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
    protected StringRedisTemplate redisObserver() {
        return observerTemplate;
    }

    @Override
    protected TaskRow readTask(Connection conn, UUID taskId) throws SQLException {
        String sql = """
                SELECT status, attempts, claim_token, execute_at, lease_until, finished_at, last_error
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
                        toInstant(rs.getObject("lease_until", OffsetDateTime.class)),
                        toInstant(rs.getObject("finished_at", OffsetDateTime.class)),
                        rs.getString("last_error")
                );
            }
        }
    }

    private static Instant toInstant(OffsetDateTime value) {
        return value == null ? null : value.toInstant();
    }
}
