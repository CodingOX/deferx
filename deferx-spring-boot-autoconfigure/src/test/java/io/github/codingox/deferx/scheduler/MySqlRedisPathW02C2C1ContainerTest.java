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
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.utility.DockerImageName;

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
 * MySQL 5.7.44 + Redis 6.2.24 加速路径下的 W-02 过期恢复、C2 失败重试/终态失败与 C1 兼容发布容器测试。
 *
 * @author CodingOX
 * @since 2026-12-28
 */
class MySqlRedisPathW02C2C1ContainerTest extends AbstractRedisPathW02C2C1ContainerTest {

    private static final DateTimeFormatter MYSQL_READ_UTC =
            DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSSSSS");

    private static MySQLContainer<?> mysql;
    private static GenericContainer<?> redis;
    private static LettuceConnectionFactory observerFactory;
    private static StringRedisTemplate observerTemplate;

    @BeforeAll
    @Timeout(240)
    static void startUp() throws SQLException {
        mysql = BaselineDatabaseContainers.newMySqlContainer();
        mysql.start();
        redis = new GenericContainer<>(DockerImageName.parse(REDIS_62_IMAGE)).withExposedPorts(6379);
        redis.start();

        observerFactory = new LettuceConnectionFactory(
                new RedisStandaloneConfiguration(redis.getHost(), redis.getMappedPort(6379)));
        observerFactory.afterPropertiesSet();
        observerTemplate = new StringRedisTemplate();
        observerTemplate.setConnectionFactory(observerFactory);
        observerTemplate.afterPropertiesSet();

        try (Connection conn = DriverManager.getConnection(
                mysql.getJdbcUrl(), mysql.getUsername(), mysql.getPassword())) {
            BaselineDatabaseContainers.DatabaseMetadataSnapshot snap =
                    BaselineDatabaseContainers.inspect(mysql, conn, "SELECT VERSION()");
            System.out.println(snap.formatForLog(
                    "MySQL-RedisPathW02C2C1", AuthoritativeDdlLoader.MYSQL_DDL_RELATIVE_PATH));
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
    }

    @AfterAll
    static void tearDown() {
        if (observerFactory != null) {
            observerFactory.destroy();
        }
        if (redis != null) {
            redis.stop();
        }
        if (mysql != null) {
            mysql.stop();
        }
    }

    @Override
    protected String label() {
        return "MySQL-Redis";
    }

    @Override
    protected Connection openIndependentConnection() throws SQLException {
        return DriverManager.getConnection(mysql.getJdbcUrl(), mysql.getUsername(), mysql.getPassword());
    }

    @Override
    protected DriverManagerDataSource newReplicaDataSource() {
        DriverManagerDataSource ds = new DriverManagerDataSource(
                mysql.getJdbcUrl(), mysql.getUsername(), mysql.getPassword());
        ds.setDriverClassName(mysql.getDriverClassName());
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
                SELECT `status`, attempts, claim_token,
                       DATE_FORMAT(execute_at, '%Y-%m-%dT%H:%i:%s.%f') AS execute_at,
                       DATE_FORMAT(lease_until, '%Y-%m-%dT%H:%i:%s.%f') AS lease_until,
                       DATE_FORMAT(finished_at, '%Y-%m-%dT%H:%i:%s.%f') AS finished_at,
                       last_error
                FROM deferx_task WHERE id = ?
                """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setBytes(1, uuidToBytes(taskId));
            try (ResultSet rs = ps.executeQuery()) {
                assertThat(rs.next()).as("独立连接应查到任务 %s", taskId).isTrue();
                byte[] tokenBytes = rs.getBytes("claim_token");
                return new TaskRow(
                        rs.getShort("status"),
                        rs.getInt("attempts"),
                        tokenBytes == null ? null : bytesToUuid(tokenBytes),
                        parseMysqlUtcNullable(rs.getString("execute_at")),
                        parseMysqlUtcNullable(rs.getString("lease_until")),
                        parseMysqlUtcNullable(rs.getString("finished_at")),
                        rs.getString("last_error")
                );
            }
        }
    }

    private static Instant parseMysqlUtcNullable(String raw) {
        return raw == null ? null : LocalDateTime.parse(raw, MYSQL_READ_UTC).toInstant(ZoneOffset.UTC);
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
