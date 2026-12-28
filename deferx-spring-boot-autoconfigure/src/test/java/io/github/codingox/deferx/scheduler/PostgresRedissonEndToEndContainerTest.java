package io.github.codingox.deferx.scheduler;

import io.github.codingox.deferx.probe.BaselineDatabaseContainers;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.JdbcDatabaseContainer;
import org.testcontainers.containers.PostgreSQLContainer;

import java.sql.SQLException;

/**
 * PostgreSQL 15 + Redis 6.2 + RedissonConnectionFactory 端到端 L2 验收测试。
 */
@Tag("container")
class PostgresRedissonEndToEndContainerTest extends AbstractRedissonEndToEndContainerTest {

    private static PostgreSQLContainer<?> postgres;
    private static GenericContainer<?> redis;

    @BeforeAll
    static void startContainers() throws SQLException {
        postgres = BaselineDatabaseContainers.newPostgresContainer();
        redis = newRedis62Container();
        postgres.start();
        redis.start();
        initializeSchema(postgres, false);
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
    protected JdbcDatabaseContainer<?> databaseContainer() {
        return postgres;
    }

    @Override
    protected GenericContainer<?> redisContainer() {
        return redis;
    }

    @Override
    protected boolean isMySql() {
        return false;
    }

    @Override
    protected String dbLabel() {
        return "postgres";
    }
}
