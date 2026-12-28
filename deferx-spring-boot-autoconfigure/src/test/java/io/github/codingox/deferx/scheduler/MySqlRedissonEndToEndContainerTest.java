package io.github.codingox.deferx.scheduler;

import io.github.codingox.deferx.probe.BaselineDatabaseContainers;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.JdbcDatabaseContainer;
import org.testcontainers.containers.MySQLContainer;

import java.sql.SQLException;

/**
 * MySQL 5.7.44 + Redis 6.2 + RedissonConnectionFactory 端到端 L2 验收测试。
 */
@Tag("container")
class MySqlRedissonEndToEndContainerTest extends AbstractRedissonEndToEndContainerTest {

    private static MySQLContainer<?> mysql;
    private static GenericContainer<?> redis;

    @BeforeAll
    static void startContainers() throws SQLException {
        mysql = BaselineDatabaseContainers.newMySqlContainer();
        redis = newRedis62Container();
        mysql.start();
        redis.start();
        initializeSchema(mysql, true);
    }

    @AfterAll
    static void stopContainers() {
        if (redis != null) {
            redis.stop();
        }
        if (mysql != null) {
            mysql.stop();
        }
    }

    @Override
    protected JdbcDatabaseContainer<?> databaseContainer() {
        return mysql;
    }

    @Override
    protected GenericContainer<?> redisContainer() {
        return redis;
    }

    @Override
    protected boolean isMySql() {
        return true;
    }

    @Override
    protected String dbLabel() {
        return "mysql";
    }
}
