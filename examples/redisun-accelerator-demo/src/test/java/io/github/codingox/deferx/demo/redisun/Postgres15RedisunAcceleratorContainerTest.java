package io.github.codingox.deferx.demo.redisun;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Timeout;
import org.testcontainers.containers.JdbcDatabaseContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;

/**
 * PostgreSQL 15 × Redis 6.2.24 redisun Tier 1 容器测试。
 *
 * @author CodingOX
 * @since 2026-12-29
 */
@Tag("postgres15")
class Postgres15RedisunAcceleratorContainerTest extends AbstractRedisunAcceleratorContainerTest {

    private static final String POSTGRES_15_IMAGE =
            "docker.io/library/postgres:15@sha256:dc4093953f104054d485ef4829eb20b7e72d7aec8851de75408333d4002f9dcd";

    private PostgreSQLContainer<?> postgres;

    @BeforeAll
    @Timeout(180)
    void startPostgres() {
        DockerImageName image = DockerImageName.parse(POSTGRES_15_IMAGE).asCompatibleSubstituteFor("postgres");
        postgres = new PostgreSQLContainer<>(image)
                .withDatabaseName("deferx_demo")
                .withUsername("deferx_test")
                .withPassword("deferx_test_pwd")
                .withStartupTimeout(Duration.ofSeconds(120));
        postgres.start();
        initSchema();
    }

    @AfterAll
    void stopPostgres() {
        if (postgres != null) {
            postgres.stop();
        }
    }

    @Override
    protected JdbcDatabaseContainer<?> database() {
        return postgres;
    }

    @Override
    protected String label() {
        return "PostgreSQL-15";
    }

    @Override
    protected String ddlRelativePath() {
        return "docs/sql/deferx-postgresql.sql";
    }
}
