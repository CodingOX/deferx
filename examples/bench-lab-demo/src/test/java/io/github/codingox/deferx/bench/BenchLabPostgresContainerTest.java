package io.github.codingox.deferx.bench;

import org.junit.jupiter.api.AfterAll;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;

/**
 * PostgreSQL 15 压测靶场端到端容器测试（直接加载 {@code docs/sql/deferx-postgresql.sql}）。
 *
 * @author CodingOX
 * @since 2026-12-26
 */
class BenchLabPostgresContainerTest extends AbstractBenchLabContainerTest {

    private static final String POSTGRES_15_IMAGE =
            "docker.io/library/postgres:15@sha256:dc4093953f104054d485ef4829eb20b7e72d7aec8851de75408333d4002f9dcd";

    private static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>(
            DockerImageName.parse(POSTGRES_15_IMAGE).asCompatibleSubstituteFor("postgres"))
            .withDatabaseName("deferx_bench")
            .withUsername("deferx_test")
            .withPassword("deferx_test_pwd")
            .withStartupTimeout(Duration.ofSeconds(120));

    @DynamicPropertySource
    static void configureDatasource(DynamicPropertyRegistry registry) {
        if (!POSTGRES.isRunning()) {
            POSTGRES.start();
        }
        initAuthoritativeSchema(POSTGRES, false, "docs/sql/deferx-postgresql.sql");
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
        registry.add("spring.datasource.driver-class-name", POSTGRES::getDriverClassName);
    }

    @AfterAll
    static void stopContainer() {
        if (POSTGRES.isRunning()) {
            POSTGRES.stop();
        }
    }

    @Override
    protected String expectedDialect() {
        return "postgresql";
    }
}
