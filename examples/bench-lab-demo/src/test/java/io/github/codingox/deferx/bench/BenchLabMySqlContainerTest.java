package io.github.codingox.deferx.bench;

import org.junit.jupiter.api.AfterAll;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;

/**
 * MySQL 8.0.45 压测靶场端到端容器测试（直接加载 {@code docs/sql/deferx-mysql.sql}）。
 *
 * @author CodingOX
 * @since 2026-12-26
 */
class BenchLabMySqlContainerTest extends AbstractBenchLabContainerTest {

    private static final String MYSQL_80_IMAGE =
            "docker.io/library/mysql:8.0.45@sha256:529b4afa138686871cf698617ef6e347a857179fa2c58e6811b6c20862a1cd6a";

    private static final MySQLContainer<?> MYSQL = new MySQLContainer<>(
            DockerImageName.parse(MYSQL_80_IMAGE).asCompatibleSubstituteFor("mysql"))
            .withCommand(
                    "--character-set-server=utf8mb4",
                    "--collation-server=utf8mb4_unicode_ci",
                    "--sql-mode=STRICT_TRANS_TABLES,NO_ENGINE_SUBSTITUTION,ERROR_FOR_DIVISION_BY_ZERO"
            )
            .withDatabaseName("deferx_bench")
            .withUsername("deferx_test")
            .withPassword("deferx_test_pwd")
            .withStartupTimeout(Duration.ofSeconds(180))
            .withUrlParam("useUnicode", "true")
            .withUrlParam("characterEncoding", "UTF-8")
            .withUrlParam("connectionTimeZone", "UTC")
            .withUrlParam("forceConnectionTimeZoneToSession", "true")
            .withUrlParam("useSSL", "false")
            .withUrlParam("allowPublicKeyRetrieval", "true");

    @DynamicPropertySource
    static void configureDatasource(DynamicPropertyRegistry registry) {
        if (!MYSQL.isRunning()) {
            MYSQL.start();
        }
        initAuthoritativeSchema(MYSQL, true, "docs/sql/deferx-mysql.sql");
        registry.add("spring.datasource.url", MYSQL::getJdbcUrl);
        registry.add("spring.datasource.username", MYSQL::getUsername);
        registry.add("spring.datasource.password", MYSQL::getPassword);
        registry.add("spring.datasource.driver-class-name", MYSQL::getDriverClassName);
    }

    @AfterAll
    static void stopContainer() {
        if (MYSQL.isRunning()) {
            MYSQL.stop();
        }
    }

    @Override
    protected String expectedDialect() {
        return "mysql";
    }
}
