package io.github.codingox.deferx.demo;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Timeout;
import org.testcontainers.containers.JdbcDatabaseContainer;
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;

/**
 * MySQL 8.0.45 订单超时关单示范容器测试。
 *
 * @author CodingOX
 * @since 2026-12-25
 */
@Tag("mysql80")
class MySql80OrderTimeoutDemoContainerTest extends AbstractOrderTimeoutDemoContainerTest {

    private static final String MYSQL_80_IMAGE =
            "docker.io/library/mysql:8.0.45@sha256:529b4afa138686871cf698617ef6e347a857179fa2c58e6811b6c20862a1cd6a";

    private MySQLContainer<?> mysql;

    @BeforeAll
    @Timeout(240)
    void startContainer() {
        DockerImageName image = DockerImageName.parse(MYSQL_80_IMAGE).asCompatibleSubstituteFor("mysql");
        mysql = new MySQLContainer<>(image)
                .withCommand(
                        "--character-set-server=utf8mb4",
                        "--collation-server=utf8mb4_unicode_ci",
                        "--sql-mode=STRICT_TRANS_TABLES,NO_ENGINE_SUBSTITUTION,ERROR_FOR_DIVISION_BY_ZERO"
                )
                .withDatabaseName("deferx_demo")
                .withUsername("deferx_test")
                .withPassword("deferx_test_pwd")
                .withStartupTimeout(Duration.ofSeconds(180))
                .withUrlParam("useUnicode", "true")
                .withUrlParam("characterEncoding", "UTF-8")
                .withUrlParam("connectionTimeZone", "UTC")
                .withUrlParam("forceConnectionTimeZoneToSession", "true")
                .withUrlParam("useSSL", "false")
                .withUrlParam("allowPublicKeyRetrieval", "true");
        mysql.start();
    }

    @AfterAll
    void stopContainer() {
        if (mysql != null) {
            mysql.stop();
        }
    }

    @Override
    protected JdbcDatabaseContainer<?> container() {
        return mysql;
    }

    @Override
    protected boolean isMySql() {
        return true;
    }

    @Override
    protected String label() {
        return "MySQL-8.0.45";
    }

    @Override
    protected String ddlRelativePath() {
        return "docs/sql/deferx-mysql.sql";
    }

    @Override
    protected String serverVersionSql() {
        return "SELECT VERSION()";
    }
}
