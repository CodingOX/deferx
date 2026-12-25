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
 * MySQL 5.7.44（linux/amd64）订单超时关单示范容器测试。
 *
 * @author CodingOX
 * @since 2026-12-25
 */
@Tag("mysql57")
class MySql57OrderTimeoutDemoContainerTest extends AbstractOrderTimeoutDemoContainerTest {

    private static final String MYSQL_57_IMAGE =
            "docker.io/library/mysql:5.7.44@sha256:4bc6bc963e6d8443453676cae56536f4b8156d78bae03c0145cbe47c2aad73bb";

    private MySQLContainer<?> mysql;

    @BeforeAll
    @Timeout(240)
    void startContainer() {
        DockerImageName image = DockerImageName.parse(MYSQL_57_IMAGE).asCompatibleSubstituteFor("mysql");
        mysql = new MySQLContainer<>(image)
                // MySQL 5.7.44 无原生 arm64 镜像，显式声明 linux/amd64
                .withCreateContainerCmdModifier(cmd -> cmd.withPlatform("linux/amd64"))
                .withCommand(
                        "--character-set-server=utf8mb4",
                        "--collation-server=utf8mb4_unicode_ci",
                        "--sql-mode=STRICT_TRANS_TABLES,NO_ENGINE_SUBSTITUTION,ERROR_FOR_DIVISION_BY_ZERO,NO_AUTO_CREATE_USER"
                )
                .withDatabaseName("deferx_demo")
                .withUsername("deferx_test")
                .withPassword("deferx_test_pwd")
                .withStartupTimeout(Duration.ofSeconds(180))
                .withUrlParam("useUnicode", "true")
                .withUrlParam("characterEncoding", "UTF-8")
                .withUrlParam("connectionTimeZone", "UTC")
                .withUrlParam("forceConnectionTimeZoneToSession", "true")
                .withUrlParam("useSSL", "false");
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
        return "MySQL-5.7.44";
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
