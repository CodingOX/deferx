package io.github.codingox.deferx.demo.kotlin

import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.TestInstance
import org.junit.jupiter.api.Timeout
import org.testcontainers.containers.JdbcDatabaseContainer
import org.testcontainers.containers.MySQLContainer
import org.testcontainers.utility.DockerImageName
import java.time.Duration

/** 专用临时容器子类，使 Testcontainers 的 SELF 链式返回类型在 Kotlin 下可用。 */
private class DemoMySqlContainer(image: DockerImageName) : MySQLContainer<DemoMySqlContainer>(image)

/** MySQL 8.0.45（官方开源镜像，精确版本标签，临时端口，仅本用例独占使用）。 */
@Tag("mysql80")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class MySql80KotlinDemoContainerTest : AbstractKotlinDemoContainerTest() {

    private var mysql: DemoMySqlContainer? = null

    @BeforeAll
    @Timeout(240)
    fun startContainer() {
        val image = DockerImageName.parse("mysql:8.0.45").asCompatibleSubstituteFor("mysql")
        val started = DemoMySqlContainer(image)
            .withCommand(
                "--character-set-server=utf8mb4",
                "--collation-server=utf8mb4_unicode_ci",
                "--sql-mode=STRICT_TRANS_TABLES,NO_ENGINE_SUBSTITUTION,ERROR_FOR_DIVISION_BY_ZERO",
            )
            .withDatabaseName("deferx_kotlin_demo")
            .withUsername("deferx_test")
            .withPassword("deferx_test_pwd")
            .withStartupTimeout(Duration.ofSeconds(180))
            .withUrlParam("useUnicode", "true")
            .withUrlParam("characterEncoding", "UTF-8")
            .withUrlParam("connectionTimeZone", "UTC")
            .withUrlParam("forceConnectionTimeZoneToSession", "true")
            .withUrlParam("useSSL", "false")
            .withUrlParam("allowPublicKeyRetrieval", "true")
        started.start()
        mysql = started
        initializeSchema()
    }

    @AfterAll
    fun stopContainer() {
        mysql?.stop()
    }

    override val container: JdbcDatabaseContainer<*>
        get() = mysql!!

    override val isMySql: Boolean
        get() = true

    override val label: String
        get() = "MySQL-8.0.45"

    override val ddlRelativePath: String
        get() = "docs/sql/deferx-mysql.sql"
}
