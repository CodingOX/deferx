package io.github.codingox.deferx.demo.kotlin

import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.TestInstance
import org.junit.jupiter.api.Timeout
import org.testcontainers.containers.JdbcDatabaseContainer
import org.testcontainers.containers.PostgreSQLContainer
import org.testcontainers.utility.DockerImageName
import java.time.Duration

/** 专用临时容器子类，使 Testcontainers 的 SELF 链式返回类型在 Kotlin 下可用。 */
private class DemoPostgresContainer(image: DockerImageName) : PostgreSQLContainer<DemoPostgresContainer>(image)

/** PostgreSQL 15.20（官方开源镜像，精确版本标签，临时端口，仅本用例独占使用）。 */
@Tag("postgres15")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class Postgres15KotlinDemoContainerTest : AbstractKotlinDemoContainerTest() {

    private var postgres: DemoPostgresContainer? = null

    @BeforeAll
    @Timeout(180)
    fun startContainer() {
        val image = DockerImageName.parse("postgres:15.20").asCompatibleSubstituteFor("postgres")
        val started = DemoPostgresContainer(image)
            .withDatabaseName("deferx_kotlin_demo")
            .withUsername("deferx_test")
            .withPassword("deferx_test_pwd")
            .withStartupTimeout(Duration.ofSeconds(120))
        started.start()
        postgres = started
        initializeSchema()
    }

    @AfterAll
    fun stopContainer() {
        postgres?.stop()
    }

    override val container: JdbcDatabaseContainer<*>
        get() = postgres!!

    override val isMySql: Boolean
        get() = false

    override val label: String
        get() = "PostgreSQL-15.20"

    override val ddlRelativePath: String
        get() = "docs/sql/deferx-postgresql.sql"
}
