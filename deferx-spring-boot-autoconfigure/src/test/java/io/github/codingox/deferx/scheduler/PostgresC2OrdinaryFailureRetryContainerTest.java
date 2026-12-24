package io.github.codingox.deferx.scheduler;

import io.github.codingox.deferx.probe.BaselineDatabaseContainers;
import io.github.codingox.deferx.scheduler.support.C2RetryContainerHarness;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Timeout;
import org.testcontainers.containers.PostgreSQLContainer;

import java.sql.SQLException;

/**
 * Issue #9 C2 切片 1：PostgreSQL 15.20 纯 DB 普通失败按监听退避回写 PENDING。
 *
 * @author CodingOX
 * @since 2026-12-24
 */
@Tag("container")
@Timeout(60)
class PostgresC2OrdinaryFailureRetryContainerTest extends AbstractC2OrdinaryFailureRetryContainerTest {

    private static PostgreSQLContainer<?> container;
    private static C2RetryContainerHarness harness;

    @BeforeAll
    @Timeout(180)
    static void startUp() throws SQLException {
        container = BaselineDatabaseContainers.newPostgresContainer();
        container.start();
        harness = C2RetryContainerHarness.start(container, C2RetryContainerHarness.Dialect.POSTGRES);
    }

    @AfterAll
    static void tearDown() {
        if (harness != null) {
            harness.close();
        }
        if (container != null) {
            container.stop();
        }
    }

    @Override
    protected C2RetryContainerHarness harness() {
        return harness;
    }
}
