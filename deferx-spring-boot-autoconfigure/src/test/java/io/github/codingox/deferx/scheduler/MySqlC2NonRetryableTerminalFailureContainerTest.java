package io.github.codingox.deferx.scheduler;

import io.github.codingox.deferx.probe.BaselineDatabaseContainers;
import io.github.codingox.deferx.scheduler.support.C2RetryContainerHarness;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Timeout;
import org.testcontainers.containers.MySQLContainer;

import java.sql.SQLException;

/**
 * Issue #9 C2 切片 3：MySQL 5.7.44 显式不可重试异常直接 FAILED。
 *
 * @author CodingOX
 * @since 2026-12-24
 */
@Tag("container")
@Timeout(60)
class MySqlC2NonRetryableTerminalFailureContainerTest extends AbstractC2NonRetryableTerminalFailureContainerTest {

    private static MySQLContainer<?> container;
    private static C2RetryContainerHarness harness;

    @BeforeAll
    @Timeout(240)
    static void startUp() throws SQLException {
        container = BaselineDatabaseContainers.newMySqlContainer();
        container.start();
        harness = C2RetryContainerHarness.start(container, C2RetryContainerHarness.Dialect.MYSQL);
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
