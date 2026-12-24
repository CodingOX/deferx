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
 * Issue #9 C2 切片 8：PostgreSQL 15.20 创建上限 1 过期恢复直接 FAILED，不追加额度。
 *
 * @author CodingOX
 * @since 2026-12-24
 */
@Tag("container")
@Timeout(60)
class PostgresC2CreateCapOneExpiredRecoveryContainerTest extends AbstractC2CreateCapOneExpiredRecoveryContainerTest {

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
