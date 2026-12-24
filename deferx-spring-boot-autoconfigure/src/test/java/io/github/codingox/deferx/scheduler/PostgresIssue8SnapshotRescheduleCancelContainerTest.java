package io.github.codingox.deferx.scheduler;

import io.github.codingox.deferx.probe.BaselineDatabaseContainers;
import io.github.codingox.deferx.scheduler.support.Issue8ContainerHarness;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Timeout;
import org.testcontainers.containers.PostgreSQLContainer;

import java.sql.SQLException;

/**
 * Issue #8 PostgreSQL 15：活跃快照、改期与支付后取消。
 *
 * @author CodingOX
 * @since 2026-12-24
 */
@Tag("container")
@Timeout(60)
class PostgresIssue8SnapshotRescheduleCancelContainerTest extends AbstractIssue8SnapshotRescheduleCancelContainerTest {

    private static PostgreSQLContainer<?> container;
    private static Issue8ContainerHarness harness;

    @BeforeAll
    @Timeout(180)
    static void startUp() throws SQLException {
        container = BaselineDatabaseContainers.newPostgresContainer();
        container.start();
        harness = Issue8ContainerHarness.start(container, Issue8ContainerHarness.Dialect.POSTGRES);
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
    protected Issue8ContainerHarness harness() {
        return harness;
    }
}
