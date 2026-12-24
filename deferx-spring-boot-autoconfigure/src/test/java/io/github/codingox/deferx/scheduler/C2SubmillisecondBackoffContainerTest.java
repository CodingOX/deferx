package io.github.codingox.deferx.scheduler;

import io.github.codingox.deferx.probe.BaselineDatabaseContainers;
import io.github.codingox.deferx.scheduler.support.C2RetryContainerHarness;
import io.github.codingox.deferx.scheduler.support.C2RetryContainerHarness.Dialect;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.testcontainers.containers.JdbcDatabaseContainer;

import java.time.Duration;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * C2-06：通过真实配置绑定、无路由失败回写和独立连接核对亚毫秒初值没有提前截断。
 *
 * @author CodingOX
 * @since 2026-12-24
 */
@Tag("container")
@Timeout(180)
class C2SubmillisecondBackoffContainerTest {

    @Test
    void mysqlShouldKeepFractionUntilExponentiation() throws Exception {
        verify(BaselineDatabaseContainers.newMySqlContainer(), Dialect.MYSQL);
    }

    @Test
    void postgresShouldKeepFractionUntilExponentiation() throws Exception {
        verify(BaselineDatabaseContainers.newPostgresContainer(), Dialect.POSTGRES);
    }

    private void verify(JdbcDatabaseContainer<?> container, Dialect dialect) throws Exception {
        try (container) {
            container.start();
            UUID id;
            try (var creator = C2RetryContainerHarness.startCreator(container, dialect)) {
                id = creator.insertUnroutedDueTask(22006L);
                // 独占空容器，创建端禁用 Worker。只预置历史次数与额度，不模拟退避结果。
                try (var conn = creator.openIndependentConnection();
                     var ps = conn.prepareStatement("""
                             UPDATE deferx_task SET attempts = 14, max_attempts = 16
                             WHERE business_key = ? AND attempts = 0
                             """)) {
                    ps.setString(1, "22006");
                    assertThat(ps.executeUpdate()).isOne();
                    assertThat(creator.readTask(conn, id).attempts()).isEqualTo(14);
                }
            }

            // 第 15 次失败应退避 0.5ms × 2^14 = 8192ms。先取整会变为 0 或 16384ms。
            // 让可观测窗口远大于扫描周期，不靠抢读一条仅待领 1ms 的行来验证精度。
            try (var worker = C2RetryContainerHarness.startDecisionReplica(
                    container, dialect, 16, Duration.ofNanos(500_000))) {
                var pending = worker.awaitPendingWithLastError(id, Duration.ofSeconds(6));
                var row = pending.row();
                assertThat(row.attempts()).isEqualTo(15);
                assertThat(row.maxAttempts()).isEqualTo(16);
                assertThat(row.claimToken()).isNull();
                assertThat(row.lastError()).isEqualTo("ROUTE:missing");
                assertThat(Duration.between(row.updatedAt(), row.executeAt())).isEqualTo(Duration.ofMillis(8192));
                assertThat(pending.observedAt()).isBefore(row.executeAt());
                System.out.println("[C2-06] " + dialect + " taskId=" + id + " attempts=" + row.attempts()
                        + " updatedAt=" + row.updatedAt() + " executeAt=" + row.executeAt()
                        + " lastError=" + row.lastError());
            }
        }
    }
}
