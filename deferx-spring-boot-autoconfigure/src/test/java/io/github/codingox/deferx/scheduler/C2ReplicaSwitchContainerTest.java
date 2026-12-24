package io.github.codingox.deferx.scheduler;

import io.github.codingox.deferx.RescheduleResult;
import io.github.codingox.deferx.internal.event.DeferXEventRegistry;
import io.github.codingox.deferx.probe.BaselineDatabaseContainers;
import io.github.codingox.deferx.scheduler.support.C2RetryContainerHarness;
import io.github.codingox.deferx.scheduler.support.C2RetryContainerHarness.Cap1TimeoutEvent;
import io.github.codingox.deferx.scheduler.support.C2RetryContainerHarness.Dialect;
import io.github.codingox.deferx.scheduler.support.C2RetryContainerHarness.ListenerGate;
import io.github.codingox.deferx.scheduler.support.C2RetryContainerHarness.OrderTimeoutEvent;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.testcontainers.containers.JdbcDatabaseContainer;

import java.sql.Connection;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * C2-02：同一数据库先由停用消费的创建副本写入，再由不同配置的新上下文独立裁决。
 *
 * @author CodingOX
 * @since 2026-12-24
 */
@Tag("container")
@Timeout(240)
class C2ReplicaSwitchContainerTest {

    @Test
    void mysqlShouldKeepCreationQuotaAcrossReplicas() throws Exception {
        verifySwitch(BaselineDatabaseContainers.newMySqlContainer(), Dialect.MYSQL);
    }

    @Test
    void postgresShouldKeepCreationQuotaAcrossReplicas() throws Exception {
        verifySwitch(BaselineDatabaseContainers.newPostgresContainer(), Dialect.POSTGRES);
    }

    private void verifySwitch(JdbcDatabaseContainer<?> container, Dialect dialect) throws Exception {
        try (container) {
            container.start();
            UUID ordinary;
            UUID expired;
            UUID terminal;
            Instant ordinaryRetry;
            Instant expiredRetry;
            try (var creator = C2RetryContainerHarness.startCreator(container, dialect)) {
                assertPolicy(creator, "C2_CAP1_TIMEOUT", 5, 60);
                assertPolicy(creator, "C2_ORDER_TIMEOUT", 1, 60);
                ordinary = creator.scheduleDueCap1Order(21001L);
                expired = creator.scheduleDueCap1Order(21002L);
                terminal = creator.scheduleDueOrder(21003L);
                try (Connection conn = creator.openIndependentConnection()) {
                    for (UUID id : new UUID[]{ordinary, expired, terminal}) {
                        var row = creator.readTask(conn, id);
                        assertThat(row.status()).isZero();
                        assertThat(row.attempts()).isZero();
                        assertThat(row.maxAttempts()).isEqualTo(id.equals(terminal) ? 1 : 5);
                    }
                }
                // 只模拟领取与过期。反向任务暂缓到第二轮，避免两种监听共享观测器。
                creator.expireFirstClaim(expired);
                assertThat(creator.scheduler().reschedule(terminal, Instant.parse("2090-01-01T00:00:00Z")))
                        .isEqualTo(RescheduleResult.RESCHEDULED);
            }

            ListenerGate.reset();
            try (var judge = C2RetryContainerHarness.startDecisionReplica(container, dialect, 1)) {
                assertPolicy(judge, "C2_CAP1_TIMEOUT", 1, 20);
                ordinaryRetry = assertPending(judge, ordinary, 21001L, "LISTENER:RuntimeException");
                assertListener(ordinary, 5);
                expiredRetry = assertPending(judge, expired, 21002L, "LEASE:expired");
                assertListener(ordinary, 5);
            }

            ListenerGate.reset();
            try (var judge = C2RetryContainerHarness.startDecisionReplica(container, dialect, 5)) {
                assertPolicy(judge, "C2_ORDER_TIMEOUT", 5, 20);
                // 再次切换全局上限，独立确认前一轮已持久化的两个重试时间均未被重算。
                assertThat(judge.scheduler().find(ordinary).orElseThrow().executeAt()).isEqualTo(ordinaryRetry);
                assertThat(judge.scheduler().find(expired).orElseThrow().executeAt()).isEqualTo(expiredRetry);
                assertThat(judge.scheduler().reschedule(terminal, Instant.parse("2020-01-01T00:00:00Z")))
                        .isEqualTo(RescheduleResult.RESCHEDULED);
                var failed = judge.awaitRecoveredFailed(terminal, Duration.ofSeconds(5)).row();
                assertListener(terminal, 1);
                assertThat(failed.status()).isEqualTo((short) 4);
                assertThat(failed.attempts()).isOne();
                assertThat(failed.maxAttempts()).isOne();
                assertThat(failed.lastError()).isEqualTo("LISTENER:RuntimeException");
                assertThat(failed.activeKeyPresent()).isFalse();
                assertThat(failed.finishedAt()).isNotNull();
                assertThat(judge.scheduler().find(terminal)).isEmpty();
                assertThat(judge.scheduler().find(OrderTimeoutEvent.class, 21003L)).isEmpty();
                System.out.println("[C2-02 1→5] " + dialect + " " + failed);
            }
        }
    }

    private void assertPolicy(C2RetryContainerHarness replica, String event, int cap, int seconds) {
        var metadata = replica.context().getBean(DeferXEventRegistry.class).findByTypeName(event);
        assertThat(metadata.resolvedMaxAttempts()).isEqualTo(cap);
        assertThat(metadata.resolvedInitialBackoff()).isEqualTo(Duration.ofSeconds(seconds));
        System.out.println("[C2-02] " + event + " 监听上限=" + cap + " 退避秒=" + seconds);
    }

    private void assertListener(UUID id, int cap) {
        assertThat(ListenerGate.invocations.get()).isOne();
        assertThat(ListenerGate.executionId.get()).isEqualTo(id);
        assertThat(ListenerGate.attempt.get()).isOne();
        assertThat(ListenerGate.maxAttempts.get()).isEqualTo(cap);
        System.out.println("[C2-02 监听] executionId=" + id + " maxAttempts=" + cap);
    }

    private Instant assertPending(C2RetryContainerHarness replica, UUID id, long key, String error) throws Exception {
        var row = replica.awaitPendingWithLastError(id, Duration.ofSeconds(15)).row();
        assertThat(row.attempts()).isOne();
        assertThat(row.maxAttempts()).isEqualTo(5);
        assertThat(row.lastError()).isEqualTo(error);
        assertThat(row.claimToken()).isNull();
        assertThat(row.activeKeyPresent()).isTrue();
        var snapshot = replica.scheduler().find(id).orElseThrow();
        assertThat(snapshot.maxAttempts()).isEqualTo(5);
        assertThat(snapshot.attempts()).isOne();
        assertThat(replica.scheduler().find(Cap1TimeoutEvent.class, key)).contains(snapshot);
        // 同一条 UPDATE 写 updated_at 和 execute_at，不拿观察连接的轮询时延充当退避。
        try (Connection conn = replica.openIndependentConnection();
             var ps = conn.prepareStatement("SELECT updated_at FROM deferx_task WHERE business_key = ?")) {
            ps.setString(1, Long.toString(key));
            try (var rs = ps.executeQuery()) {
                assertThat(rs.next()).isTrue();
                var decision = replica.dialect() == Dialect.MYSQL
                        ? rs.getObject(1, java.time.LocalDateTime.class).toInstant(java.time.ZoneOffset.UTC)
                        : rs.getObject(1, java.time.OffsetDateTime.class).toInstant();
                assertThat(row.executeAt()).isEqualTo(decision.plusSeconds(20));
                assertThat(snapshot.executeAt()).isEqualTo(row.executeAt());
                System.out.println("[C2-02 5→1] " + replica.dialect() + " " + id + " updatedAt=" + decision + " " + row);
            }
        }
        return row.executeAt();
    }
}
