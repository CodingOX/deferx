package io.github.codingox.deferx.scheduler;

import io.github.codingox.deferx.ActiveTaskStatus;
import io.github.codingox.deferx.CancelResult;
import io.github.codingox.deferx.RescheduleResult;
import io.github.codingox.deferx.ScheduleResult;
import io.github.codingox.deferx.autoconfigure.DeferXProperties;
import io.github.codingox.deferx.internal.event.DeferXEventRegistry;
import io.github.codingox.deferx.probe.BaselineDatabaseContainers;
import io.github.codingox.deferx.scheduler.support.C2RetryContainerHarness;
import io.github.codingox.deferx.scheduler.support.C2RetryContainerHarness.Cap1TimeoutEvent;
import io.github.codingox.deferx.scheduler.support.C2RetryContainerHarness.Dialect;
import io.github.codingox.deferx.scheduler.support.C2RetryContainerHarness.ListenerGate;
import io.github.codingox.deferx.scheduler.support.C2RetryContainerHarness.OrderTimeoutEvent;
import io.github.codingox.deferx.scheduler.support.C2RetryContainerHarness.RemovedRouteEvent;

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

    @Test
    void mysqlShouldUseCurrentGlobalBackoffAfterRouteRemoval() throws Exception {
        verifyRouteRemoval(BaselineDatabaseContainers.newMySqlContainer(), Dialect.MYSQL);
    }

    @Test
    void postgresShouldUseCurrentGlobalBackoffAfterRouteRemoval() throws Exception {
        verifyRouteRemoval(BaselineDatabaseContainers.newPostgresContainer(), Dialect.POSTGRES);
    }

    // 先复核恢复行冻结，再公开取消该样本。后续启动消费时库内只剩一条活跃任务。
    private void verifyRouteRemoval(JdbcDatabaseContainer<?> container, Dialect dialect) throws Exception {
        try (container) {
            container.start();
            ListenerGate.reset();
            UUID expired;
            UUID due;
            try (var creator = C2RetryContainerHarness.startCreator(container, dialect)) {
                expired = createBeforeRouteRemoval(creator, 21005L);
                creator.expireFirstClaim(expired);
                try (var conn = creator.openIndependentConnection()) {
                    var row = creator.readTask(conn, expired);
                    assertThat(row.status()).isEqualTo((short) 1);
                    assertThat(row.claimToken()).isNotNull();
                    assertThat(row.leaseUntil()).isBefore(creator.readDbNow(conn));
                    System.out.println("[C2 无路由过期预置] " + dialect + " " + expired + " " + row);
                }
            }
            Instant recoveryTime = assertGlobalRetry(container, dialect, expired, false);
            try (var creator = C2RetryContainerHarness.reopenCreator(container, dialect)) {
                assertFrozen(creator, expired, recoveryTime, "ROUTE:missing");
                assertThat(creator.scheduler().cancel(expired)).isEqualTo(CancelResult.CANCELLED);
                due = createBeforeRouteRemoval(creator, 21006L);
            }
            Instant claimTime = assertGlobalRetry(container, dialect, due, true);
            try (var observer = C2RetryContainerHarness.reopenCreator(container, dialect)) {
                assertFrozen(observer, due, claimTime, "ROUTE:missing");
            }
            assertThat(ListenerGate.invocations.get()).isZero();
        }
    }

    private UUID createBeforeRouteRemoval(C2RetryContainerHarness creator, long key) throws Exception {
        assertPolicy(creator, C2RetryContainerHarness.UNROUTED_EVENT_TYPE, 5, 60);
        var result = creator.scheduler().schedule(new RemovedRouteEvent(key),
                Instant.parse("2020-01-01T00:00:00Z"), "C2 创建后移除路由");
        assertThat(result).isInstanceOf(ScheduleResult.Created.class);
        UUID id = ((ScheduleResult.Created) result).taskId();
        try (var conn = creator.openIndependentConnection()) {
            var row = creator.readTask(conn, id);
            assertThat(row.status()).isZero();
            assertThat(row.attempts()).isZero();
            assertThat(row.maxAttempts()).isEqualTo(5);
        }
        return id;
    }

    private Instant assertGlobalRetry(JdbcDatabaseContainer<?> container, Dialect dialect, UUID id, boolean claim)
            throws Exception {
        String path = claim ? "领取" : "恢复";
        try (var judge = claim ? C2RetryContainerHarness.startClaimObserver(container, dialect, id)
                : C2RetryContainerHarness.startDecisionReplica(container, dialect, 1)) {
            assertPolicy(judge, "C2_CAP1_TIMEOUT", 1, 20);
            var retry = judge.context().getBean(DeferXProperties.class).getRetry();
            assertThat(retry.getMaxAttempts()).isOne();
            assertThat(retry.getInitialBackoff()).isEqualTo(Duration.ofSeconds(10));
            assertThat(judge.context().getBean(DeferXEventRegistry.class)
                    .findByTypeName(C2RetryContainerHarness.UNROUTED_EVENT_TYPE)).isNull();
            var row = judge.awaitPendingWithLastError(id, Duration.ofSeconds(claim ? 5 : 18)).row();
            if (claim) {
                var claimed = judge.observedClaim();
                assertThat(claimed).as("独立连接须实际看到首次领取提交").isNotNull();
                assertThat(claimed.status()).isEqualTo((short) 1);
                assertThat(claimed.claimToken()).isNotNull();
                assertThat(claimed.attempts()).isOne();
                assertThat(claimed.maxAttempts()).isEqualTo(5);
                assertThat(claimed.lastError()).isNull();
                assertThat(row.updatedAt()).isBefore(claimed.leaseUntil());
                System.out.println("[C2 无路由已领取] " + dialect + " " + id + " " + claimed);
            }
            assertThat(row.lastError()).isEqualTo("ROUTE:missing");
            assertThat(row.attempts()).isOne();
            assertThat(row.maxAttempts()).isEqualTo(5);
            assertThat(row.activeKeyPresent()).isTrue();
            assertThat(row.claimToken()).isNull();
            assertThat(row.executeAt()).isEqualTo(row.updatedAt().plusSeconds(10));
            var view = judge.scheduler().find(id).orElseThrow();
            assertThat(view.status()).isEqualTo(ActiveTaskStatus.PENDING);
            assertThat(view.maxAttempts()).isEqualTo(5);
            assertThat(view.attempts()).isOne();
            assertThat(view.executeAt()).isEqualTo(row.executeAt());
            assertThat(ListenerGate.invocations.get()).isZero();
            System.out.println("[C2 无路由" + path + "] " + dialect + " " + id + " " + row);
            return row.executeAt();
        }
    }

    private void assertFrozen(C2RetryContainerHarness observer, UUID id, Instant expected, String reason) throws Exception {
        // 验证配置已真实切回 60 秒。既核对公开快照，也核对独立连接，不触发改期。
        var retry = observer.context().getBean(DeferXProperties.class).getRetry();
        assertThat(retry.getInitialBackoff()).isEqualTo(Duration.ofSeconds(60));
        assertThat(observer.scheduler().find(id).orElseThrow().executeAt()).isEqualTo(expected);
        try (var conn = observer.openIndependentConnection()) {
            var row = observer.readTask(conn, id);
            assertThat(row.status()).isZero();
            assertThat(row.maxAttempts()).isEqualTo(5);
            assertThat(row.lastError()).isEqualTo(reason);
            assertThat(row.attempts()).isOne();
            assertThat(row.executeAt()).isEqualTo(expected);
            System.out.println("[C2 已切回 60s] " + observer.dialect() + " " + id + " " + row);
        }
    }

    private void verifySwitch(JdbcDatabaseContainer<?> container, Dialect dialect) throws Exception {
        try (container) {
            container.start();
            // 先测反向过期，避免等待恢复扫描期间前一轮的 20s 重试提前进入下一轮领取。
            verifyExpiredTerminal(container, dialect);
            UUID ordinary;
            UUID expired;
            UUID terminal;
            Instant ordinaryRetry;
            Instant expiredRetry;
            try (var creator = C2RetryContainerHarness.reopenCreator(container, dialect)) {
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

            // 当前监听退避 20s → 60s。暂停消费，仅核实落库时间不因重启而重算。
            try (var observer = C2RetryContainerHarness.reopenCreator(container, dialect)) {
                assertPolicy(observer, "C2_CAP1_TIMEOUT", 5, 60);
                assertFrozen(observer, ordinary, ordinaryRetry, "LISTENER:RuntimeException");
                assertFrozen(observer, expired, expiredRetry, "LEASE:expired");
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

    private void verifyExpiredTerminal(JdbcDatabaseContainer<?> container, Dialect dialect) throws Exception {
        UUID expiredTerminal;
        ListenerGate.reset();
        try (var creator = C2RetryContainerHarness.startCreator(container, dialect)) {
            assertPolicy(creator, "C2_ORDER_TIMEOUT", 1, 60);
            expiredTerminal = creator.scheduleDueOrder(21004L);
            try (var conn = creator.openIndependentConnection()) {
                var created = creator.readTask(conn, expiredTerminal);
                assertThat(created.maxAttempts()).isOne();
                assertThat(created.attempts()).isZero();
                System.out.println("[C2 反向创建] " + dialect + " " + expiredTerminal + " " + created);
            }
            creator.expireFirstClaim(expiredTerminal);
        }
        try (var judge = C2RetryContainerHarness.startDecisionReplica(container, dialect, 5)) {
            assertPolicy(judge, "C2_ORDER_TIMEOUT", 5, 20);
            var recovered = judge.awaitRecoveredFailed(expiredTerminal, Duration.ofSeconds(16)).row();
            assertThat(ListenerGate.invocations.get()).isZero();
            assertThat(recovered.status()).isEqualTo((short) 4);
            assertThat(recovered.attempts()).isOne();
            assertThat(recovered.maxAttempts()).isOne();
            assertThat(recovered.claimToken()).isNull();
            assertThat(recovered.leaseUntil()).isNull();
            assertThat(recovered.claimedAt()).isNull();
            assertThat(recovered.executionDeadline()).isNull();
            assertThat(recovered.lastError()).isEqualTo("LEASE:expired");
            assertThat(recovered.finishedAt()).isNotNull();
            assertThat(recovered.activeKeyPresent()).isFalse();
            assertThat(judge.scheduler().find(expiredTerminal)).isEmpty();
            assertThat(judge.scheduler().find(OrderTimeoutEvent.class, 21004L)).isEmpty();
            System.out.println("[C2 1→5 过期] " + dialect + " " + expiredTerminal + " " + recovered);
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
