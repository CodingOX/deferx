package io.github.codingox.deferx.scheduler;

import io.github.codingox.deferx.ActiveTaskStatus;
import io.github.codingox.deferx.DeferXSnapshot;
import io.github.codingox.deferx.scheduler.support.C2RetryContainerHarness;
import io.github.codingox.deferx.scheduler.support.C2RetryContainerHarness.ListenerGate;
import io.github.codingox.deferx.scheduler.support.C2RetryContainerHarness.ObservedPending;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.sql.SQLException;
import java.time.Duration;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.SoftAssertions.assertSoftly;

/**
 * Issue #9 C2 切片 7 共享断言：有路由过期恢复按当前监听 20 秒退避、记录原因、不进监听。
 *
 * @author CodingOX
 * @since 2026-12-24
 */
abstract class AbstractC2RoutedExpiredRecoveryContainerTest {

    private static final short STATUS_PENDING = 0;
    /** 恢复循环默认 10s，给一次扫描留余量。 */
    private static final Duration RECOVERY_WAIT = Duration.ofSeconds(15);
    private static final Duration BACKOFF_SKEW = Duration.ofMillis(500);

    protected abstract C2RetryContainerHarness harness();

    @BeforeEach
    void cleanTables() throws SQLException {
        ListenerGate.reset();
        harness().truncateTasks();
    }

    @Test
    void shouldRecoverRoutedExpiredLeaseWithListenerBackoffWithoutEnteringListener() throws SQLException {
        UUID taskId = harness().insertExpiredRoutedProcessing(90007L);

        ObservedPending pending = harness().awaitRecoveredPending(taskId, RECOVERY_WAIT);
        Duration remaining = Duration.between(pending.observedAt(), pending.row().executeAt());
        Optional<DeferXSnapshot> snapshot = harness().scheduler().find(taskId);

        assertSoftly(softly -> {
            softly.assertThat(pending.row().status()).as("有路由过期恢复须回写 PENDING").isEqualTo(STATUS_PENDING);
            softly.assertThat(pending.row().attempts()).as("恢复不得再追加次数").isEqualTo(1);
            softly.assertThat(pending.row().maxAttempts()).as("创建上限保持 5").isEqualTo(5);
            softly.assertThat(pending.row().claimToken()).as("恢复须清空 claim_token").isNull();
            softly.assertThat(pending.row().leaseUntil()).as("恢复须清空租约").isNull();
            softly.assertThat(remaining)
                    .as("有路由过期恢复必须走当前监听 20s，不得用全局 10s")
                    .isGreaterThan(C2RetryContainerHarness.GLOBAL_INITIAL_BACKOFF)
                    .isLessThanOrEqualTo(C2RetryContainerHarness.LISTENER_INITIAL_BACKOFF.plus(BACKOFF_SKEW));
            softly.assertThat(pending.row().lastError()).as("须记录租约过期原因").isEqualTo("LEASE:expired");
            softly.assertThat(pending.row().lastError())
                    .as("恢复不得误入监听失败回写")
                    .doesNotStartWith("LISTENER:");
            softly.assertThat(ListenerGate.invocations.get()).as("有路由过期恢复不得进入监听").isZero();
            softly.assertThat(snapshot).as("公开快照应对等待重试的 PENDING 可见").isPresent();
            snapshot.ifPresent(view -> {
                softly.assertThat(view.status()).isEqualTo(ActiveTaskStatus.PENDING);
                softly.assertThat(view.attempts()).isEqualTo(1);
                softly.assertThat(view.maxAttempts()).isEqualTo(5);
                softly.assertThat(view.executeAt()).isEqualTo(pending.row().executeAt());
            });
        });
        System.out.println("[C2-S7 有路由过期恢复] remainingBackoff=" + remaining + " " + pending.row());
    }
}
