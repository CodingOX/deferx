package io.github.codingox.deferx.scheduler;

import io.github.codingox.deferx.scheduler.support.C2RetryContainerHarness;
import io.github.codingox.deferx.scheduler.support.C2RetryContainerHarness.ListenerGate;
import io.github.codingox.deferx.scheduler.support.C2RetryContainerHarness.ObservedPending;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.sql.SQLException;
import java.time.Duration;
import java.util.UUID;

import static org.assertj.core.api.SoftAssertions.assertSoftly;

/**
 * Issue #9 C2 切片 4 共享断言：领取后无路由不得进监听，按全局 10 秒退避。
 *
 * @author CodingOX
 * @since 2026-12-24
 */
abstract class AbstractC2UnroutedClaimRetryContainerTest {

    private static final short STATUS_PENDING = 0;
    private static final Duration PENDING_WAIT = Duration.ofSeconds(5);
    private static final Duration BACKOFF_SKEW = Duration.ofMillis(500);

    protected abstract C2RetryContainerHarness harness();

    @BeforeEach
    void cleanTables() throws SQLException {
        harness().truncateTasks();
    }

    @Test
    void shouldRetryUnroutedClaimWithGlobalBackoffWithoutEnteringListener() throws SQLException {
        UUID taskId = harness().insertUnroutedDueTask(90004L);

        ObservedPending pending = harness().awaitPendingWithLastError(taskId, PENDING_WAIT);
        Duration remaining = Duration.between(pending.observedAt(), pending.row().executeAt());

        assertSoftly(softly -> {
            softly.assertThat(pending.row().status()).as("无路由领取失败须回写 PENDING").isEqualTo(STATUS_PENDING);
            softly.assertThat(pending.row().attempts()).as("回写不得再追加次数").isEqualTo(1);
            softly.assertThat(pending.row().claimToken()).as("重试须清空 claim_token").isNull();
            softly.assertThat(pending.row().leaseUntil()).as("重试须清空租约").isNull();
            softly.assertThat(remaining)
                    .as("无路由必须走全局 10s，不得用监听 overlay 20s")
                    .isCloseTo(C2RetryContainerHarness.GLOBAL_INITIAL_BACKOFF, BACKOFF_SKEW);
            softly.assertThat(remaining)
                    .as("不得误用监听 20s overlay")
                    .isLessThan(C2RetryContainerHarness.LISTENER_INITIAL_BACKOFF.minus(Duration.ofSeconds(5)));
            softly.assertThat(pending.row().lastError()).as("须记录无路由原因").isNotBlank();
            softly.assertThat(ListenerGate.invocations.get()).as("无路由不得进入任何监听").isZero();
        });
        System.out.println("[C2-S4 无路由全局退避] remainingBackoff=" + remaining + " " + pending.row());
    }
}
