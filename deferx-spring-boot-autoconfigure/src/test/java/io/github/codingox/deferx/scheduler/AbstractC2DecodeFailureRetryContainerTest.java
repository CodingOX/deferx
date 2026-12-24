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
 * Issue #9 C2 切片 5 共享断言：有路由但载荷无法解码时不得进监听，按当前监听 overlay 退避。
 *
 * @author CodingOX
 * @since 2026-12-24
 */
abstract class AbstractC2DecodeFailureRetryContainerTest {

    private static final short STATUS_PENDING = 0;
    private static final Duration PENDING_WAIT = Duration.ofSeconds(5);
    private static final Duration BACKOFF_SKEW = Duration.ofMillis(500);

    protected abstract C2RetryContainerHarness harness();

    @BeforeEach
    void cleanTables() throws SQLException {
        harness().truncateTasks();
    }

    @Test
    void shouldRetryDecodeFailureWithListenerBackoffWithoutEnteringListener() throws SQLException {
        UUID taskId = harness().insertCorruptPayloadDueTask(90005L);

        ObservedPending pending = harness().awaitPendingWithLastError(taskId, PENDING_WAIT);
        Duration remaining = Duration.between(pending.observedAt(), pending.row().executeAt());

        assertSoftly(softly -> {
            softly.assertThat(pending.row().status()).as("解码失败须回写 PENDING").isEqualTo(STATUS_PENDING);
            softly.assertThat(pending.row().attempts()).as("回写不得再追加次数").isEqualTo(1);
            softly.assertThat(pending.row().maxAttempts()).as("创建上限保持 5").isEqualTo(5);
            softly.assertThat(pending.row().claimToken()).as("重试须清空 claim_token").isNull();
            softly.assertThat(pending.row().leaseUntil()).as("重试须清空租约").isNull();
            softly.assertThat(remaining)
                    .as("有路由解码失败必须走当前监听 overlay 20s，不得用全局 10s")
                    .isCloseTo(C2RetryContainerHarness.LISTENER_INITIAL_BACKOFF, BACKOFF_SKEW);
            softly.assertThat(remaining)
                    .as("不得误用全局 10s")
                    .isGreaterThan(C2RetryContainerHarness.GLOBAL_INITIAL_BACKOFF.plus(Duration.ofSeconds(5)));
            softly.assertThat(pending.row().lastError()).as("须记录解码失败原因").isNotBlank();
            softly.assertThat(pending.row().lastError()).as("不得把非法载荷原文写入 last_error")
                    .doesNotContain(C2RetryContainerHarness.CORRUPT_PAYLOAD);
            softly.assertThat(ListenerGate.invocations.get()).as("解码失败不得进入监听").isZero();
        });
        System.out.println("[C2-S5 解码失败监听退避] remainingBackoff=" + remaining + " " + pending.row());
    }
}
