package io.github.codingox.deferx.scheduler;

import io.github.codingox.deferx.DeferXSnapshot;
import io.github.codingox.deferx.scheduler.support.C2RetryContainerHarness;
import io.github.codingox.deferx.scheduler.support.C2RetryContainerHarness.ListenerGate;
import io.github.codingox.deferx.scheduler.support.C2RetryContainerHarness.ObservedFailed;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.sql.SQLException;
import java.time.Duration;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.SoftAssertions.assertSoftly;

/**
 * Issue #9 C2 切片 8 共享断言：创建上限 1、当前全局配置 5，过期恢复直接 FAILED，不追加额度、不进监听。
 *
 * @author CodingOX
 * @since 2026-12-24
 */
abstract class AbstractC2CreateCapOneExpiredRecoveryContainerTest {

    private static final short STATUS_FAILED = 4;
    /** 恢复循环默认 10s，给一次扫描留余量。 */
    private static final Duration RECOVERY_WAIT = Duration.ofSeconds(15);

    protected abstract C2RetryContainerHarness harness();

    @BeforeEach
    void cleanTables() throws SQLException {
        ListenerGate.reset();
        harness().truncateTasks();
    }

    @Test
    void shouldRecoverExpiredLeaseAsFailedWithoutAddingQuotaWhenCreateCapIsOne() throws SQLException {
        UUID taskId = harness().insertExpiredRoutedCap1Processing(90008L);

        ObservedFailed failed = harness().awaitRecoveredFailed(taskId, RECOVERY_WAIT);
        Optional<DeferXSnapshot> snapshot = harness().scheduler().find(taskId);

        assertSoftly(softly -> {
            softly.assertThat(failed.row().status()).as("创建上限 1 过期恢复应写 FAILED").isEqualTo(STATUS_FAILED);
            softly.assertThat(failed.row().attempts()).as("恢复不得再追加次数").isEqualTo(1);
            softly.assertThat(failed.row().maxAttempts()).as("当前全局 5 不得追加额度").isEqualTo(1);
            softly.assertThat(failed.row().claimToken()).as("终态须清空 claim_token").isNull();
            softly.assertThat(failed.row().claimedAt()).as("终态须清空 claimed_at").isNull();
            softly.assertThat(failed.row().leaseUntil()).as("终态须清空 lease_until").isNull();
            softly.assertThat(failed.row().executionDeadline()).as("终态须清空 execution_deadline").isNull();
            softly.assertThat(failed.row().finishedAt()).as("已确认最终失败须写终态时间").isNotNull();
            softly.assertThat(failed.row().activeKeyPresent()).as("最终失败须释放活跃唯一键").isFalse();
            softly.assertThat(failed.row().lastError()).as("须记录租约过期原因").isEqualTo("LEASE:expired");
            softly.assertThat(failed.row().lastError())
                    .as("恢复不得误入监听失败回写")
                    .doesNotStartWith("LISTENER:");
            softly.assertThat(ListenerGate.invocations.get()).as("额度耗尽的过期恢复不得进入监听").isZero();
            softly.assertThat(snapshot).as("已确认最终失败不再作为活跃快照可见").isEmpty();
        });
        System.out.println("[C2-S8 创建上限1过期恢复终态] " + failed.row() + " observedAt=" + failed.observedAt());
    }
}
