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
 * Issue #9 C2 切片 6 共享断言：无路由过期恢复按全局 10 秒退避、记录原因、不进监听。
 *
 * @author CodingOX
 * @since 2026-12-24
 */
abstract class AbstractC2UnroutedExpiredRecoveryContainerTest {

    private static final short STATUS_PENDING = 0;
    /** 恢复循环默认 10s，给一次扫描留余量。 */
    private static final Duration RECOVERY_WAIT = Duration.ofSeconds(15);

    protected abstract C2RetryContainerHarness harness();

    @BeforeEach
    void cleanTables() throws SQLException {
        ListenerGate.reset();
        harness().truncateTasks();
    }

    @Test
    void shouldRecoverUnroutedExpiredLeaseWithGlobalBackoffWithoutEnteringListener() throws SQLException {
        UUID taskId = harness().insertExpiredUnroutedProcessing(90006L);

        ObservedPending pending = harness().awaitRecoveredPending(taskId, RECOVERY_WAIT);
        // 同一次 UPDATE 的时间差不受观察连接轮询延迟影响。
        Duration backoff = Duration.between(pending.row().updatedAt(), pending.row().executeAt());
        // 未知类型不能按业务键定位，按任务 ID 独立核对公开快照的冻结额度。
        var snapshot = harness().scheduler().find(taskId).orElseThrow();
        org.assertj.core.api.Assertions.assertThat(snapshot.maxAttempts()).isEqualTo(5);
        org.assertj.core.api.Assertions.assertThat(snapshot.attempts()).isEqualTo(1);

        assertSoftly(softly -> {
            softly.assertThat(pending.row().status()).as("无路由过期恢复须回写 PENDING").isEqualTo(STATUS_PENDING);
            softly.assertThat(pending.row().attempts()).as("恢复不得再追加次数").isEqualTo(1);
            softly.assertThat(pending.row().maxAttempts()).as("创建上限保持 5").isEqualTo(5);
            softly.assertThat(pending.row().claimToken()).as("恢复须清空 claim_token").isNull();
            softly.assertThat(pending.row().leaseUntil()).as("恢复须清空租约").isNull();
            softly.assertThat(backoff).as("execute_at 减 updated_at 必须精确等于全局 10s")
                    .isEqualTo(C2RetryContainerHarness.GLOBAL_INITIAL_BACKOFF);
            softly.assertThat(pending.row().lastError()).as("须记录无路由原因").isEqualTo("ROUTE:missing");
            softly.assertThat(ListenerGate.invocations.get()).as("无路由过期恢复不得进入任何监听").isZero();
        });
        System.out.println("[C2-S6 无路由过期恢复] persistedBackoff=" + backoff + " " + pending.row());
    }
}
