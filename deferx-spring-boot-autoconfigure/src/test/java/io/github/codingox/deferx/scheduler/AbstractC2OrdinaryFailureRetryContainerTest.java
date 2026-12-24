package io.github.codingox.deferx.scheduler;

import io.github.codingox.deferx.ActiveTaskStatus;
import io.github.codingox.deferx.DeferXSnapshot;
import io.github.codingox.deferx.probe.DualReplicaTestHarness;
import io.github.codingox.deferx.scheduler.support.C2RetryContainerHarness;
import io.github.codingox.deferx.scheduler.support.C2RetryContainerHarness.ListenerGate;
import io.github.codingox.deferx.scheduler.support.C2RetryContainerHarness.ObservedPending;
import io.github.codingox.deferx.scheduler.support.C2RetryContainerHarness.RawTask;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.aop.support.AopUtils;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.SoftAssertions.assertSoftly;

/**
 * Issue #9 C2 切片 1 共享断言：普通失败按当前监听退避回写 PENDING，且发生在原租约到期前。
 *
 * @author CodingOX
 * @since 2026-12-24
 */
abstract class AbstractC2OrdinaryFailureRetryContainerTest {

    private static final short STATUS_PROCESSING = 1;
    private static final Duration LISTENER_WAIT = Duration.ofSeconds(15);
    private static final Duration PENDING_WAIT = Duration.ofSeconds(5);
    private static final Duration BACKOFF_SKEW = Duration.ofMillis(500);

    protected abstract C2RetryContainerHarness harness();

    @BeforeEach
    void cleanTables() throws SQLException {
        harness().truncateTasks();
    }

    @Test
    void shouldWritePendingRetryWithListenerBackoffAfterOrdinaryFailure() throws SQLException {
        assertThat(AopUtils.isAopProxy(harness().listener()))
                .as("监听 Bean 必须经过 Spring AOP 代理")
                .isTrue();

        UUID taskId = harness().scheduleDueOrder(90001L);

        DualReplicaTestHarness.awaitLatch(ListenerGate.entered, LISTENER_WAIT, "到期任务进入失败监听");
        assertThat(ListenerGate.executionId.get()).as("executionId 必须等于 taskId").isEqualTo(taskId);
        assertThat(ListenerGate.attempt.get()).as("首次失败 attempt 从 1 起").isEqualTo(1);
        assertThat(ListenerGate.maxAttempts.get()).as("上下文 maxAttempts 取创建时冻结值").isEqualTo(5);

        Instant originalLeaseUntil;
        try (Connection observer = harness().openIndependentConnection()) {
            RawTask claimed = harness().readTask(observer, taskId);
            assertThat(claimed.status()).as("监听入口时领取短事务应已提交为 PROCESSING").isEqualTo(STATUS_PROCESSING);
            assertThat(claimed.leaseUntil()).as("领取后必须有租约，用于排除过期恢复假绿").isNotNull();
            originalLeaseUntil = claimed.leaseUntil();
        }

        DualReplicaTestHarness.awaitLatch(ListenerGate.returned, LISTENER_WAIT, "失败监听已返回");
        ObservedPending pending = harness().awaitPendingBeforeLeaseExpiry(taskId, originalLeaseUntil, PENDING_WAIT);

        Duration remainingBackoff = Duration.between(pending.observedAt(), pending.row().executeAt());
        Optional<DeferXSnapshot> snapshot = harness().scheduler().find(taskId);

        assertSoftly(softly -> {
            softly.assertThat(pending.row().status()).as("普通失败应回写 PENDING 等待重试").isZero();
            softly.assertThat(pending.row().attempts()).as("失败回写不追加次数，沿用领取已消耗的 1").isEqualTo(1);
            softly.assertThat(pending.row().maxAttempts()).as("max_attempts 冻结为创建时 5").isEqualTo(5);
            softly.assertThat(pending.row().claimToken()).as("重试等待须清空 claim_token").isNull();
            softly.assertThat(pending.row().claimedAt()).as("重试等待须清空 claimed_at").isNull();
            softly.assertThat(pending.row().leaseUntil()).as("重试等待须清空 lease_until").isNull();
            softly.assertThat(pending.row().executionDeadline()).as("重试等待须清空 execution_deadline").isNull();
            softly.assertThat(pending.row().finishedAt()).as("未达上限不得写终态").isNull();
            softly.assertThat(pending.row().activeKeyPresent()).as("活跃唯一键仍占用，禁止同键再创建").isTrue();
            softly.assertThat(pending.row().lastError()).as("须写入失败摘要").isNotBlank();
            softly.assertThat(pending.row().lastError())
                    .as("失败摘要不得把异常原文做成契约")
                    .doesNotContain(C2RetryContainerHarness.RAW_FAILURE_MESSAGE);
            softly.assertThat(codePointLength(pending.row().lastError()))
                    .as("失败摘要长度上限 1000 码点")
                    .isLessThanOrEqualTo(1000);
            softly.assertThat(remainingBackoff)
                    .as("退避必须按当前监听 initialBackoff=20s，而不是全局 10s。observed=%s executeAt=%s",
                            pending.observedAt(), pending.row().executeAt())
                    .isGreaterThan(C2RetryContainerHarness.GLOBAL_INITIAL_BACKOFF)
                    .isLessThanOrEqualTo(C2RetryContainerHarness.LISTENER_INITIAL_BACKOFF.plus(BACKOFF_SKEW));
            softly.assertThat(ListenerGate.invocations.get()).as("本切片只应进入一次监听").isEqualTo(1);
            softly.assertThat(snapshot).as("公开快照应对等待重试的 PENDING 可见").isPresent();
            snapshot.ifPresent(view -> {
                softly.assertThat(view.status()).isEqualTo(ActiveTaskStatus.PENDING);
                softly.assertThat(view.attempts()).isEqualTo(1);
                softly.assertThat(view.maxAttempts()).isEqualTo(5);
                softly.assertThat(view.executeAt()).isEqualTo(pending.row().executeAt());
            });
        });
        System.out.println("[C2-S1 普通失败重试] " + pending.row()
                + " observedAt=" + pending.observedAt()
                + " remainingBackoff=" + remainingBackoff);
    }

    private static int codePointLength(String value) {
        return value == null ? 0 : value.codePointCount(0, value.length());
    }
}
