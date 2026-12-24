package io.github.codingox.deferx.scheduler;

import io.github.codingox.deferx.DeferXSnapshot;
import io.github.codingox.deferx.probe.DualReplicaTestHarness;
import io.github.codingox.deferx.scheduler.support.C2RetryContainerHarness;
import io.github.codingox.deferx.scheduler.support.C2RetryContainerHarness.ObservedPending;
import io.github.codingox.deferx.scheduler.support.C2RetryContainerHarness.ObservedSucceeded;
import io.github.codingox.deferx.scheduler.support.C2RetryContainerHarness.RawTask;
import io.github.codingox.deferx.scheduler.support.C2RetryContainerHarness.RetrySuccessGate;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.aop.support.AopUtils;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.SoftAssertions.assertSoftly;

/**
 * Issue #9 C2 切片 9：普通失败后按已写入的 execute_at 重试，第二次领取成功。
 *
 * <p>公开接缝：失败回写 PENDING 冻结 execute_at；第二次领取换 claim_token、沿用 executionId；
 * 成功写 SUCCESS、释放活跃键。快照 API 对终态行返回 empty。</p>
 *
 * @author CodingOX
 * @since 2026-12-24
 */
abstract class AbstractC2OrdinaryFailureThenSuccessContainerTest {

    private static final short STATUS_PROCESSING = 1;
    private static final Duration LISTENER_WAIT = Duration.ofSeconds(5);
    private static final Duration PENDING_WAIT = Duration.ofSeconds(5);
    private static final Duration EXECUTE_AT_HOLD = Duration.ofSeconds(1);
    private static final Duration BACKOFF_WAIT = Duration.ofSeconds(25);
    private static final Duration SUCCESS_WAIT = Duration.ofSeconds(5);

    protected abstract C2RetryContainerHarness harness();

    @BeforeEach
    void truncateTasks() throws SQLException {
        harness().truncateTasks();
    }

    @Test
    void shouldSucceedOnRetryWithStableExecutionIdAndFrozenExecuteAt() throws SQLException {
        assertThat(AopUtils.isAopProxy(harness().retrySuccessListener()))
                .as("@Transactional 必须走 Spring 代理，否则失败回写会把监听事务一并回滚")
                .isTrue();

        // 仅本用例观察两轮领取；共享监听在其他上下文中默认直通。
        RetrySuccessGate.firstRelease = new CountDownLatch(1);
        RetrySuccessGate.secondRelease = new CountDownLatch(1);
        UUID taskId = harness().scheduleDueRetrySuccessOrder(90009L);

        UUID firstClaimToken;
        Instant originalLeaseUntil;
        try {
            DualReplicaTestHarness.awaitLatch(RetrySuccessGate.firstEntered,
                    LISTENER_WAIT, "首次失败进入监听");
            try (Connection observer = harness().openIndependentConnection()) {
                RawTask claimed = harness().readTask(observer, taskId);
                assertThat(claimed.status()).as("首次领取应为 PROCESSING").isEqualTo(STATUS_PROCESSING);
                firstClaimToken = claimed.claimToken();
                originalLeaseUntil = claimed.leaseUntil();
            }
        } finally {
            RetrySuccessGate.firstRelease.countDown();
        }
        DualReplicaTestHarness.awaitLatch(RetrySuccessGate.firstReturned, LISTENER_WAIT, "监听已通过观察栅栏，等待提交");

        ObservedPending pending = harness().awaitPendingBeforeLeaseExpiry(taskId, originalLeaseUntil, PENDING_WAIT);
        Instant frozenExecuteAt = pending.row().executeAt();
        assertThat(Duration.between(pending.row().updatedAt(), frozenExecuteAt))
                .isEqualTo(C2RetryContainerHarness.LISTENER_INITIAL_BACKOFF);

        C2RetryContainerHarness.tick(EXECUTE_AT_HOLD);
        try (Connection observer = harness().openIndependentConnection()) {
            RawTask held = harness().readTask(observer, taskId);
            assertThat(held.status()).as("退避窗口内不得重算或提前领取").isZero();
            assertThat(held.executeAt()).as("已写入的 execute_at 不得被配置或扫描重算").isEqualTo(frozenExecuteAt);
        }

        UUID secondClaimToken;
        try {
            DualReplicaTestHarness.awaitLatch(RetrySuccessGate.secondEntered,
                    BACKOFF_WAIT, "退避到期后第二次领取进入监听");
            try (Connection observer = harness().openIndependentConnection()) {
                RawTask claimed = harness().readTask(observer, taskId);
                assertThat(claimed.status()).as("第二次领取应为 PROCESSING").isEqualTo(STATUS_PROCESSING);
                secondClaimToken = claimed.claimToken();
            }
        } finally {
            RetrySuccessGate.secondRelease.countDown();
        }
        DualReplicaTestHarness.awaitLatch(RetrySuccessGate.secondReturned, LISTENER_WAIT, "监听已通过观察栅栏，等待提交");

        ObservedSucceeded success = harness().awaitSucceeded(taskId, SUCCESS_WAIT);

        assertSoftly(softly -> {
            softly.assertThat(RetrySuccessGate.invocations.get()).as("应进入监听两次").isEqualTo(2);
            softly.assertThat(RetrySuccessGate.executionIds).as("两次领取共用同一 executionId").containsExactly(taskId, taskId);
            softly.assertThat(RetrySuccessGate.attempts).as("第二次领取消耗第 2 次").containsExactly(1, 2);
            softly.assertThat(RetrySuccessGate.maxAttempts).as("两次均沿用创建上限 5").containsExactly(5, 5);
            softly.assertThat(firstClaimToken).as("首次领取应持有 claim_token").isNotNull();
            softly.assertThat(secondClaimToken).as("第二次领取必须换新 claim_token").isNotNull().isNotEqualTo(firstClaimToken);
            softly.assertThat(success.row().status()).as("第二次领取成功应写 SUCCESS").isEqualTo((short) 2);
            softly.assertThat(success.row().attempts()).as("成功不追加次数，沿用第二次领取已消耗的 2").isEqualTo(2);
            softly.assertThat(success.row().maxAttempts()).isEqualTo(5);
            softly.assertThat(success.row().claimToken()).as("成功应清空租约令牌").isNull();
            softly.assertThat(success.row().leaseUntil()).isNull();
            softly.assertThat(success.row().finishedAt()).as("成功应写入 finished_at").isNotNull();
            softly.assertThat(success.row().activeKeyPresent()).as("成功应释放活跃唯一键").isFalse();
        });

        Optional<DeferXSnapshot> snapshot = harness().scheduler().find(taskId);
        assertThat(snapshot).as("终态 SUCCESS 按任务 ID 查询应不可见").isEmpty();
    }
}
