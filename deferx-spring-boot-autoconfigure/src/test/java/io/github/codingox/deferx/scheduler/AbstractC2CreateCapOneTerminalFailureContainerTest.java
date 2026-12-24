package io.github.codingox.deferx.scheduler;

import io.github.codingox.deferx.DeferXSnapshot;
import io.github.codingox.deferx.probe.DualReplicaTestHarness;
import io.github.codingox.deferx.scheduler.support.C2RetryContainerHarness;
import io.github.codingox.deferx.scheduler.support.C2RetryContainerHarness.ListenerGate;
import io.github.codingox.deferx.scheduler.support.C2RetryContainerHarness.ObservedFailed;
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
 * Issue #9 C2 切片 2 共享断言：创建时上限 1、当前全局配置 5，首次普通失败直接 FAILED。
 *
 * @author CodingOX
 * @since 2026-12-24
 */
abstract class AbstractC2CreateCapOneTerminalFailureContainerTest {

    private static final short STATUS_PROCESSING = 1;
    private static final short STATUS_FAILED = 4;
    private static final Duration LISTENER_WAIT = Duration.ofSeconds(15);
    private static final Duration FAILED_WAIT = Duration.ofSeconds(5);

    protected abstract C2RetryContainerHarness harness();

    @BeforeEach
    void cleanTables() throws SQLException {
        harness().truncateTasks();
    }

    @Test
    void shouldWriteFailedWithoutAddingQuotaWhenCreateCapIsOne() throws SQLException {
        assertThat(AopUtils.isAopProxy(harness().cap1Listener()))
                .as("监听 Bean 必须经过 Spring AOP 代理")
                .isTrue();

        ListenerGate.release = new java.util.concurrent.CountDownLatch(1);
        UUID taskId = harness().scheduleDueCap1Order(90002L);

        Instant originalLeaseUntil;
        try {
            DualReplicaTestHarness.awaitLatch(ListenerGate.entered, LISTENER_WAIT, "上限 1 任务进入失败监听");
            assertThat(ListenerGate.executionId.get()).as("executionId 必须等于 taskId").isEqualTo(taskId);
            assertThat(ListenerGate.attempt.get()).as("首次失败 attempt 从 1 起").isEqualTo(1);
            assertThat(ListenerGate.maxAttempts.get()).as("上下文 maxAttempts 取创建时冻结值 1，不是当前全局 5")
                    .isEqualTo(1);

            try (Connection observer = harness().openIndependentConnection()) {
                RawTask claimed = harness().readTask(observer, taskId);
                assertThat(claimed.status()).as("监听入口时领取短事务应已提交为 PROCESSING").isEqualTo(STATUS_PROCESSING);
                assertThat(claimed.maxAttempts()).as("行上 max_attempts 冻结为创建时 1").isEqualTo(1);
                assertThat(claimed.leaseUntil()).as("领取后必须有租约，用于排除过期恢复假绿").isNotNull();
                originalLeaseUntil = claimed.leaseUntil();
            }
        } finally {
            ListenerGate.release.countDown();
        }
        DualReplicaTestHarness.awaitLatch(ListenerGate.returned, LISTENER_WAIT, "监听已通过观察栅栏，等待提交");
        ObservedFailed failed = harness().awaitFailedBeforeLeaseExpiry(taskId, originalLeaseUntil, FAILED_WAIT);
        Optional<DeferXSnapshot> snapshot = harness().scheduler().find(taskId);

        assertSoftly(softly -> {
            softly.assertThat(failed.row().status()).as("创建上限 1 首次失败应写 FAILED").isEqualTo(STATUS_FAILED);
            softly.assertThat(failed.row().attempts()).as("失败回写不追加次数，沿用领取已消耗的 1").isEqualTo(1);
            softly.assertThat(failed.row().maxAttempts()).as("当前全局 5 不得追加额度").isEqualTo(1);
            softly.assertThat(failed.row().claimToken()).as("终态须清空 claim_token").isNull();
            softly.assertThat(failed.row().claimedAt()).as("终态须清空 claimed_at").isNull();
            softly.assertThat(failed.row().leaseUntil()).as("终态须清空 lease_until").isNull();
            softly.assertThat(failed.row().executionDeadline()).as("终态须清空 execution_deadline").isNull();
            softly.assertThat(failed.row().finishedAt()).as("已确认最终失败须写终态时间").isNotNull();
            softly.assertThat(failed.row().activeKeyPresent()).as("最终失败须释放活跃唯一键").isFalse();
            softly.assertThat(failed.row().lastError()).as("须写入失败摘要").isNotBlank();
            softly.assertThat(failed.row().lastError())
                    .as("失败摘要不得把异常原文做成契约")
                    .doesNotContain(C2RetryContainerHarness.RAW_FAILURE_MESSAGE);
            softly.assertThat(codePointLength(failed.row().lastError()))
                    .as("失败摘要长度上限 1000 码点")
                    .isLessThanOrEqualTo(1000);
            softly.assertThat(ListenerGate.invocations.get()).as("额度耗尽不得再进监听").isEqualTo(1);
            softly.assertThat(snapshot).as("已确认最终失败不再作为活跃快照可见").isEmpty();
        });
        System.out.println("[C2-S2 创建上限1最终失败] " + failed.row() + " observedAt=" + failed.observedAt());
    }

    private static int codePointLength(String value) {
        return value == null ? 0 : value.codePointCount(0, value.length());
    }
}
