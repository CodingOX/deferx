package io.github.codingox.deferx.scheduler;

import io.github.codingox.deferx.ActiveTaskStatus;
import io.github.codingox.deferx.CancelResult;
import io.github.codingox.deferx.DeferXSnapshot;
import io.github.codingox.deferx.RescheduleResult;
import io.github.codingox.deferx.scheduler.support.Issue8ContainerHarness;
import io.github.codingox.deferx.scheduler.support.Issue8ContainerHarness.OrderTimeoutEvent;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.lang.reflect.RecordComponent;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Instant;
import java.util.Arrays;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.SoftAssertions.assertSoftly;

/**
 * Issue #8 双库共享断言：MySQL / PostgreSQL 子类只负责容器生命周期。
 *
 * @author CodingOX
 * @since 2026-12-24
 */
abstract class AbstractIssue8SnapshotRescheduleCancelContainerTest {

    protected abstract Issue8ContainerHarness harness();

    @BeforeEach
    void cleanTables() throws SQLException {
        harness().truncateTasks();
    }

    @Test
    void shouldFindPendingActiveSnapshotByTaskIdAndEventKeyAfterSchedule() {
        Instant scheduledAt = Instant.parse("2026-12-24T10:30:00Z");
        long orderId = 10001L;
        UUID taskId = harness().scheduleOrder(orderId, scheduledAt, "超时关单");

        Optional<DeferXSnapshot> byId = harness().scheduler().find(taskId);
        Optional<DeferXSnapshot> byKey = harness().scheduler().find(OrderTimeoutEvent.class, orderId);

        assertThat(byId).isPresent();
        assertThat(byKey).isPresent();
        DeferXSnapshot snapshot = byId.orElseThrow();
        assertThat(byKey.orElseThrow()).isEqualTo(snapshot);

        assertSoftly(softly -> {
            softly.assertThat(snapshot.taskId()).isEqualTo(taskId);
            softly.assertThat(snapshot.status()).isEqualTo(ActiveTaskStatus.PENDING);
            softly.assertThat(snapshot.scheduledAt()).isEqualTo(scheduledAt);
            softly.assertThat(snapshot.executeAt()).isEqualTo(scheduledAt);
            softly.assertThat(snapshot.attempts()).isZero();
            softly.assertThat(snapshot.maxAttempts()).isEqualTo(5);
            softly.assertThat(snapshot.remark()).isEqualTo("超时关单");
        });

        assertThat(Arrays.stream(DeferXSnapshot.class.getRecordComponents()).map(RecordComponent::getName))
                .containsExactly("taskId", "status", "scheduledAt", "executeAt", "attempts", "maxAttempts", "remark")
                .doesNotContain("payload", "claimToken", "leaseUntil", "claimedAt");
    }

    @Test
    void shouldReturnEmptyForUnknownIdUnknownKeyAndRetainedTerminal() throws SQLException {
        Instant scheduledAt = Instant.parse("2026-12-24T11:00:00Z");
        UUID knownId = harness().scheduleOrder(20001L, scheduledAt, "待终结");
        harness().markTerminal(knownId, (short) 3);

        assertThat(harness().scheduler().find(UUID.fromString("01900000-0000-7000-8000-000000000099")))
                .isEmpty();
        assertThat(harness().scheduler().find(OrderTimeoutEvent.class, 29999L))
                .isEmpty();
        assertThat(harness().scheduler().find(knownId)).isEmpty();
        assertThat(harness().scheduler().find(OrderTimeoutEvent.class, 20001L)).isEmpty();
    }

    @Test
    void shouldReturnProcessingSnapshotWhileTaskIsClaimed() throws SQLException {
        Instant scheduledAt = Instant.parse("2026-12-24T11:10:00Z");
        UUID taskId = harness().scheduleOrder(20002L, scheduledAt, "处理中");
        harness().markClaimedProcessing(taskId);

        Optional<DeferXSnapshot> byId = harness().scheduler().find(taskId);
        Optional<DeferXSnapshot> byKey = harness().scheduler().find(OrderTimeoutEvent.class, 20002L);
        assertThat(byId).isPresent();
        assertThat(byKey).contains(byId.orElseThrow());
        DeferXSnapshot snapshot = byId.orElseThrow();
        assertSoftly(softly -> {
            softly.assertThat(snapshot.taskId()).isEqualTo(taskId);
            softly.assertThat(snapshot.status()).isEqualTo(ActiveTaskStatus.PROCESSING);
            softly.assertThat(snapshot.scheduledAt()).isEqualTo(scheduledAt);
            softly.assertThat(snapshot.executeAt()).isEqualTo(scheduledAt);
            softly.assertThat(snapshot.attempts()).isEqualTo(1);
            softly.assertThat(snapshot.maxAttempts()).isEqualTo(5);
            softly.assertThat(snapshot.remark()).isEqualTo("处理中");
        });
    }

    @Test
    void shouldCancelFirstWaitByTaskIdAndByKeyThenFindEmpty() throws SQLException {
        Instant scheduledAt = Instant.parse("2026-12-24T12:00:00Z");
        UUID byIdTask = harness().scheduleOrder(30001L, scheduledAt, "按ID取消");
        UUID byKeyTask = harness().scheduleOrder(30002L, scheduledAt, "按键取消");

        assertThat(harness().scheduler().cancel(byIdTask)).isEqualTo(CancelResult.CANCELLED);
        assertThat(harness().scheduler().cancel(OrderTimeoutEvent.class, 30002L)).isEqualTo(CancelResult.CANCELLED);

        assertThat(harness().scheduler().find(byIdTask)).isEmpty();
        assertThat(harness().scheduler().find(OrderTimeoutEvent.class, 30001L)).isEmpty();
        assertThat(harness().scheduler().find(byKeyTask)).isEmpty();
        assertThat(harness().scheduler().find(OrderTimeoutEvent.class, 30002L)).isEmpty();

        Issue8ContainerHarness.RawTask idRow = harness().readRawTask(byIdTask);
        Issue8ContainerHarness.RawTask keyRow = harness().readRawTask(byKeyTask);
        assertSoftly(softly -> {
            softly.assertThat(idRow.status()).isEqualTo((short) 3);
            softly.assertThat(idRow.activeKey()).isNull();
            softly.assertThat(idRow.finishedAt()).isNotNull();
            softly.assertThat(keyRow.status()).isEqualTo((short) 3);
            softly.assertThat(keyRow.activeKey()).isNull();
            softly.assertThat(keyRow.finishedAt()).isNotNull();
        });
    }

    @Test
    void shouldRescheduleFirstWaitUpdatingBothTimesAndTreatSameExecuteAtAsRescheduled() throws SQLException {
        Instant original = Instant.parse("2026-12-24T10:30:00Z");
        Instant extended = Instant.parse("2026-12-24T11:00:00Z");
        UUID taskId = harness().scheduleOrder(40001L, original, "首次等待改期");

        assertThat(harness().scheduler().reschedule(taskId, extended)).isEqualTo(RescheduleResult.RESCHEDULED);
        DeferXSnapshot afterExtend = harness().scheduler().find(taskId).orElseThrow();
        assertThat(afterExtend.scheduledAt()).isEqualTo(extended);
        assertThat(afterExtend.executeAt()).isEqualTo(extended);
        assertThat(afterExtend.attempts()).isZero();

        assertThat(harness().scheduler().reschedule(OrderTimeoutEvent.class, 40001L, extended))
                .isEqualTo(RescheduleResult.RESCHEDULED);
        Issue8ContainerHarness.RawTask unchanged = harness().readRawTask(taskId);
        assertThat(unchanged.scheduledAt()).isEqualTo(extended);
        assertThat(unchanged.executeAt()).isEqualTo(extended);
        assertThat(unchanged.attempts()).isZero();
    }

    @Test
    void shouldRescheduleBackoffPendingUpdatingOnlyExecuteAtWithoutResettingAttempts() throws SQLException {
        Instant scheduledAt = Instant.parse("2026-12-24T10:30:00Z");
        Instant backoffAt = Instant.parse("2026-12-24T10:40:00Z");
        Instant pulledBack = Instant.parse("2026-12-24T10:30:00Z");
        UUID taskId = harness().scheduleOrder(50001L, scheduledAt, "退避等待改期");
        harness().markBackoffPending(taskId, scheduledAt, backoffAt, 2);

        assertThat(harness().scheduler().reschedule(taskId, pulledBack)).isEqualTo(RescheduleResult.RESCHEDULED);
        DeferXSnapshot afterPullBack = harness().scheduler().find(taskId).orElseThrow();
        assertSoftly(softly -> {
            softly.assertThat(afterPullBack.scheduledAt()).isEqualTo(scheduledAt);
            softly.assertThat(afterPullBack.executeAt()).isEqualTo(pulledBack);
            softly.assertThat(afterPullBack.attempts()).isEqualTo(2);
        });

        Instant later = Instant.parse("2026-12-24T10:45:00Z");
        assertThat(harness().scheduler().reschedule(OrderTimeoutEvent.class, 50001L, later))
                .isEqualTo(RescheduleResult.RESCHEDULED);
        Issue8ContainerHarness.RawTask raw = harness().readRawTask(taskId);
        assertSoftly(softly -> {
            softly.assertThat(raw.scheduledAt()).isEqualTo(scheduledAt);
            softly.assertThat(raw.executeAt()).isEqualTo(later);
            softly.assertThat(raw.attempts()).isEqualTo(2);
        });
    }

    @Test
    void shouldReturnAlreadyClaimedForProcessingRescheduleAndCancelWhileFindStillShowsProcessing() throws SQLException {
        Instant scheduledAt = Instant.parse("2026-12-24T11:10:00Z");
        Instant later = Instant.parse("2026-12-24T12:00:00Z");
        UUID taskId = harness().scheduleOrder(80001L, scheduledAt, "处理中不可改期取消");
        harness().markClaimedProcessing(taskId);

        assertThat(harness().scheduler().reschedule(taskId, later)).isEqualTo(RescheduleResult.ALREADY_CLAIMED);
        assertThat(harness().scheduler().reschedule(OrderTimeoutEvent.class, 80001L, later))
                .isEqualTo(RescheduleResult.ALREADY_CLAIMED);
        assertThat(harness().scheduler().cancel(taskId)).isEqualTo(CancelResult.ALREADY_CLAIMED);
        assertThat(harness().scheduler().cancel(OrderTimeoutEvent.class, 80001L))
                .isEqualTo(CancelResult.ALREADY_CLAIMED);

        Optional<DeferXSnapshot> byId = harness().scheduler().find(taskId);
        Optional<DeferXSnapshot> byKey = harness().scheduler().find(OrderTimeoutEvent.class, 80001L);
        assertThat(byId).isPresent();
        assertThat(byKey).contains(byId.orElseThrow());
        DeferXSnapshot snapshot = byId.orElseThrow();
        assertSoftly(softly -> {
            softly.assertThat(snapshot.status()).isEqualTo(ActiveTaskStatus.PROCESSING);
            softly.assertThat(snapshot.scheduledAt()).isEqualTo(scheduledAt);
            softly.assertThat(snapshot.executeAt()).isEqualTo(scheduledAt);
            softly.assertThat(snapshot.attempts()).isEqualTo(1);
        });
        Issue8ContainerHarness.RawTask raw = harness().readRawTask(taskId);
        assertThat(raw.status()).isEqualTo((short) 1);
        assertThat(raw.scheduledAt()).isEqualTo(scheduledAt);
        assertThat(raw.executeAt()).isEqualTo(scheduledAt);
    }

    @Test
    void shouldReturnAlreadyFinishedByIdAndNotFoundByKeyForRetainedTerminal() throws SQLException {
        Instant scheduledAt = Instant.parse("2026-12-24T13:00:00Z");
        Instant later = Instant.parse("2026-12-24T14:00:00Z");
        UUID taskId = harness().scheduleOrder(90001L, scheduledAt, "终态保留");
        harness().markTerminal(taskId, (short) 3);

        assertThat(harness().scheduler().reschedule(taskId, later)).isEqualTo(RescheduleResult.ALREADY_FINISHED);
        assertThat(harness().scheduler().cancel(taskId)).isEqualTo(CancelResult.ALREADY_FINISHED);
        assertThat(harness().scheduler().reschedule(OrderTimeoutEvent.class, 90001L, later))
                .isEqualTo(RescheduleResult.NOT_FOUND);
        assertThat(harness().scheduler().cancel(OrderTimeoutEvent.class, 90001L))
                .isEqualTo(CancelResult.NOT_FOUND);
        assertThat(harness().scheduler().find(taskId)).isEmpty();
        assertThat(harness().scheduler().find(OrderTimeoutEvent.class, 90001L)).isEmpty();

        Issue8ContainerHarness.RawTask raw = harness().readRawTask(taskId);
        assertSoftly(softly -> {
            softly.assertThat(raw.status()).isEqualTo((short) 3);
            softly.assertThat(raw.activeKey()).isNull();
            softly.assertThat(raw.finishedAt()).isNotNull();
            softly.assertThat(raw.scheduledAt()).isEqualTo(scheduledAt);
            softly.assertThat(raw.executeAt()).isEqualTo(scheduledAt);
        });
    }

    @Test
    void shouldKeepOldIdOperationsOffReplacementTaskAndAdjudicateByKeyAgainstB() throws SQLException {
        Instant original = Instant.parse("2026-12-24T10:00:00Z");
        Instant replacementAt = Instant.parse("2026-12-24T11:00:00Z");
        Instant later = Instant.parse("2026-12-24T12:00:00Z");
        UUID taskA = harness().scheduleOrder(100001L, original, "旧任务A");
        assertThat(harness().scheduler().cancel(taskA)).isEqualTo(CancelResult.CANCELLED);
        UUID taskB = harness().scheduleOrder(100001L, replacementAt, "同键新任务B");

        assertThat(harness().scheduler().reschedule(taskA, later)).isEqualTo(RescheduleResult.ALREADY_FINISHED);
        assertThat(harness().scheduler().cancel(taskA)).isEqualTo(CancelResult.ALREADY_FINISHED);
        Issue8ContainerHarness.RawTask rawBAfterOldId = harness().readRawTask(taskB);
        assertSoftly(softly -> {
            softly.assertThat(rawBAfterOldId.status()).isEqualTo((short) 0);
            softly.assertThat(rawBAfterOldId.scheduledAt()).isEqualTo(replacementAt);
            softly.assertThat(rawBAfterOldId.executeAt()).isEqualTo(replacementAt);
            softly.assertThat(rawBAfterOldId.activeKey()).isNotNull();
        });

        assertThat(harness().scheduler().reschedule(OrderTimeoutEvent.class, 100001L, later))
                .isEqualTo(RescheduleResult.RESCHEDULED);
        DeferXSnapshot byKey = harness().scheduler().find(OrderTimeoutEvent.class, 100001L).orElseThrow();
        assertThat(byKey.taskId()).isEqualTo(taskB);
        assertThat(byKey.scheduledAt()).isEqualTo(later);
        assertThat(byKey.executeAt()).isEqualTo(later);
        Issue8ContainerHarness.RawTask rawA = harness().readRawTask(taskA);
        assertThat(rawA.status()).isEqualTo((short) 3);
        assertThat(rawA.scheduledAt()).isEqualTo(original);
    }

    @Test
    void shouldReturnAlreadyClaimedWhenLocatedTaskIsClaimedBeforeMutationAndNotChaseReplacement() throws Exception {
        Instant scheduledAt = Instant.parse("2026-12-24T15:00:00Z");
        Instant later = Instant.parse("2026-12-24T16:00:00Z");
        long orderId = 110001L;
        UUID taskId = harness().scheduleOrder(orderId, scheduledAt, "定位后竞争领取");
        AtomicReference<CancelResult> cancelResult = new AtomicReference<>();
        AtomicReference<Throwable> actorError = new AtomicReference<>();

        try (Connection holder = harness().openIndependentConnection()) {
            holder.setAutoCommit(false);
            harness().lockTaskForUpdate(holder, taskId);
            Thread actor = new Thread(() -> {
                try {
                    cancelResult.set(harness().scheduler().cancel(OrderTimeoutEvent.class, orderId));
                } catch (Throwable ex) {
                    actorError.set(ex);
                }
            }, "issue8-slice11-cancel");
            actor.start();
            Thread.sleep(800);
            harness().markClaimedProcessing(holder, taskId);
            holder.commit();
            actor.join(15_000);
            assertThat(actor.isAlive()).as("按键取消应在行锁释放后结束").isFalse();
        }

        assertThat(actorError.get()).isNull();
        assertThat(cancelResult.get()).isEqualTo(CancelResult.ALREADY_CLAIMED);
        assertThat(harness().scheduler().reschedule(OrderTimeoutEvent.class, orderId, later))
                .isEqualTo(RescheduleResult.ALREADY_CLAIMED);
        DeferXSnapshot snapshot = harness().scheduler().find(OrderTimeoutEvent.class, orderId).orElseThrow();
        assertThat(snapshot.taskId()).isEqualTo(taskId);
        assertThat(snapshot.status()).isEqualTo(ActiveTaskStatus.PROCESSING);
        Issue8ContainerHarness.RawTask raw = harness().readRawTask(taskId);
        assertSoftly(softly -> {
            softly.assertThat(raw.status()).isEqualTo((short) 1);
            softly.assertThat(raw.scheduledAt()).isEqualTo(scheduledAt);
            softly.assertThat(raw.executeAt()).isEqualTo(scheduledAt);
            softly.assertThat(raw.activeKey()).isNotNull();
        });
    }
}
