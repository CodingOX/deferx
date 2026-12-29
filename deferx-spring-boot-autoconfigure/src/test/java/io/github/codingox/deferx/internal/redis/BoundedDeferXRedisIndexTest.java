package io.github.codingox.deferx.internal.redis;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 有界 Redis 索引通道：超时、透传与关闭后拒绝。
 *
 * @author CodingOX
 * @since 2026-12-29
 */
class BoundedDeferXRedisIndexTest {

    @Test
    void rejectsNullDelegate() {
        assertThatThrownBy(() -> new BoundedDeferXRedisIndex(null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("不能为 null");
    }

    @Test
    void popDueWithNonPositiveBatchDoesNotTouchDelegate() {
        AtomicInteger calls = new AtomicInteger();
        DeferXRedisIndex delegate = new RecordingIndex() {
            @Override
            public List<UUID> popDue(long cutoffEpochMillis, int batch) {
                calls.incrementAndGet();
                return List.of(UUID.randomUUID());
            }
        };
        try (BoundedDeferXRedisIndex index = new BoundedDeferXRedisIndex(delegate)) {
            assertThat(index.popDue(1L, 0)).isEmpty();
            assertThat(index.popDue(1L, -3)).isEmpty();
        }
        assertThat(calls.get()).isZero();
    }

    @Test
    void forwardsEnqueuePopHeadAndRemove() {
        RecordingIndex delegate = new RecordingIndex();
        UUID taskId = UUID.fromString("11111111-1111-1111-1111-111111111111");
        try (BoundedDeferXRedisIndex index = new BoundedDeferXRedisIndex(delegate)) {
            index.enqueue(taskId, 42L);
            assertThat(index.popDue(100L, 2)).containsExactly(taskId);
            assertThat(index.headEpochMillis()).isEqualTo(42L);
            index.remove(taskId);
        }
        assertThat(delegate.enqueued.get()).isEqualTo(taskId);
        assertThat(delegate.enqueuedScore.get()).isEqualTo(42L);
        assertThat(delegate.popCutoff.get()).isEqualTo(100L);
        assertThat(delegate.popBatch.get()).isEqualTo(2);
        assertThat(delegate.removed.get()).isEqualTo(taskId);
        assertThat(delegate.headCalls.get()).isEqualTo(1);
    }

    @Test
    @Timeout(5)
    void discoveryBudgetTimesOutSlowDelegate() {
        DeferXRedisIndex slow = new RecordingIndex() {
            @Override
            public Long headEpochMillis() {
                try {
                    Thread.sleep(400);
                } catch (InterruptedException ex) {
                    Thread.currentThread().interrupt();
                }
                return 1L;
            }
        };
        try (BoundedDeferXRedisIndex index = new BoundedDeferXRedisIndex(slow)) {
            assertThatThrownBy(index::headEpochMillis)
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("等待预算")
                    .hasCauseInstanceOf(TimeoutException.class);
        }
    }

    @Test
    void closeRejectsFurtherCommands() {
        BoundedDeferXRedisIndex index = new BoundedDeferXRedisIndex(new RecordingIndex());
        index.close();
        assertThatThrownBy(() -> index.enqueue(UUID.randomUUID(), 1L))
                .isInstanceOf(RejectedExecutionException.class);
    }

    @Test
    void closeClosesAutoCloseableDelegate() {
        AtomicBoolean closed = new AtomicBoolean();
        class CloseableIndex extends RecordingIndex implements AutoCloseable {
            @Override
            public void close() {
                closed.set(true);
            }
        }
        new BoundedDeferXRedisIndex(new CloseableIndex()).close();
        assertThat(closed).isTrue();
    }

    private static class RecordingIndex implements DeferXRedisIndex {
        final AtomicReference<UUID> enqueued = new AtomicReference<>();
        final AtomicReference<Long> enqueuedScore = new AtomicReference<>();
        final AtomicReference<Long> popCutoff = new AtomicReference<>();
        final AtomicReference<Integer> popBatch = new AtomicReference<>();
        final AtomicReference<UUID> removed = new AtomicReference<>();
        final AtomicInteger headCalls = new AtomicInteger();

        @Override
        public void enqueue(UUID taskId, long executeAtEpochMillis) {
            enqueued.set(taskId);
            enqueuedScore.set(executeAtEpochMillis);
        }

        @Override
        public List<UUID> popDue(long cutoffEpochMillis, int batch) {
            popCutoff.set(cutoffEpochMillis);
            popBatch.set(batch);
            return enqueued.get() == null ? List.of() : List.of(enqueued.get());
        }

        @Override
        public Long headEpochMillis() {
            headCalls.incrementAndGet();
            return enqueuedScore.get();
        }

        @Override
        public void remove(UUID taskId) {
            removed.set(taskId);
        }
    }
}
