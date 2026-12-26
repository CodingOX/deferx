package io.github.codingox.deferx.internal.redis;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.data.redis.connection.RedisConnection;
import org.springframework.data.redis.connection.RedisConnectionFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class LuaDeferXRedisIndexMutationTest {

    @Test
    @Timeout(10)
    void boundsMutationWaitingRejectsOverflowAndDiscardsTimedOutQueuedCommands() throws Exception {
        RedisConnectionFactory factory = mock(RedisConnectionFactory.class);
        RedisConnection connection = mock(RedisConnection.class);
        when(connection.scriptingCommands()).thenReturn(connection);
        AtomicInteger connectionAttempts = new AtomicInteger();
        CountDownLatch connecting = new CountDownLatch(1);
        CountDownLatch releaseConnection = new CountDownLatch(1);
        when(factory.getConnection()).thenAnswer(invocation -> {
            if (connectionAttempts.incrementAndGet() == 1) {
                connecting.countDown();
                releaseConnection.await();
            }
            return connection;
        });

        ExecutorService callers = Executors.newFixedThreadPool(17);
        CountDownLatch queuedCallersReady = new CountDownLatch(16);
        CountDownLatch startQueuedCalls = new CountDownLatch(1);
        List<AtomicReference<Thread>> queuedThreads = new ArrayList<>();
        List<CompletableFuture<Throwable>> results = new ArrayList<>();
        try (var index = new LuaDeferXRedisIndex(factory, "test:mutation:bounded", 1, 16)) {
            // Prepare all queued callers before starting the fixed 500 ms mutation budget.
            for (int i = 0; i < 16; i++) {
                AtomicReference<Thread> thread = new AtomicReference<>();
                queuedThreads.add(thread);
                boolean enqueue = i % 2 == 0;
                CompletableFuture<Throwable> result = new CompletableFuture<>();
                results.add(result);
                callers.execute(() -> {
                    thread.set(Thread.currentThread());
                    queuedCallersReady.countDown();
                    try {
                        startQueuedCalls.await();
                        if (enqueue) {
                            index.enqueue(UUID.randomUUID(), 123L);
                        } else {
                            index.remove(UUID.randomUUID());
                        }
                        result.complete(null);
                    } catch (Throwable failure) {
                        result.complete(failure);
                    }
                });
            }
            assertThat(queuedCallersReady.await(3, TimeUnit.SECONDS)).isTrue();
            CompletableFuture<Throwable> active = new CompletableFuture<>();
            callers.execute(() -> {
                try {
                    index.enqueue(UUID.randomUUID(), 123L);
                    active.complete(null);
                } catch (Throwable failure) {
                    active.complete(failure);
                }
            });
            assertThat(connecting.await(3, TimeUnit.SECONDS)).isTrue();
            startQueuedCalls.countDown();

            // The start latch uses an untimed wait. TIMED_WAITING now identifies the
            // public mutation calls waiting for their submitted FutureTask results.
            long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(400);
            while (!allWaitingForResult(queuedThreads) && System.nanoTime() < deadline) {
                Thread.yield();
            }
            assertThat(allWaitingForResult(queuedThreads))
                    .as("one active connection and all sixteen queued mutations must be waiting")
                    .isTrue();
            assertThatThrownBy(() -> index.enqueue(UUID.randomUUID(), 456L))
                    .isInstanceOf(RejectedExecutionException.class);
            assertThatThrownBy(() -> index.remove(UUID.randomUUID()))
                    .isInstanceOf(RejectedExecutionException.class);

            results.add(active);
            for (CompletableFuture<Throwable> result : results) {
                assertThat(result.get(3, TimeUnit.SECONDS))
                        .isInstanceOf(IllegalStateException.class)
                        .hasCauseInstanceOf(TimeoutException.class);
            }
            assertThat(connectionAttempts.get()).isEqualTo(1);

            releaseConnection.countDown();
            index.remove(UUID.randomUUID());
            assertThat(connectionAttempts.get())
                    .as("only the active command and the recovery command may acquire a connection")
                    .isEqualTo(2);
        } finally {
            startQueuedCalls.countDown();
            releaseConnection.countDown();
            callers.shutdownNow();
            assertThat(callers.awaitTermination(3, TimeUnit.SECONDS)).isTrue();
        }
    }

    @Test
    @Timeout(10)
    void defaultMutationLaneHandles64ConcurrentCallsWithoutRejection() throws Exception {
        RedisConnectionFactory factory = mock(RedisConnectionFactory.class);
        RedisConnection connection = mock(RedisConnection.class);
        when(connection.scriptingCommands()).thenReturn(connection);
        when(factory.getConnection()).thenReturn(connection);

        int callerCount = 64;
        ExecutorService callers = Executors.newFixedThreadPool(callerCount);
        CountDownLatch ready = new CountDownLatch(callerCount);
        CountDownLatch go = new CountDownLatch(1);
        List<CompletableFuture<Void>> futures = new ArrayList<>(callerCount);
        try (var index = new LuaDeferXRedisIndex(factory, "test:mutation:concurrent")) {
            assertThat(LuaDeferXRedisIndex.MUTATION_WORKERS).isEqualTo(4);
            assertThat(LuaDeferXRedisIndex.MUTATION_QUEUE_CAPACITY).isEqualTo(256);
            for (int i = 0; i < callerCount; i++) {
                boolean enqueue = i % 2 == 0;
                CompletableFuture<Void> future = new CompletableFuture<>();
                futures.add(future);
                callers.execute(() -> {
                    ready.countDown();
                    try {
                        go.await();
                        if (enqueue) {
                            index.enqueue(UUID.randomUUID(), 123L);
                        } else {
                            index.remove(UUID.randomUUID());
                        }
                        future.complete(null);
                    } catch (Throwable ex) {
                        future.completeExceptionally(ex);
                    }
                });
            }
            assertThat(ready.await(3, TimeUnit.SECONDS)).isTrue();
            go.countDown();
            for (CompletableFuture<Void> future : futures) {
                future.get(5, TimeUnit.SECONDS);
            }
        } finally {
            go.countDown();
            callers.shutdownNow();
            assertThat(callers.awaitTermination(3, TimeUnit.SECONDS)).isTrue();
        }
    }

    private static boolean allWaitingForResult(List<AtomicReference<Thread>> threads) {
        return threads.stream().allMatch(thread -> thread.get().getState() == Thread.State.TIMED_WAITING);
    }
}
