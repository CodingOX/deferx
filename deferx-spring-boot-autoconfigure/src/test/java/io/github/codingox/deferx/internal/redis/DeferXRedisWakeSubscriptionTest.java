package io.github.codingox.deferx.internal.redis;

import org.junit.jupiter.api.Test;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.data.redis.connection.MessageListener;
import org.springframework.data.redis.connection.RedisConnection;
import org.springframework.data.redis.connection.RedisConnectionFactory;

import java.time.Duration;
import java.lang.reflect.Proxy;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class DeferXRedisWakeSubscriptionTest {

    @Test
    void retriesWhenSubscriptionRegistrationTimesOutAndContainerRecoveryFails() throws Exception {
        RedisConnectionFactory factory = mock(RedisConnectionFactory.class);
        AtomicInteger connectionAttempts = new AtomicInteger();
        AtomicInteger subscribeAttempts = new AtomicInteger();
        CountDownLatch firstSubscribeEntered = new CountDownLatch(1);
        RedisConnection connection = (RedisConnection) Proxy.newProxyInstance(
                RedisConnection.class.getClassLoader(),
                new Class<?>[] {RedisConnection.class},
                (proxy, method, arguments) -> {
                    if (method.getName().equals("subscribe") || method.getName().equals("pSubscribe")) {
                        if (subscribeAttempts.incrementAndGet() == 1) {
                            firstSubscribeEntered.countDown();
                            Thread.sleep(1_500);
                            throw new RedisConnectionFailureException("simulated subscribe failure");
                        }
                        return null;
                    }
                    if (method.getName().equals("isClosed")
                            || method.getName().equals("isQueueing")
                            || method.getName().equals("isPipelined")) {
                        return false;
                    }
                    if (method.getName().equals("getNativeConnection")) {
                        return proxy;
                    }
                    if (method.getReturnType() == boolean.class) {
                        return false;
                    }
                    if (method.getReturnType() == long.class) {
                        return 0L;
                    }
                    if (method.getReturnType() == int.class) {
                        return 0;
                    }
                    return null;
                });
        when(factory.getConnection()).thenAnswer(invocation -> {
            int attempt = connectionAttempts.incrementAndGet();
            if (attempt == 2) {
                throw new RedisConnectionFailureException("simulated reconnect failure");
            }
            return connection;
        });

        var subscription = new DeferXRedisWakeSubscription(factory, "test:env:app:wake", () -> {}, () -> {});
        try {
            subscription.start();
            assertThat(firstSubscribeEntered.await(3, TimeUnit.SECONDS)).isTrue();
            long deadline = System.nanoTime() + Duration.ofSeconds(6).toNanos();
            while (subscribeAttempts.get() < 2 && System.nanoTime() < deadline) {
                Thread.sleep(20);
            }

            assertThat(connectionAttempts.get())
                    .as("subscription registration must be retried after container recovery also fails")
                    .isGreaterThanOrEqualTo(3);
            assertThat(subscribeAttempts.get()).isGreaterThanOrEqualTo(2);
            assertThat(subscription.isRunning()).isTrue();
        } finally {
            subscription.stop();
        }
    }

    @Test
    void lifecycleStopDoesNotWaitForStuckInitialConnection() throws Exception {
        RedisConnectionFactory factory = mock(RedisConnectionFactory.class);
        CountDownLatch connecting = new CountDownLatch(1);
        CountDownLatch returned = new CountDownLatch(1);
        Semaphore release = new Semaphore(0);
        when(factory.getConnection()).thenAnswer(invocation -> {
            connecting.countDown();
            release.acquireUninterruptibly();
            returned.countDown();
            throw new RedisConnectionFailureException("test connection stopped");
        });
        var subscription = new DeferXRedisWakeSubscription(factory, "test:env:app:wake", () -> {}, () -> {});
        try {
            subscription.start();
            assertThat(connecting.await(3, TimeUnit.SECONDS)).isTrue();
            assertTimeoutPreemptively(Duration.ofSeconds(3), () -> {
                subscription.stop();
            }, "optional Redis must not hold the lifecycle monitor during getConnection");
            assertThat(subscription.isRunning()).isFalse();
        } finally {
            release.release();
            subscription.stop();
        }
        assertThat(returned.await(3, TimeUnit.SECONDS)).isTrue();
    }

    @Test
    void repeatedRestartDoesNotOverlapStuckBootstrapConnections() throws Exception {
        RedisConnectionFactory factory = mock(RedisConnectionFactory.class);
        CountDownLatch firstEntered = new CountDownLatch(1);
        CountDownLatch nextEntered = new CountDownLatch(1);
        CountDownLatch releaseFirst = new CountDownLatch(1);
        AtomicInteger attempts = new AtomicInteger();
        when(factory.getConnection()).thenAnswer(invocation -> {
            if (attempts.incrementAndGet() == 1) {
                firstEntered.countDown();
                while (true) {
                    try {
                        releaseFirst.await();
                        break;
                    } catch (InterruptedException ignored) {
                        // 模拟无法被线程中断的连接工厂。
                    }
                }
            } else {
                nextEntered.countDown();
            }
            throw new RedisConnectionFailureException("test connection stopped");
        });
        var subscription = new DeferXRedisWakeSubscription(factory, "test:env:app:wake", () -> {}, () -> {});
        try {
            subscription.start();
            assertThat(firstEntered.await(3, TimeUnit.SECONDS)).isTrue();
            subscription.stop();
            for (int i = 0; i < 2; i++) {
                subscription.start();
                assertThat(nextEntered.await(200, TimeUnit.MILLISECONDS)).isFalse();
                subscription.stop();
            }
            subscription.start();
            assertThat(attempts).hasValue(1);
            releaseFirst.countDown();
            assertThat(nextEntered.await(3, TimeUnit.SECONDS)).isTrue();
        } finally {
            releaseFirst.countDown();
            subscription.stop();
        }
    }
}
