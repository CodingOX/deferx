package io.github.codingox.deferx.internal.redis;

import org.junit.jupiter.api.Test;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.data.redis.connection.RedisConnectionFactory;

import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class DeferXRedisWakeSubscriptionTest {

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
        var subscription = new DeferXRedisWakeSubscription(factory, "test:env:app:wake", () -> {});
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
}
