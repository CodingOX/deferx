package io.github.codingox.deferx.internal.redis;

import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.redisson.api.RTopic;
import org.redisson.api.RedissonClient;
import org.redisson.api.listener.MessageListener;
import org.redisson.api.listener.StatusListener;
import org.redisson.client.codec.StringCodec;

import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * {@link RedissonDeferXWakeSubscription} 原生 RTopic 生命周期、回调隔离与异常重试 L1 单元测试。
 */
class RedissonDeferXWakeSubscriptionTest {

    private static final String CHANNEL = "deferx:test:app:wake";

    @Test
    @SuppressWarnings("unchecked")
    void subscribesWithStringCodecRoutesCallbacksSafelyAndIsIdempotent() throws Exception {
        RedissonClient client = mock(RedissonClient.class);
        RTopic topic = mock(RTopic.class);
        when(client.getTopic(CHANNEL, StringCodec.INSTANCE)).thenReturn(topic);
        when(topic.addListener(eq(String.class), any(MessageListener.class))).thenReturn(101);
        when(topic.addListener(any(StatusListener.class))).thenReturn(202);

        AtomicInteger wakeCalls = new AtomicInteger();
        AtomicInteger subscribedCalls = new AtomicInteger();
        CountDownLatch initialSubscribed = new CountDownLatch(1);
        AtomicBoolean throwInCallback = new AtomicBoolean(false);

        var subscription = new RedissonDeferXWakeSubscription(
                client,
                CHANNEL,
                () -> {
                    wakeCalls.incrementAndGet();
                    if (throwInCallback.get()) {
                        throw new IllegalStateException("simulated wake callback failure");
                    }
                },
                () -> {
                    subscribedCalls.incrementAndGet();
                    initialSubscribed.countDown();
                    if (throwInCallback.get()) {
                        throw new IllegalStateException("simulated subscribed callback failure");
                    }
                },
                50L
        );

        try {
            subscription.start();
            // 重复 start 必须幂等
            subscription.start();
            assertThat(subscription.isRunning()).isTrue();
            assertThat(initialSubscribed.await(3, TimeUnit.SECONDS)).isTrue();
            assertThat(subscribedCalls).hasValue(1);

            ArgumentCaptor<MessageListener<String>> msgCaptor = ArgumentCaptor.forClass(MessageListener.class);
            ArgumentCaptor<StatusListener> statusCaptor = ArgumentCaptor.forClass(StatusListener.class);
            verify(client, times(1)).getTopic(CHANNEL, StringCodec.INSTANCE);
            verify(topic, times(1)).addListener(eq(String.class), msgCaptor.capture());
            verify(topic, times(1)).addListener(statusCaptor.capture());

            // 正常回调
            msgCaptor.getValue().onMessage(CHANNEL, "task-uuid-1");
            assertThat(wakeCalls).hasValue(1);

            statusCaptor.getValue().onSubscribe(CHANNEL);
            assertThat(subscribedCalls).hasValue(2);

            // Redisson 内部线程回调严禁向外抛出异常
            throwInCallback.set(true);
            assertThatCode(() -> msgCaptor.getValue().onMessage(CHANNEL, "task-uuid-2")).doesNotThrowAnyException();
            assertThatCode(() -> statusCaptor.getValue().onSubscribe(CHANNEL)).doesNotThrowAnyException();
            assertThatCode(() -> statusCaptor.getValue().onUnsubscribe(CHANNEL)).doesNotThrowAnyException();
            assertThat(wakeCalls).hasValue(2);
            assertThat(subscribedCalls).hasValue(3);

            subscription.stop();
            // 重复 stop 必须幂等
            subscription.stop();
            assertThat(subscription.isRunning()).isFalse();

            // 停止后迟到的回调不得再触发 wake/subscribed
            throwInCallback.set(false);
            msgCaptor.getValue().onMessage(CHANNEL, "late-msg");
            statusCaptor.getValue().onSubscribe(CHANNEL);
            assertThat(wakeCalls).hasValue(2);
            assertThat(subscribedCalls).hasValue(3);

            verify(topic, times(1)).removeListener(202, 101);
            verify(client, never()).shutdown();
        } finally {
            subscription.stop();
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void retriesInBackgroundWhenSubscribeFailsAndCleansUpPartialListener() throws Exception {
        RedissonClient client = mock(RedissonClient.class);
        RTopic topic = mock(RTopic.class);
        when(client.getTopic(CHANNEL, StringCodec.INSTANCE)).thenReturn(topic);

        AtomicInteger msgAddAttempts = new AtomicInteger();
        AtomicInteger statusAddAttempts = new AtomicInteger();
        when(topic.addListener(eq(String.class), any(MessageListener.class))).thenAnswer(inv -> {
            int attempt = msgAddAttempts.incrementAndGet();
            if (attempt == 1) {
                throw new RuntimeException("redis offline at startup");
            }
            return 300 + attempt;
        });
        when(topic.addListener(any(StatusListener.class))).thenAnswer(inv -> {
            int attempt = statusAddAttempts.incrementAndGet();
            if (attempt == 1) {
                throw new RuntimeException("transient status listener error");
            }
            return 400 + attempt;
        });

        CountDownLatch subscribedReady = new CountDownLatch(1);
        var subscription = new RedissonDeferXWakeSubscription(
                client, CHANNEL, () -> {}, subscribedReady::countDown, 30L);

        try {
            assertTimeoutPreemptively(Duration.ofSeconds(2), () -> {
                subscription.start();
            }, "start() 必须异步执行订阅重试，不得阻塞或抛错");
            assertThat(subscription.isRunning()).isTrue();
            assertThat(subscribedReady.await(3, TimeUnit.SECONDS)).isTrue();
            assertThat(msgAddAttempts.get()).isEqualTo(3);
            assertThat(statusAddAttempts.get()).isEqualTo(2);
            // 第 2 次尝试中 messageListener(302) 成功但 statusListener 失败，必须清理 302 避免泄漏
            verify(topic, times(1)).removeListener(302);
        } finally {
            subscription.stop();
        }
        verify(topic, times(1)).removeListener(402, 303);
    }

    @Test
    @SuppressWarnings("unchecked")
    void skipsUnregisterWhenClientIsShutdownOrShuttingDownAndSwallowsStopError() throws Exception {
        // 场景 A：client.isShutdown() == true 时 stop() 不调用 removeListener
        RedissonClient shutdownClient = mock(RedissonClient.class);
        RTopic shutdownTopic = mock(RTopic.class);
        when(shutdownClient.getTopic(CHANNEL, StringCodec.INSTANCE)).thenReturn(shutdownTopic);
        when(shutdownTopic.addListener(eq(String.class), any(MessageListener.class))).thenReturn(11);
        when(shutdownTopic.addListener(any(StatusListener.class))).thenReturn(22);

        CountDownLatch readyA = new CountDownLatch(1);
        var subA = new RedissonDeferXWakeSubscription(
                shutdownClient, CHANNEL, () -> {}, readyA::countDown, 30L);
        subA.start();
        assertThat(readyA.await(3, TimeUnit.SECONDS)).isTrue();

        when(shutdownClient.isShutdown()).thenReturn(true);
        assertThatCode(subA::stop).doesNotThrowAnyException();
        verify(shutdownTopic, never()).removeListener(any(Integer[].class));

        // 场景 B：client.isShuttingDown() == true 时 stop() 不调用 removeListener
        RedissonClient shuttingDownClient = mock(RedissonClient.class);
        RTopic shuttingDownTopic = mock(RTopic.class);
        when(shuttingDownClient.getTopic(CHANNEL, StringCodec.INSTANCE)).thenReturn(shuttingDownTopic);
        when(shuttingDownTopic.addListener(eq(String.class), any(MessageListener.class))).thenReturn(33);
        when(shuttingDownTopic.addListener(any(StatusListener.class))).thenReturn(44);

        CountDownLatch readyB = new CountDownLatch(1);
        var subB = new RedissonDeferXWakeSubscription(
                shuttingDownClient, CHANNEL, () -> {}, readyB::countDown, 30L);
        subB.start();
        assertThat(readyB.await(3, TimeUnit.SECONDS)).isTrue();

        when(shuttingDownClient.isShuttingDown()).thenReturn(true);
        assertThatCode(subB::stop).doesNotThrowAnyException();
        verify(shuttingDownTopic, never()).removeListener(any(Integer[].class));

        // 场景 C：removeListener 抛瞬态异常时 stop() 吞掉并安全退出
        RedissonClient errorClient = mock(RedissonClient.class);
        RTopic errorTopic = mock(RTopic.class);
        when(errorClient.getTopic(CHANNEL, StringCodec.INSTANCE)).thenReturn(errorTopic);
        when(errorTopic.addListener(eq(String.class), any(MessageListener.class))).thenReturn(55);
        when(errorTopic.addListener(any(StatusListener.class))).thenReturn(66);
        doThrow(new RuntimeException("transient disconnect during shutdown"))
                .when(errorTopic).removeListener(66, 55);

        CountDownLatch readyC = new CountDownLatch(1);
        var subC = new RedissonDeferXWakeSubscription(
                errorClient, CHANNEL, () -> {}, readyC::countDown, 30L);
        subC.start();
        assertThat(readyC.await(3, TimeUnit.SECONDS)).isTrue();

        assertThatCode(subC::stop).doesNotThrowAnyException();
        assertThat(subC.isRunning()).isFalse();
        verify(errorTopic, times(1)).removeListener(66, 55);
    }

    @Test
    @SuppressWarnings("unchecked")
    void lifecycleStopDoesNotWaitForStuckAddListenerAndCleansLateRegistration() throws Exception {
        RedissonClient client = mock(RedissonClient.class);
        RTopic topic = mock(RTopic.class);
        when(client.getTopic(CHANNEL, StringCodec.INSTANCE)).thenReturn(topic);

        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch cleanedUp = new CountDownLatch(1);
        Semaphore release = new Semaphore(0);
        when(topic.addListener(eq(String.class), any(MessageListener.class))).thenAnswer(inv -> {
            entered.countDown();
            release.acquireUninterruptibly();
            return 777;
        });
        org.mockito.Mockito.doAnswer(inv -> {
            cleanedUp.countDown();
            return null;
        }).when(topic).removeListener(777);

        var subscription = new RedissonDeferXWakeSubscription(client, CHANNEL, () -> {}, () -> {}, 50L);
        try {
            subscription.start();
            assertThat(entered.await(3, TimeUnit.SECONDS)).isTrue();
            assertTimeoutPreemptively(Duration.ofSeconds(3), () -> {
                subscription.stop();
            }, "stop() 不得在卡死的 addListener 上无限阻塞");
            assertThat(subscription.isRunning()).isFalse();
        } finally {
            release.release();
        }
        // 迟到返回的 listenerId 必须被后台线程自动注销
        assertThat(cleanedUp.await(3, TimeUnit.SECONDS)).isTrue();
        verify(topic, never()).addListener(any(StatusListener.class));
    }
}
