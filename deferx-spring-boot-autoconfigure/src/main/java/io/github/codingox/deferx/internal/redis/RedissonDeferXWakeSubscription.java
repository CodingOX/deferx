package io.github.codingox.deferx.internal.redis;

import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;
import org.redisson.api.RTopic;
import org.redisson.api.RedissonClient;
import org.redisson.api.listener.StatusListener;
import org.redisson.client.codec.StringCodec;
import org.springframework.data.redis.connection.RedisConnection;
import org.springframework.data.redis.connection.RedisConnectionFactory;

import java.util.Objects;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Redisson 原生 {@link RTopic} 唤醒订阅实现。
 *
 * <p>仅在检测到 {@code RedissonConnectionFactory} 时按需加载，所有 {@code org.redisson.*} 引用严格隔离在本类内。
 * 使用 {@link StringCodec#INSTANCE} 对齐 {@link LuaDeferXRedisIndex} 的原始 UTF-8 {@code PUBLISH} 线协议，
 * 并通过后台守护线程异步完成首次注册与失败重试，保证 Redis 暂时离线不阻断应用启动与 DB 兜底调度。</p>
 *
 * @author CodingOX
 * @since 2026-12-28
 */
public final class RedissonDeferXWakeSubscription implements DeferXWakeSubscription {

    private static final Log log = LogFactory.getLog(RedissonDeferXWakeSubscription.class);
    private static final long DEFAULT_RETRY_MS = 1000L;
    private static final long STOP_WAIT_MS = 1000L;

    private final RedissonClient client;
    private final String channel;
    private final Runnable wake;
    private final Runnable subscribed;
    private final long retryDelayMs;
    private final Semaphore subscriptionSlot = new Semaphore(1);
    private volatile Session session;

    /**
     * 从 {@code RedissonConnectionFactory} 提取底层共享 {@link RedissonClient} 并构造原生订阅组件。
     *
     * <p>{@code RedissonConnectionFactory.getConnection()} 仅做内存包装、不发起网络 I/O，
     * 关闭临时 {@link RedisConnection} 不会关闭底层 {@link RedissonClient}。</p>
     */
    static DeferXWakeSubscription create(
            RedisConnectionFactory factory, String channel, Runnable wake, Runnable subscribed) {
        RedissonClient redissonClient = extractRedissonClient(factory);
        if (redissonClient == null) {
            throw new IllegalStateException(
                    "检测到 RedissonConnectionFactory，但无法获取底层 RedissonClient，"
                            + "拒绝回退至 Spring Data Pub/Sub 监听容器");
        }
        return new RedissonDeferXWakeSubscription(redissonClient, channel, wake, subscribed);
    }

    private static RedissonClient extractRedissonClient(RedisConnectionFactory factory) {
        try (RedisConnection connection = factory.getConnection()) {
            if (connection == null) {
                return null;
            }
            Object nativeConnection = connection.getNativeConnection();
            if (nativeConnection instanceof RedissonClient redissonClient) {
                return redissonClient;
            }
            return null;
        } catch (RuntimeException ex) {
            throw new IllegalStateException(
                    "检测到 RedissonConnectionFactory，但提取底层 RedissonClient 失败", ex);
        }
    }

    /**
     * 构造 Redisson 原生唤醒频道订阅组件。
     */
    public RedissonDeferXWakeSubscription(
            RedissonClient client, String channel, Runnable wake, Runnable subscribed) {
        this(client, channel, wake, subscribed, DEFAULT_RETRY_MS);
    }

    RedissonDeferXWakeSubscription(
            RedissonClient client, String channel, Runnable wake, Runnable subscribed, long retryDelayMs) {
        this.client = Objects.requireNonNull(client, "redissonClient");
        this.channel = Objects.requireNonNull(channel, "channel");
        this.wake = Objects.requireNonNull(wake, "wake");
        this.subscribed = Objects.requireNonNull(subscribed, "subscribed");
        this.retryDelayMs = Math.max(10L, retryDelayMs);
    }

    @Override
    public synchronized void start() {
        if (session == null) {
            session = new Session();
            session.thread.start();
        }
    }

    @Override
    public synchronized void stop() {
        Session previous = session;
        if (previous != null) {
            session = null;
            previous.requestStop();
        }
    }

    @Override
    public boolean isRunning() {
        return session != null;
    }

    private final class Session {
        private final CountDownLatch stopRequested = new CountDownLatch(1);
        private final CountDownLatch stopped = new CountDownLatch(1);
        private final Thread thread = new Thread(this::run, "deferx-redisson-bootstrap");

        Session() {
            thread.setDaemon(true);
        }

        private void safeDispatch(Runnable signal) {
            if (session != this) {
                return;
            }
            try {
                // 回调运行在 Redisson 内部线程，严禁向上抛出未捕获异常
                signal.run();
            } catch (Throwable ex) {
                log.warn("DeferX Redisson 唤醒回调执行异常", ex);
            }
        }

        private void run() {
            boolean acquired = false;
            RTopic topic = null;
            Integer messageListenerId = null;
            Integer statusListenerId = null;
            try {
                // 串行化跨世代启停，避免重复重启堆积并发注册
                subscriptionSlot.acquire();
                acquired = true;
                while (session == this && !thread.isInterrupted()) {
                    if (isClientUnavailable()) {
                        log.debug("RedissonClient 已关停或正在关停，跳过 DeferX 唤醒订阅");
                        return;
                    }
                    AtomicBoolean initialSubscribeNotified = new AtomicBoolean(false);
                    try {
                        topic = client.getTopic(channel, StringCodec.INSTANCE);
                        // 先挂消息监听再挂状态监听，保证首次 subscribed 唤醒 Worker 前消息通路已就绪，杜绝漏消息窗口
                        messageListenerId = topic.addListener(String.class, (ch, msg) -> safeDispatch(wake));
                        if (session != this || thread.isInterrupted()) {
                            return;
                        }
                        statusListenerId = topic.addListener(new StatusListener() {
                            @Override
                            public void onSubscribe(String subscribedChannel) {
                                initialSubscribeNotified.set(true);
                                safeDispatch(subscribed);
                            }

                            @Override
                            public void onUnsubscribe(String unsubscribedChannel) {
                                log.debug("DeferX Redisson 唤醒频道已退订: " + unsubscribedChannel);
                            }
                        });
                        if (session != this || thread.isInterrupted()) {
                            return;
                        }
                        // 若通道已在 addListener(String.class, ...) 时完成 SUBSCRIBE，Redisson 不会再对后续挂载的
                        // StatusListener 补发首次 onSubscribe；此处用 CAS 补齐一次初始就绪确认，重连后由 onSubscribe 接管。
                        if (initialSubscribeNotified.compareAndSet(false, true)) {
                            safeDispatch(subscribed);
                        }
                    } catch (RuntimeException ex) {
                        unregisterListeners(topic, statusListenerId, messageListenerId);
                        statusListenerId = null;
                        messageListenerId = null;
                        if (session != this || thread.isInterrupted()) {
                            return;
                        }
                        log.debug("DeferX Redisson 唤醒订阅尚未就绪，Worker 继续 DB 调度", ex);
                        Thread.sleep(retryDelayMs);
                        continue;
                    }
                    stopRequested.await();
                    return;
                }
            } catch (InterruptedException ignored) {
                // lifecycle stop
            } finally {
                Thread.interrupted();
                try {
                    if (acquired) {
                        try {
                            unregisterListeners(topic, statusListenerId, messageListenerId);
                        } finally {
                            subscriptionSlot.release();
                        }
                    }
                } finally {
                    stopped.countDown();
                }
            }
        }

        private void requestStop() {
            stopRequested.countDown();
            thread.interrupt();
            try {
                if (!stopped.await(STOP_WAIT_MS, TimeUnit.MILLISECONDS)) {
                    log.debug("DeferX Redisson 唤醒订阅关停仍在后台进行");
                }
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private boolean isClientUnavailable() {
        try {
            return client.isShutdown() || client.isShuttingDown();
        } catch (RuntimeException ex) {
            log.debug("检查 RedissonClient 关停状态异常，按不可用处理", ex);
            return true;
        }
    }

    private void unregisterListeners(RTopic topic, Integer statusListenerId, Integer messageListenerId) {
        if (topic == null || (statusListenerId == null && messageListenerId == null)) {
            return;
        }
        if (isClientUnavailable()) {
            return;
        }
        try {
            if (statusListenerId != null && messageListenerId != null) {
                topic.removeListener(statusListenerId, messageListenerId);
            } else if (statusListenerId != null) {
                topic.removeListener(statusListenerId);
            } else {
                topic.removeListener(messageListenerId);
            }
        } catch (RuntimeException ex) {
            // 关停期或断连瞬间注销失败属于可接受的瞬态异常，吞掉以防影响容器正常退出；绝不关闭外部共享 RedissonClient
            log.debug("DeferX Redisson 唤醒监听注销失败（忽略）", ex);
        }
    }
}
