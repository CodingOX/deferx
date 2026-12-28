package io.github.codingox.deferx.internal.redis;

import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.core.task.SimpleAsyncTaskExecutor;
import org.springframework.data.redis.connection.Message;
import org.springframework.data.redis.connection.MessageListener;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.connection.SubscriptionListener;
import org.springframework.data.redis.listener.ChannelTopic;
import org.springframework.data.redis.listener.RedisMessageListenerContainer;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;

/** A dedicated lifecycle keeps initial SUBSCRIBE and recovery outside application and Worker startup. */
public final class DeferXRedisWakeSubscription implements SmartLifecycle {

    private static final Log log = LogFactory.getLog(DeferXRedisWakeSubscription.class);
    private static final long RETRY_MS = 1000;

    private final RedisConnectionFactory factory;
    private final String channel;
    private final Runnable wake;
    private final Runnable subscribed;
    private final Semaphore subscriptionSlot = new Semaphore(1);
    private volatile Session session;

    /**
     * 构造 Redis 唤醒频道订阅组件。
     *
     * @param factory Redis 连接工厂
     * @param channel 唤醒频道名称
     * @param wake 收到唤醒消息时的回调
     * @param subscribed 订阅就绪后的回调
     */
    public DeferXRedisWakeSubscription(RedisConnectionFactory factory, String channel, Runnable wake,
            Runnable subscribed) {
        this.factory = factory;
        this.channel = channel;
        this.wake = wake;
        this.subscribed = subscribed;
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
        private final RedisMessageListenerContainer container = new RedisMessageListenerContainer();
        private final CountDownLatch stopRequested = new CountDownLatch(1);
        private final CountDownLatch stopped = new CountDownLatch(1);
        private final Thread thread = new Thread(this::run, "deferx-redis-bootstrap");

        Session() {
            container.setConnectionFactory(factory);
            container.setRecoveryInterval(RETRY_MS);
            container.setMaxSubscriptionRegistrationWaitingTime(RETRY_MS);
            var executor = new SimpleAsyncTaskExecutor("deferx-redis-subscribe-");
            executor.setDaemon(true);
            container.setSubscriptionExecutor(executor);
            // 回调只标记信号，不在 Redis I/O 线程执行 Redis/JDBC 命令。
            container.setTaskExecutor(Runnable::run);
            container.addMessageListener(new WakeListener(() -> dispatch(wake), () -> dispatch(subscribed)),
                    new ChannelTopic(channel));
            container.afterPropertiesSet();
            thread.setDaemon(true);
        }

        private void dispatch(Runnable signal) {
            if (session == this) {
                signal.run();
            }
        }

        private void run() {
            boolean acquired = false;
            try {
                // 旧工厂调用可能不响应中断。新世代异步等待，重复启停不会堆积在途连接。
                subscriptionSlot.acquire();
                acquired = true;
                while (session == this && !thread.isInterrupted()) {
                    try {
                        container.start();
                    } catch (RuntimeException ex) {
                        log.debug("DeferX Redis 订阅尚未就绪，Worker 继续 DB 调度", ex);
                        // 首次连接失败或注册超时后，容器不一定还有内部恢复路径。
                        container.stop();
                        Thread.sleep(RETRY_MS);
                        continue;
                    }
                    // 由同一生命周期线程负责收尾，避免 stop 先于迟到的 start。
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
                            container.stop();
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
                if (!stopped.await(RETRY_MS, TimeUnit.MILLISECONDS)) {
                    log.debug("DeferX Redis 订阅关停仍在后台进行");
                }
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private record WakeListener(Runnable wake, Runnable subscribed) implements MessageListener, SubscriptionListener {
        @Override
        public void onMessage(Message message, byte[] pattern) {
            wake.run();
        }

        @Override
        public void onChannelSubscribed(byte[] channel, long count) {
            subscribed.run();
        }
    }
}
