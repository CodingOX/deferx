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
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/** A dedicated lifecycle keeps initial SUBSCRIBE and recovery outside application and Worker startup. */
public final class DeferXRedisWakeSubscription implements SmartLifecycle {

    private static final Log log = LogFactory.getLog(DeferXRedisWakeSubscription.class);
    private static final long RETRY_MS = 1000;

    private final RedisConnectionFactory factory;
    private final String channel;
    private final Runnable wake;
    private volatile Session session;

    public DeferXRedisWakeSubscription(RedisConnectionFactory factory, String channel, Runnable wake) {
        this.factory = factory;
        this.channel = channel;
        this.wake = wake;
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
            container.addMessageListener(new WakeListener(() -> {
                if (session == this) {
                    wake.run();
                }
            }), new ChannelTopic(channel));
            container.afterPropertiesSet();
            thread.setDaemon(true);
        }

        private void run() {
            try {
                while (session == this && !thread.isInterrupted()) {
                    try {
                        container.start();
                    } catch (RuntimeException ex) {
                        log.debug("DeferX Redis 订阅尚未就绪，Worker 继续 DB 调度", ex);
                        if (!(ex.getCause() instanceof TimeoutException)) {
                            // 3.0 首次 getConnection 直接失败时，不会进入容器订阅重试。
                            container.stop();
                            Thread.sleep(RETRY_MS);
                            continue;
                        }
                        // 注册等待超时，但容器仍在处理订阅或恢复。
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
                    container.stop();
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

    private record WakeListener(Runnable wake) implements MessageListener, SubscriptionListener {
        @Override
        public void onMessage(Message message, byte[] pattern) {
            wake.run();
        }

        @Override
        public void onChannelSubscribed(byte[] channel, long count) {
            wake.run();
        }
    }
}
