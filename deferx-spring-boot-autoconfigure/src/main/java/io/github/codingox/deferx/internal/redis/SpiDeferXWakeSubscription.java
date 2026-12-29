package io.github.codingox.deferx.internal.redis;

import io.github.codingox.deferx.autoconfigure.DeferXRedisAccelerator;
import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/**
 * Tier 1 唤醒订阅生命周期：{@code subscribeWake} 抛异常才每 1s 重试；句柄一旦返回，重连归实现方。
 *
 * @author CodingOX
 * @since 2026-12-29
 */
public final class SpiDeferXWakeSubscription implements DeferXWakeSubscription {

    private static final Log log = LogFactory.getLog(SpiDeferXWakeSubscription.class);
    private static final long RETRY_MS = 1000;

    private final DeferXRedisAccelerator accelerator;
    private final Runnable wake;
    private final Runnable subscribed;
    private volatile Session session;

    /**
     * @param accelerator 原生加速实例
     * @param wake        收到唤醒消息时的回调
     * @param subscribed  订阅就绪后的回调
     */
    public SpiDeferXWakeSubscription(DeferXRedisAccelerator accelerator, Runnable wake, Runnable subscribed) {
        if (accelerator == null) {
            throw new IllegalArgumentException("DeferXRedisAccelerator 不能为 null");
        }
        this.accelerator = accelerator;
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
        private final CountDownLatch stopRequested = new CountDownLatch(1);
        private final CountDownLatch stopped = new CountDownLatch(1);
        private final Thread thread = new Thread(this::run, "deferx-redis-bootstrap");
        private volatile AutoCloseable handle;

        Session() {
            thread.setDaemon(true);
        }

        private void dispatch(Runnable signal) {
            if (session != this || signal == null) {
                return;
            }
            try {
                signal.run();
            } catch (RuntimeException ex) {
                // ADR-0021：回调异常必须隔离，不得打回客户端 I/O 线程
                log.debug("DeferX Redis 订阅回调失败，已隔离", ex);
            }
        }

        private void run() {
            try {
                while (session == this && !thread.isInterrupted()) {
                    try {
                        // 一次尝试：成功拿到句柄后阻塞等待关停，不再二次调用 subscribeWake
                        handle = accelerator.subscribeWake(
                                () -> dispatch(wake),
                                () -> dispatch(subscribed));
                        stopRequested.await();
                        return;
                    } catch (RuntimeException ex) {
                        log.debug("DeferX Redis 订阅尚未就绪，Worker 继续 DB 调度", ex);
                        if (stopRequested.await(RETRY_MS, TimeUnit.MILLISECONDS)) {
                            return;
                        }
                    }
                }
            } catch (InterruptedException ignored) {
                // lifecycle stop
            } finally {
                Thread.interrupted();
                closeHandle();
                stopped.countDown();
            }
        }

        private void closeHandle() {
            AutoCloseable current = handle;
            handle = null;
            if (current == null) {
                return;
            }
            try {
                current.close();
            } catch (RuntimeException ex) {
                log.debug("DeferX Redis 订阅句柄关闭失败", ex);
            } catch (Exception ex) {
                log.debug("DeferX Redis 订阅句柄关闭失败", ex);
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
}
