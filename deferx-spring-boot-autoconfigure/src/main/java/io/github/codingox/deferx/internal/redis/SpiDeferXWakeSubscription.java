package io.github.codingox.deferx.internal.redis;

import io.github.codingox.deferx.autoconfigure.DeferXRedisAccelerator;
import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;

/**
 * Tier 1 唤醒订阅生命周期：调用抛异常时由本组件每 1 秒重试；句柄一旦返回，重连归实现方。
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
    private final Semaphore subscriptionSlot = new Semaphore(1);
    private volatile Session session;

    SpiDeferXWakeSubscription(DeferXRedisAccelerator accelerator, Runnable wake, Runnable subscribed) {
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
            previous.awaitExit();
        }
    }

    @Override
    public boolean isRunning() {
        return session != null;
    }

    private final class Session {
        private final CountDownLatch stopRequested = new CountDownLatch(1);
        private final Thread thread = new Thread(this::run, "deferx-redis-bootstrap");
        private volatile AutoCloseable handle;

        private void run() {
            if (!subscriptionSlot.tryAcquire()) {
                return;
            }
            try {
                while (session == this) {
                    AutoCloseable current = null;
                    try {
                        current = accelerator.subscribeWake(this::dispatchWake, this::dispatchSubscribed);
                        if (current == null) {
                            throw new IllegalStateException("DeferXRedisAccelerator.subscribeWake 不得返回 null");
                        }
                        handle = current;
                        stopRequested.await();
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        return;
                    } catch (RuntimeException ex) {
                        log.warn("DeferX Redis SPI 订阅失败，1 秒后重试", ex);
                        sleepQuietly();
                    } finally {
                        closeQuietly(current);
                        handle = null;
                    }
                }
            } finally {
                subscriptionSlot.release();
            }
        }

        private void dispatchWake() {
            dispatch(wake);
        }

        private void dispatchSubscribed() {
            dispatch(subscribed);
        }

        /**
         * ADR-0021：回调异常必须被 DeferX 吞掉，不得打回实现方 I/O 线程。
         */
        private void dispatch(Runnable signal) {
            if (signal == null) {
                return;
            }
            try {
                signal.run();
            } catch (RuntimeException ex) {
                log.warn("DeferX Redis SPI 订阅回调异常已吞掉", ex);
            }
        }

        private void requestStop() {
            stopRequested.countDown();
            thread.interrupt();
            closeQuietly(handle);
        }

        private void awaitExit() {
            try {
                thread.join(2000L);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
        }

        private void sleepQuietly() {
            try {
                TimeUnit.MILLISECONDS.sleep(RETRY_MS);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
        }

        private void closeQuietly(AutoCloseable closeable) {
            if (closeable == null) {
                return;
            }
            try {
                closeable.close();
            } catch (Exception ignored) {
                // 关停路径不得把实现方异常打回 Worker
            }
        }
    }
}
