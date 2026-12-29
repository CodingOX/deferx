package io.github.codingox.deferx.demo.redisun;

import io.github.codingox.deferx.autoconfigure.DeferXRedisAccelerator;
import io.github.codingox.deferx.autoconfigure.DeferXRedisTarget;
import tech.smartboot.redisun.Redisun;
import tech.smartboot.redisun.Subscriber;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * 用 redisun 1.4.0 公开命令实现 ADR-0021 Tier 1 加速原语。
 *
 * <p>发布 jar 没有 EVAL。{@code ZSCORE} / {@code ZRANGE WITHSCORES} 会把分值解析成
 * {@code Doubles} 再自己扔掉（{@code invalid response:Doubles}），所以这里不读分值：
 * 入队 {@code ZADD} 后一律 {@code PUBLISH}；{@code popDue} 返回空、不 {@code ZREM}，
 * 避免把未到期成员剥出索引；{@code headEpochMillis} 一律 {@code null}。
 * 唤醒后 Worker 同轮走 DB {@code listDue}，领取仍按 {@code execute_at} 裁决。
 * redisun 同一客户端并发发命令会串应答，命令路径全部加锁。
 * SUBSCRIBE 会把连接打进 pubsub 模式，命令与订阅拆成两个 {@link Redisun}。
 * {@code create()} 不建连；第一次命令或 {@code subscribeWake} 才连 Redis，启动时离线不阻断应用。
 * {@code subscribeWake} 连不上就抛异常，重试归 DeferX；句柄返回后 redisun 自带重连，
 * {@code onError} 里睡 1s 给无退避的 {@code resubscribe()} 补一层间隔。</p>
 *
 * @author CodingOX
 * @since 2026-12-29
 */
public final class RedisunDeferXAccelerator implements DeferXRedisAccelerator {

    /** 索引 / PUBLISH 走这条连接，绝不 SUBSCRIBE。 */
    private final Redisun commands;
    /** 只承担唤醒订阅。 */
    private final Redisun pubsub;
    private final DeferXRedisTarget target;
    private final AtomicBoolean closed = new AtomicBoolean(false);
    /** redisun 命令连接不是线程安全的，Worker 与 afterCommit 不能并发写。 */
    private final Object commandLock = new Object();

    /**
     * @param address redisun 地址，例如 {@code redis://127.0.0.1:6379}
     * @param target  已解析的队列键与唤醒频道
     */
    public RedisunDeferXAccelerator(String address, DeferXRedisTarget target) {
        if (address == null || address.isBlank()) {
            throw new IllegalArgumentException("demo.redis.address 不能为空");
        }
        if (target == null) {
            throw new IllegalArgumentException("DeferXRedisTarget 不能为 null");
        }
        String trimmed = address.trim();
        this.commands = Redisun.create(options -> options.setAddress(trimmed));
        this.pubsub = Redisun.create(options -> options.setAddress(trimmed));
        this.target = target;
    }

    @Override
    public void enqueue(UUID taskId, long executeAtEpochMillis) {
        ensureOpen();
        String member = taskId.toString();
        synchronized (commandLock) {
            commands.zadd(target.queueKey(), executeAtEpochMillis, member);
            // 1.4.0 读不了旧队头分值，多一次 PUBLISH 只是多一次唤醒
            commands.publish(target.wakeChannel(), member);
        }
    }

    @Override
    public List<UUID> popDue(long cutoffEpochMillis, int batch) {
        ensureOpen();
        // 1.4.0 读不了分值，无法按 cutoff 过滤；宁可不弹，也不把未到期成员 ZREM 掉。
        // Worker 在 popDue 为空时同轮走 DB listDue。
        return List.of();
    }

    @Override
    public Long headEpochMillis() {
        ensureOpen();
        // 读不了分值就不能假装立刻到期（否则 Worker 每 25ms 空转并误弹索引）。
        return null;
    }

    @Override
    public void remove(UUID taskId) {
        ensureOpen();
        synchronized (commandLock) {
            commands.zrem(target.queueKey(), taskId.toString());
        }
    }

    @Override
    public AutoCloseable subscribeWake(Runnable onWake, Runnable onSubscribed) {
        ensureOpen();
        AtomicBoolean handleClosed = new AtomicBoolean(false);
        CountDownLatch subscribed = new CountDownLatch(1);
        Subscriber subscriber = new Subscriber() {
            @Override
            public void onSubscribe(String channel) {
                subscribed.countDown();
                if (!handleClosed.get() && onSubscribed != null) {
                    onSubscribed.run();
                }
            }

            @Override
            public void onMessage(String channel, String message) {
                if (!handleClosed.get() && onWake != null) {
                    onWake.run();
                }
            }

            @Override
            public void onError(Throwable throwable) {
                // redisun 随后会同步 resubscribe()；睡 1s 避免无退避空转
                if (handleClosed.get() || closed.get()) {
                    return;
                }
                try {
                    Thread.sleep(1_000L);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                }
            }
        };
        try {
            pubsub.subscribe(subscriber, target.wakeChannel());
        } catch (RuntimeException ex) {
            throw ex;
        } catch (Exception ex) {
            throw new IllegalStateException("redisun 订阅失败", ex);
        }
        try {
            if (!subscribed.await(5, TimeUnit.SECONDS)) {
                handleClosed.set(true);
                unsubscribeQuietly();
                throw new IllegalStateException("redisun 订阅未在超时内就绪");
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            handleClosed.set(true);
            unsubscribeQuietly();
            throw new IllegalStateException("redisun 订阅等待被打断", interrupted);
        }
        return () -> {
            if (!handleClosed.compareAndSet(false, true)) {
                return;
            }
            try {
                pubsub.unsubscribe(target.wakeChannel());
            } catch (RuntimeException ignored) {
                // 关停路径忽略退订失败，close() 会关掉客户端
            }
        };
    }

    @Override
    public void close() {
        if (closed.compareAndSet(false, true)) {
            synchronized (commandLock) {
                try {
                    commands.close();
                } finally {
                    pubsub.close();
                }
            }
        }
    }

    private void ensureOpen() {
        if (closed.get()) {
            throw new IllegalStateException("RedisunDeferXAccelerator 已关闭");
        }
    }

    private void unsubscribeQuietly() {
        try {
            pubsub.unsubscribe(target.wakeChannel());
        } catch (RuntimeException ignored) {
            // 失败路径忽略退订异常，外层会抛让 DeferX 重试
        }
    }
}
