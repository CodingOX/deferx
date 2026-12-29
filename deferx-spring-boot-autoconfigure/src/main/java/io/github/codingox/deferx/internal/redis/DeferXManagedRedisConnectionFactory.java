package io.github.codingox.deferx.internal.redis;

import org.springframework.beans.factory.DisposableBean;
import org.springframework.beans.factory.InitializingBean;
import org.springframework.context.Lifecycle;
import org.springframework.data.redis.connection.RedisConnectionFactory;

import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Tier 2 {@code managed()} 工厂的内部 Holder：只实现 {@link DisposableBean}，不实现 SmartLifecycle。
 *
 * <p>Bean 创建期完成 {@code initialize()}；停毁全部收口到 {@link #destroy()}。由
 * {@code deferXRedisIndex} / {@code deferXRedisWakeSubscription} 显式注入本 Bean，
 * 使 Spring 按依赖逆序在索引通道与唤醒订阅销毁之后才关闭托管工厂。</p>
 *
 * @author CodingOX
 * @since 2026-12-29
 */
public final class DeferXManagedRedisConnectionFactory implements DisposableBean {

    private static final DeferXManagedRedisConnectionFactory INACTIVE =
            new DeferXManagedRedisConnectionFactory(null);

    private final RedisConnectionFactory factory;
    private final AtomicBoolean running = new AtomicBoolean();

    private DeferXManagedRedisConnectionFactory(RedisConnectionFactory factory) {
        this.factory = factory;
    }

    static DeferXManagedRedisConnectionFactory inactive() {
        return INACTIVE;
    }

    static DeferXManagedRedisConnectionFactory manage(RedisConnectionFactory factory) {
        DeferXManagedRedisConnectionFactory managed = new DeferXManagedRedisConnectionFactory(factory);
        managed.initialize();
        managed.running.set(true);
        return managed;
    }

    /**
     * Bean 创建期完成工厂初始化；禁用 Redis 时本 Bean 为 inactive，零探测。
     */
    private void initialize() {
        try {
            if (factory instanceof InitializingBean initializingBean) {
                initializingBean.afterPropertiesSet();
            }
            if (factory instanceof Lifecycle lifecycle && !lifecycle.isRunning()) {
                lifecycle.start();
            }
        } catch (RuntimeException ex) {
            throw ex;
        } catch (Exception ex) {
            throw new IllegalStateException("DeferX 托管 RedisConnectionFactory 初始化失败", ex);
        }
    }

    @Override
    public void destroy() {
        if (factory == null || !running.compareAndSet(true, false)) {
            return;
        }
        try {
            if (factory instanceof Lifecycle lifecycle && lifecycle.isRunning()) {
                lifecycle.stop();
            }
        } finally {
            try {
                if (factory instanceof DisposableBean disposableBean) {
                    disposableBean.destroy();
                } else if (factory instanceof AutoCloseable closeable) {
                    closeable.close();
                }
            } catch (RuntimeException ex) {
                throw ex;
            } catch (Exception ex) {
                throw new IllegalStateException("DeferX 托管 RedisConnectionFactory 销毁失败", ex);
            }
        }
    }
}
