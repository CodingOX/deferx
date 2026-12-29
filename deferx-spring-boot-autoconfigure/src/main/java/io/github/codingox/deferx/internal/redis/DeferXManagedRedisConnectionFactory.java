package io.github.codingox.deferx.internal.redis;

import org.springframework.beans.factory.DisposableBean;
import org.springframework.beans.factory.InitializingBean;
import org.springframework.context.Lifecycle;
import org.springframework.context.SmartLifecycle;
import org.springframework.data.redis.connection.RedisConnectionFactory;

import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Tier 2 {@code managed()} 工厂生命周期：初始化发生在 Redis 加速装配时，销毁相位低于 Worker，
 * 保证领取循环与订阅先退出再关连接。
 *
 * @author CodingOX
 * @since 2026-12-29
 */
final class DeferXManagedRedisConnectionFactory implements SmartLifecycle, DisposableBean {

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
     * 相位低于默认 0 的 Worker / 订阅，使 stop 在它们之后执行。
     */
    @Override
    public int getPhase() {
        return Integer.MIN_VALUE;
    }

    @Override
    public boolean isAutoStartup() {
        return false;
    }

    @Override
    public boolean isRunning() {
        return factory != null && running.get();
    }

    @Override
    public void start() {
        // 初始化已在 manage() 完成；禁用 Redis 时本 Bean 为 inactive，零探测。
    }

    @Override
    public void stop() {
        shutdown();
    }

    @Override
    public void destroy() {
        shutdown();
    }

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

    private void shutdown() {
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
