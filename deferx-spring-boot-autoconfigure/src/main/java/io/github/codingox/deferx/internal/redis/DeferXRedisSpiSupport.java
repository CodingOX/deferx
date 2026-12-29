package io.github.codingox.deferx.internal.redis;

import io.github.codingox.deferx.autoconfigure.DeferXRedisAccelerator;
import io.github.codingox.deferx.autoconfigure.DeferXRedisAcceleratorFactory;
import io.github.codingox.deferx.autoconfigure.DeferXRedisTarget;
import org.springframework.beans.factory.ListableBeanFactory;
import org.springframework.beans.factory.config.ConfigurableBeanFactory;
import org.springframework.util.ClassUtils;

import java.util.Arrays;

/**
 * Tier 1 原生加速装配：零 Spring Data Redis 类型引用，允许类路径不含 {@code RedisConnectionFactory}。
 *
 * @author CodingOX
 * @since 2026-12-29
 */
public final class DeferXRedisSpiSupport {

    private static final String REDIS_CONNECTION_FACTORY_CLASS =
            "org.springframework.data.redis.connection.RedisConnectionFactory";
    private static final String PROVIDER_CLASS =
            "io.github.codingox.deferx.autoconfigure.DeferXRedisConnectionProvider";

    private DeferXRedisSpiSupport() {
    }

    /**
     * 解析唯一 Factory，与 Provider 冲突则快失败。
     *
     * @param beans 容器
     * @return 唯一加速工厂
     */
    public static DeferXRedisAcceleratorFactory uniqueFactory(ListableBeanFactory beans) {
        String[] factories = beans.getBeanNamesForType(DeferXRedisAcceleratorFactory.class);
        if (factories.length != 1) {
            throw new IllegalStateException(
                    "deferx.redis.enabled=true 需要唯一 DeferXRedisAcceleratorFactory；候选："
                            + Arrays.toString(factories));
        }
        assertNoProvider(beans);
        return beans.getBean(factories[0], DeferXRedisAcceleratorFactory.class);
    }

    /**
     * 创建加速实例；{@code create} 返回 {@code null} 时快失败。
     *
     * @param factory SPI 工厂
     * @param target  已解析命名目标
     * @return 加速实例
     */
    public static DeferXRedisAccelerator createAccelerator(
            DeferXRedisAcceleratorFactory factory, DeferXRedisTarget target) {
        DeferXRedisAccelerator accelerator = factory.create(target);
        if (accelerator == null) {
            throw new IllegalStateException("DeferXRedisAcceleratorFactory.create 不得返回 null");
        }
        return accelerator;
    }

    /**
     * 用有界通道包裹 SPI 加速器，作为内部 {@link DeferXRedisIndex}。
     *
     * @param accelerator 加速实例
     * @return 有界索引
     */
    public static DeferXRedisIndex boundedIndex(DeferXRedisAccelerator accelerator) {
        return new BoundedDeferXRedisIndex(new AcceleratorDeferXRedisIndex(accelerator));
    }

    /**
     * 创建 SPI 唤醒订阅生命周期。
     *
     * @param accelerator 加速实例
     * @param wake        唤醒回调
     * @param subscribed  订阅就绪回调
     * @return 订阅生命周期
     */
    public static DeferXWakeSubscription wakeSubscription(
            DeferXRedisAccelerator accelerator, Runnable wake, Runnable subscribed) {
        return new SpiDeferXWakeSubscription(accelerator, wake, subscribed);
    }

    static void assertNoProvider(ListableBeanFactory beans) {
        ClassLoader classLoader = beanClassLoader(beans);
        if (!ClassUtils.isPresent(REDIS_CONNECTION_FACTORY_CLASS, classLoader)
                || !ClassUtils.isPresent(PROVIDER_CLASS, classLoader)) {
            return;
        }
        try {
            Class<?> providerType = ClassUtils.forName(PROVIDER_CLASS, classLoader);
            String[] providers = beans.getBeanNamesForType(providerType);
            if (providers.length > 0) {
                throw new IllegalStateException(
                        "不能同时注册 DeferXRedisAcceleratorFactory 与 DeferXRedisConnectionProvider；候选 Provider："
                                + Arrays.toString(providers));
            }
        } catch (ClassNotFoundException | LinkageError ignored) {
            // 类路径在探测后被摘除时视为无 Provider
        }
    }

    /**
     * 优先用容器 BeanClassLoader，使 FilteredClassLoader 能挡住 Provider 类型探测。
     */
    private static ClassLoader beanClassLoader(ListableBeanFactory beans) {
        if (beans instanceof ConfigurableBeanFactory configurable) {
            ClassLoader loader = configurable.getBeanClassLoader();
            if (loader != null) {
                return loader;
            }
        }
        ClassLoader fallback = beans.getClass().getClassLoader();
        return fallback != null ? fallback : DeferXRedisSpiSupport.class.getClassLoader();
    }
}
