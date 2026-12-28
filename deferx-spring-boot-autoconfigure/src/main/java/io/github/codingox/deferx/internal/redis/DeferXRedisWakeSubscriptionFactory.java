package io.github.codingox.deferx.internal.redis;

import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.util.ClassUtils;

/**
 * 唤醒订阅工厂：按实际 {@link RedisConnectionFactory} 实现透明分流。
 *
 * <p>本类不直接引用任何 {@code org.redisson.*} 类型，确保类路径不含 Redisson 时不触发缺类加载错误；
 * 当检测到 {@code RedissonConnectionFactory} 时才委托 {@link RedissonDeferXWakeSubscription}
 * 走原生 {@code RTopic}，规避 Spring Data Pub/Sub 兼容缺陷。</p>
 *
 * @author CodingOX
 * @since 2026-12-28
 */
public final class DeferXRedisWakeSubscriptionFactory {

    private static final String REDISSON_CONNECTION_FACTORY_CLASS =
            "org.redisson.spring.data.connection.RedissonConnectionFactory";
    private static final String REDISSON_CLIENT_CLASS =
            "org.redisson.api.RedissonClient";

    private DeferXRedisWakeSubscriptionFactory() {
    }

    /**
     * 按连接工厂类型创建对应的唤醒订阅组件。
     */
    public static DeferXWakeSubscription create(
            RedisConnectionFactory factory, String channel, Runnable wake, Runnable subscribed) {
        if (isRedissonConnectionFactory(factory)) {
            ClassLoader cl = factory.getClass().getClassLoader();
            if (cl == null) {
                cl = DeferXRedisWakeSubscriptionFactory.class.getClassLoader();
            }
            if (!ClassUtils.isPresent(REDISSON_CLIENT_CLASS, cl)) {
                throw new IllegalStateException(
                        "检测到 RedissonConnectionFactory，但类路径缺少 org.redisson.api.RedissonClient，"
                                + "无法启用原生 RTopic 唤醒订阅");
            }
            return RedissonDeferXWakeSubscription.create(factory, channel, wake, subscribed);
        }
        return new DeferXRedisWakeSubscription(factory, channel, wake, subscribed);
    }

    /**
     * 沿继承链按类名软判断，兼容普通实例及 CGLIB/Mockito 子类代理。
     */
    static boolean isRedissonConnectionFactory(RedisConnectionFactory factory) {
        if (factory == null) {
            return false;
        }
        for (Class<?> type = factory.getClass(); type != null && type != Object.class; type = type.getSuperclass()) {
            if (REDISSON_CONNECTION_FACTORY_CLASS.equals(type.getName())) {
                return true;
            }
        }
        return false;
    }
}
