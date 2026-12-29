package io.github.codingox.deferx.internal.redis;

import io.github.codingox.deferx.autoconfigure.DeferXRedisConnectionProvider;
import org.springframework.aop.framework.AopProxyUtils;
import org.springframework.beans.factory.BeanDefinitionStoreException;
import org.springframework.beans.factory.ListableBeanFactory;
import org.springframework.beans.factory.config.BeanDefinition;
import org.springframework.beans.factory.config.ConfigurableListableBeanFactory;
import org.springframework.data.redis.connection.RedisConnectionFactory;

import java.util.Arrays;

/**
 * Tier 2 / Tier 3 Spring Data Redis 解析：唯一 Provider 优先于唯一 {@link RedisConnectionFactory}。
 *
 * <p>Factory / Provider 多于 1 个不用 {@code @Primary} 消歧；{@code @Primary} 只留给业务侧
 * {@link RedisConnectionFactory}。</p>
 *
 * @author CodingOX
 * @since 2026-12-29
 */
public final class SpringDataDeferXRedisSupport {

    private SpringDataDeferXRedisSupport() {
    }

    /**
     * 解析本副本应使用的连接工厂。
     *
     * @param beans 容器
     * @return 唯一 Provider 或唯一/Primary 工厂
     */
    public static RedisConnectionFactory resolveFactory(ListableBeanFactory beans) {
        String[] providers = beans.getBeanNamesForType(DeferXRedisConnectionProvider.class);
        if (providers.length > 1) {
            throw new IllegalStateException(
                    "deferx.redis.enabled=true 需要唯一 DeferXRedisConnectionProvider；候选："
                            + Arrays.toString(providers));
        }
        if (providers.length == 1) {
            DeferXRedisConnectionProvider provider = beans.getBean(providers[0], DeferXRedisConnectionProvider.class);
            RedisConnectionFactory factory = provider.connectionFactory();
            if (factory == null) {
                throw new IllegalStateException("DeferXRedisConnectionProvider 返回的 RedisConnectionFactory 不能为 null");
            }
            return factory;
        }
        var type = RedisConnectionFactory.class;
        var factory = beans.getBeanProvider(type).getIfUnique();
        if (factory == null) {
            throw new IllegalStateException("deferx.redis.enabled=true 需要唯一可选的 RedisConnectionFactory；候选："
                    + Arrays.toString(beans.getBeanNamesForType(type))
                    + "。也可注册唯一 DeferXRedisConnectionProvider 或 DeferXRedisAcceleratorFactory");
        }
        return factory;
    }

    /**
     * 为 {@code managed()} 工厂绑定生命周期；{@code shared()} 或无 Provider 时返回空操作 Holder。
     *
     * @param beans 容器
     * @return 托管或空操作 Holder（仅 DisposableBean，不是 SmartLifecycle）
     */
    public static DeferXManagedRedisConnectionFactory managedLifecycle(ListableBeanFactory beans) {
        String[] providers = beans.getBeanNamesForType(DeferXRedisConnectionProvider.class);
        if (providers.length != 1) {
            return DeferXManagedRedisConnectionFactory.inactive();
        }
        DeferXRedisConnectionProvider provider = beans.getBean(providers[0], DeferXRedisConnectionProvider.class);
        if (!provider.isManaged()) {
            return DeferXManagedRedisConnectionFactory.inactive();
        }
        RedisConnectionFactory factory = provider.connectionFactory();
        if (isContainerBean(beans, factory)) {
            throw new IllegalStateException(
                    "DeferXRedisConnectionProvider.managed(...) 的工厂不得再注册为容器 Bean；共享实例请使用 shared(...)");
        }
        return DeferXManagedRedisConnectionFactory.manage(factory);
    }

    static boolean isContainerBean(ListableBeanFactory beans, RedisConnectionFactory factory) {
        if (factory == null) {
            return false;
        }
        String[] names = beans.getBeanNamesForType(RedisConnectionFactory.class, true, false);
        ConfigurableListableBeanFactory clbf = beans instanceof ConfigurableListableBeanFactory configurable
                ? configurable : null;
        for (String name : names) {
            if (shouldSkipInstantiation(clbf, name)) {
                if (clbf != null && clbf.containsSingleton(name) && sameFactory(clbf.getSingleton(name), factory)) {
                    return true;
                }
                continue;
            }
            if (sameFactory(beans.getBean(name), factory)) {
                return true;
            }
        }
        return false;
    }

    /**
     * lazy / 非单例未实例化时不得 getBean 强制创建；已进入 singleton 缓存的仍可比对身份。
     */
    private static boolean shouldSkipInstantiation(ConfigurableListableBeanFactory clbf, String name) {
        if (clbf == null || !clbf.containsBeanDefinition(name)) {
            return false;
        }
        try {
            BeanDefinition definition = clbf.getBeanDefinition(name);
            return definition.isLazyInit() || !definition.isSingleton();
        } catch (BeanDefinitionStoreException ignored) {
            return false;
        }
    }

    private static boolean sameFactory(Object candidate, RedisConnectionFactory factory) {
        if (candidate == factory) {
            return true;
        }
        Object target = AopProxyUtils.getSingletonTarget(candidate);
        return target == factory;
    }
}
