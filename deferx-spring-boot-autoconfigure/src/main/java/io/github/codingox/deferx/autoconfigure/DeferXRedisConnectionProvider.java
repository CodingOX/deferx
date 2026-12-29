package io.github.codingox.deferx.autoconfigure;

import org.springframework.data.redis.connection.RedisConnectionFactory;

/**
 * DeferX 专用 Spring Data {@link RedisConnectionFactory} 提供器。
 *
 * <p>本类刻意不实现 {@link RedisConnectionFactory} 接口，确保注册为 Spring Bean 时不会触发
 * Spring Boot {@code RedisAutoConfiguration} 的 {@code @ConditionalOnMissingBean(RedisConnectionFactory.class)}
 * 退让，也不会干扰业务侧 {@code RedisTemplate} 注入或 Actuator 健康检查。</p>
 *
 * <p>多于 1 个 Provider Bean，或与 {@link DeferXRedisAcceleratorFactory} 同时存在时启动快失败，
 * 不用 {@code @Primary} 消歧。{@code @Primary} 只用于 Tier 3 的业务 {@link RedisConnectionFactory}。</p>
 *
 * @author CodingOX
 * @since 2026-12-29
 */
public final class DeferXRedisConnectionProvider {

    private final RedisConnectionFactory connectionFactory;
    private final boolean managed;

    private DeferXRedisConnectionProvider(RedisConnectionFactory connectionFactory, boolean managed) {
        this.connectionFactory = connectionFactory;
        this.managed = managed;
    }

    /**
     * 借用容器或第三方框架已管理生命周期的工厂（例如多源 Redis 中按 {@code @Qualifier} 选中的 Bean，
     * 或与业务共享的 {@code RedissonConnectionFactory}）。DeferX 不初始化也不销毁该工厂。
     *
     * @param connectionFactory 已由外部管理的连接工厂
     * @return 共享提供器
     */
    public static DeferXRedisConnectionProvider shared(RedisConnectionFactory connectionFactory) {
        return new DeferXRedisConnectionProvider(requireFactory(connectionFactory), false);
    }

    /**
     * 托管专供 DeferX 新建的独立工厂（例如 {@code new LettuceConnectionFactory(...)}）。
     *
     * <p>仅在 {@code deferx.enabled=true} 且 {@code deferx.redis.enabled=true} 时由 DeferX 初始化，
     * 关停时在 DeferX 全部组件退出后再执行销毁；禁用时零初始化、零网络探测。
     * 入参不得再注册为容器 Bean，否则启动快失败（共享实例请用 {@link #shared}）。</p>
     *
     * @param connectionFactory DeferX 独占、且尚未注册为容器 Bean 的连接工厂
     * @return 托管提供器
     */
    public static DeferXRedisConnectionProvider managed(RedisConnectionFactory connectionFactory) {
        return new DeferXRedisConnectionProvider(requireFactory(connectionFactory), true);
    }

    /**
     * 本提供器给出的连接工厂。
     *
     * @return 连接工厂，不为 {@code null}
     */
    public RedisConnectionFactory connectionFactory() {
        return connectionFactory;
    }

    /**
     * 是否由 DeferX 托管生命周期。
     *
     * @return {@code true} 表示 {@link #managed(RedisConnectionFactory)}
     */
    public boolean isManaged() {
        return managed;
    }

    private static RedisConnectionFactory requireFactory(RedisConnectionFactory connectionFactory) {
        if (connectionFactory == null) {
            throw new IllegalArgumentException("RedisConnectionFactory 不能为 null");
        }
        return connectionFactory;
    }
}
