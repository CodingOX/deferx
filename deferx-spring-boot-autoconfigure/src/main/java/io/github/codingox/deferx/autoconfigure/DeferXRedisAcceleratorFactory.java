package io.github.codingox.deferx.autoconfigure;

/**
 * 自定义 Redis 加速工厂 SPI。
 *
 * <p>容器内存在唯一该类型 Bean 且 {@code deferx.redis.enabled=true} 时生效，
 * 优先于 {@link DeferXRedisConnectionProvider} 与默认 {@code RedisConnectionFactory}，
 * 且不要求类路径引入 {@code spring-data-redis}。</p>
 *
 * <p>多于 1 个 Factory Bean，或与 {@link DeferXRedisConnectionProvider} 同时存在时启动快失败，
 * 不用 {@code @Primary} 消歧。</p>
 *
 * @author CodingOX
 * @since 2026-12-29
 */
@FunctionalInterface
public interface DeferXRedisAcceleratorFactory {

    /**
     * 基于 DeferX 解析好的隔离命名目标创建加速实例（不得返回 {@code null}）。
     *
     * @param target 已解析的隔离命名目标
     * @return 加速实例，禁止 {@code null}
     */
    DeferXRedisAccelerator create(DeferXRedisTarget target);
}
