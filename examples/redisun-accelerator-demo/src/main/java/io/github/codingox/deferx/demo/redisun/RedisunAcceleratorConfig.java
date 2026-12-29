package io.github.codingox.deferx.demo.redisun;

import io.github.codingox.deferx.autoconfigure.DeferXRedisAcceleratorFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * 注册唯一 {@link DeferXRedisAcceleratorFactory}，走 ADR-0021 Tier 1。
 *
 * <p>连接地址用示范自有配置 {@code demo.redis.address}，不占用 19 项 {@code deferx.redis.*}。</p>
 *
 * @author CodingOX
 * @since 2026-12-29
 */
@Configuration
public class RedisunAcceleratorConfig {

    /**
     * 唯一加速工厂。不要再注册 {@code RedisConnectionFactory} 或 {@code DeferXRedisConnectionProvider}。
     */
    @Bean
    public DeferXRedisAcceleratorFactory deferXRedisAcceleratorFactory(
            @Value("${demo.redis.address}") String address) {
        return target -> new RedisunDeferXAccelerator(address, target);
    }
}
