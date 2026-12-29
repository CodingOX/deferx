package io.github.codingox.deferx.internal.redis;

import io.github.codingox.deferx.autoconfigure.DeferXProperties;
import io.github.codingox.deferx.autoconfigure.DeferXRedisTarget;
import org.springframework.core.env.Environment;

/**
 * ADR-0013 Redis 隔离前缀解析：显式 prefix 优先，否则唯一 profile + 合法应用名。
 *
 * @author CodingOX
 * @since 2026-12-29
 */
public final class DeferXRedisTargets {

    private DeferXRedisTargets() {
    }

    /**
     * 解析隔离命名目标；无法得到可靠前缀时启动快失败。
     *
     * @param properties  DeferX 配置
     * @param environment Spring 环境
     * @return 已派生 queue/wake 的命名目标
     */
    public static DeferXRedisTarget resolve(DeferXProperties properties, Environment environment) {
        String explicit = properties.getRedis().getPrefix();
        if (explicit != null && !explicit.isBlank()) {
            return DeferXRedisTarget.of(explicit);
        }
        String app = environment.getProperty("spring.application.name");
        String[] profiles = environment.getActiveProfiles();
        if (explicit == null && app != null && app.matches("[A-Za-z0-9._-]+")
                && profiles.length == 1 && profiles[0].matches("[A-Za-z0-9._-]+")) {
            return DeferXRedisTarget.of("deferx:" + profiles[0] + ":" + app);
        }
        throw new IllegalStateException("Redis 加速需要有效的 deferx.redis.prefix，或明确的应用名和唯一激活环境");
    }
}
