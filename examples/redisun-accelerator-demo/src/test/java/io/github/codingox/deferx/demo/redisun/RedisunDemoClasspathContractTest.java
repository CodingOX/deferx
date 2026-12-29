package io.github.codingox.deferx.demo.redisun;

import org.junit.jupiter.api.Test;
import org.springframework.util.ClassUtils;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * L1：类路径有 redisun、没有 Spring Data Redis。
 *
 * @author CodingOX
 * @since 2026-12-29
 */
class RedisunDemoClasspathContractTest {

    @Test
    void redisunPresentWithoutSpringDataRedis() {
        ClassLoader cl = RedisunDemoClasspathContractTest.class.getClassLoader();
        assertThat(ClassUtils.isPresent("tech.smartboot.redisun.Redisun", cl)).isTrue();
        assertThat(ClassUtils.isPresent(
                "org.springframework.data.redis.connection.RedisConnectionFactory", cl)).isFalse();
        assertThat(ClassUtils.isPresent(
                "org.springframework.data.redis.core.StringRedisTemplate", cl)).isFalse();
        assertThat(ClassUtils.isPresent(
                "io.github.codingox.deferx.autoconfigure.DeferXRedisAcceleratorFactory", cl)).isTrue();
    }
}
