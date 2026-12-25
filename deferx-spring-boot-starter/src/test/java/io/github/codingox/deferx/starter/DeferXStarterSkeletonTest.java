package io.github.codingox.deferx.starter;

import io.github.codingox.deferx.autoconfigure.DeferXAutoConfiguration;
import org.junit.jupiter.api.Test;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Configuration;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * deferx-spring-boot-starter 模块 L1 骨架快测：
 * 验证聚合 Starter 不强制引入 Redis、JDBC 与 Kotlin 运行时，且可被 Boot 3 自动发现并干净启停。
 *
 * @author CodingOX
 * @since 2026-12-23
 */
class DeferXStarterSkeletonTest {

    @Test
    void shouldNotExposeOptionalOrForbiddenRuntimeDependencies() {
        List<String> forbiddenClasses = List.of(
                "org.springframework.data.redis.connection.RedisConnectionFactory",
                "io.lettuce.core.RedisClient",
                "redis.clients.jedis.Jedis",
                "org.redisson.api.RedissonClient",
                "org.springframework.jdbc.core.JdbcTemplate",
                "io.micrometer.core.instrument.MeterRegistry",
                "kotlin.Unit"
        );

        ClassLoader cl = DeferXStarterSkeletonTest.class.getClassLoader();
        for (String className : forbiddenClasses) {
            assertThat(isClassPresent(className, cl))
                    .as("Starter 默认类路径不得包含 %s", className)
                    .isFalse();
        }
    }

    @Test
    void shouldAutoConfigureAndCloseWithoutDatabaseOrRedisWhenDisabled() {
        SpringApplication application = new SpringApplication(EmptyApplicationConfig.class);
        application.setWebApplicationType(WebApplicationType.NONE);
        try (ConfigurableApplicationContext context = application.run("--deferx.enabled=false")) {
            assertThat(context.isActive()).isTrue();
            assertThat(context.getBean(DeferXAutoConfiguration.class)).isNotNull();
        }
    }

    private boolean isClassPresent(String className, ClassLoader classLoader) {
        try {
            Class.forName(className, false, classLoader);
            return true;
        } catch (ClassNotFoundException ex) {
            return false;
        }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration
    static class EmptyApplicationConfig {
    }
}
