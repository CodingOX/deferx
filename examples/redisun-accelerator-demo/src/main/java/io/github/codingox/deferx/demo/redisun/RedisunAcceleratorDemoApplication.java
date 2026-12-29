package io.github.codingox.deferx.demo.redisun;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * redisun 原生加速示范入口。
 *
 * <p>仅通过 {@code @SpringBootApplication} 自动装配发现 DeferX Starter，
 * 不手工 {@code @Import}，也不引入 Spring Data Redis。</p>
 *
 * @author CodingOX
 * @since 2026-12-29
 */
@SpringBootApplication
public class RedisunAcceleratorDemoApplication {

    public static void main(String[] args) {
        SpringApplication.run(RedisunAcceleratorDemoApplication.class, args);
    }
}
