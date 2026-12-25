package io.github.codingox.deferx.demo;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * 订单超时关单示范应用入口。
 *
 * <p>仅通过 {@code @SpringBootApplication} 自动装配发现 DeferX Starter，
 * 不手工 {@code @Import(DeferXAutoConfiguration.class)}。</p>
 *
 * @author CodingOX
 * @since 2026-12-25
 */
@SpringBootApplication
public class OrderTimeoutDemoApplication {

    public static void main(String[] args) {
        SpringApplication.run(OrderTimeoutDemoApplication.class, args);
    }
}
