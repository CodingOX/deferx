package io.github.codingox.deferx.bench;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * DeferX 双库交互式与高积压压测靶场启动入口。
 *
 * <p>通过 Profile 组合切换数据库与调度模式，例如：
 * {@code mysql,db-only}、{@code mysql,redis}、{@code postgres,db-only}、{@code postgres,redis}。</p>
 *
 * @author CodingOX
 * @since 2026-12-26
 */
@SpringBootApplication
public class BenchLabDemoApplication {

    public static void main(String[] args) {
        SpringApplication.run(BenchLabDemoApplication.class, args);
    }
}
