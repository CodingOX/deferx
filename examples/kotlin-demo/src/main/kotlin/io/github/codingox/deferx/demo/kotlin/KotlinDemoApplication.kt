package io.github.codingox.deferx.demo.kotlin

import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.runApplication

/**
 * DeferX Kotlin 接入示范应用。
 *
 * 只依赖公开 Starter 自动装配，不手工 @Import 自动配置类，也不注册任何自定义 Jackson Bean。
 */
@SpringBootApplication
open class KotlinDemoApplication

fun main(args: Array<String>) {
    runApplication<KotlinDemoApplication>(*args)
}
