package io.github.codingox.deferx;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * 声明延迟事件的稳定事件类型名称。
 *
 * <p>持久化路由键必须来自此显式名称，禁止使用 Java 全限定类名。</p>
 *
 * @author CodingOX
 * @since 2026-12-23
 */
@Retention(RetentionPolicy.RUNTIME)
@Target(ElementType.TYPE)
public @interface DeferXType {

    /**
     * 稳定的事件类型名称。
     *
     * @return 事件类型名称
     */
    String value();
}
