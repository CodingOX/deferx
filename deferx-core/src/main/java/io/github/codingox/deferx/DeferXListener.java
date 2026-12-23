package io.github.codingox.deferx;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * 标记延迟任务的监听方法。
 *
 * <p>同一应用内每个事件类型只允许存在一个监听方法，重试相关属性未显式覆盖时沿用全局配置。</p>
 *
 * @author CodingOX
 * @since 2026-12-23
 */
@Retention(RetentionPolicy.RUNTIME)
@Target(ElementType.METHOD)
public @interface DeferXListener {

    /**
     * 最大尝试次数；{@code -1} 表示沿用全局配置，其他非正值在注册时报错。
     *
     * @return 最大尝试次数
     */
    int maxAttempts() default -1;

    /**
     * 初始重试退避时长字符串；空字符串表示沿用全局配置。
     *
     * @return 初始退避时长
     */
    String initialBackoff() default "";

    /**
     * 最大重试退避时长字符串；空字符串表示沿用全局配置。
     *
     * @return 最大退避时长
     */
    String maxBackoff() default "";
}
