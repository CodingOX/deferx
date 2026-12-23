package io.github.codingox.deferx;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * 标记延迟事件上用于唯一标识当前活跃任务的业务标识字段或记录组件。
 *
 * <p>业务标识须与事件类型共同使用，不等同于任务 ID（{@code taskId}）。</p>
 *
 * @author CodingOX
 * @since 2026-12-23
 */
@Retention(RetentionPolicy.RUNTIME)
@Target({ElementType.FIELD, ElementType.RECORD_COMPONENT})
public @interface DeferXKey {
}
