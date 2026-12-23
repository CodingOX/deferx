package io.github.codingox.deferx.internal.event;

import java.lang.reflect.Method;
import java.time.Duration;

/**
 * 已校验并注册的单个延迟事件类型及其唯一监听入口元数据。
 *
 * @author CodingOX
 * @since 2026-12-23
 */
public record DeferXEventMetadata(
        String eventTypeName,
        Class<?> eventClass,
        DeferXKeyDescriptor keyDescriptor,
        Object listenerBean,
        String listenerBeanName,
        Method invocableMethod,
        boolean acceptsContext,
        int resolvedMaxAttempts,
        Duration resolvedInitialBackoff,
        Duration resolvedMaxBackoff
) {
    public boolean hasKey() {
        return keyDescriptor != null;
    }
}
