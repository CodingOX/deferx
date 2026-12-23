package io.github.codingox.deferx.internal.event;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 进程内事件注册表：维护事件类型名与事件类到监听元数据的双向唯一映射。
 *
 * @author CodingOX
 * @since 2026-12-23
 */
public final class DeferXEventRegistry {

    private final Map<String, DeferXEventMetadata> byTypeName = new ConcurrentHashMap<>();
    private final Map<Class<?>, DeferXEventMetadata> byEventClass = new ConcurrentHashMap<>();

    public synchronized void register(DeferXEventMetadata metadata) {
        DeferXEventMetadata existingByName = byTypeName.get(metadata.eventTypeName());
        if (existingByName != null) {
            throw new IllegalStateException(String.format(
                    "DeferX 事件类型 [%s] 重复注册监听（已有: %s.%s，新发现: %s.%s）",
                    metadata.eventTypeName(),
                    existingByName.listenerBeanName(), existingByName.invocableMethod().getName(),
                    metadata.listenerBeanName(), metadata.invocableMethod().getName()
            ));
        }
        DeferXEventMetadata existingByClass = byEventClass.get(metadata.eventClass());
        if (existingByClass != null) {
            throw new IllegalStateException(String.format(
                    "DeferX 事件类 [%s] 重复注册监听（已有: %s.%s，新发现: %s.%s）",
                    metadata.eventClass().getName(),
                    existingByClass.listenerBeanName(), existingByClass.invocableMethod().getName(),
                    metadata.listenerBeanName(), metadata.invocableMethod().getName()
            ));
        }
        byTypeName.put(metadata.eventTypeName(), metadata);
        byEventClass.put(metadata.eventClass(), metadata);
    }

    public DeferXEventMetadata requireByEventClass(Class<?> eventClass) {
        DeferXEventMetadata metadata = byEventClass.get(eventClass);
        if (metadata == null) {
            throw new IllegalArgumentException(
                    "事件类型未注册 DeferX 监听: " + (eventClass != null ? eventClass.getName() : "null")
            );
        }
        return metadata;
    }

    public DeferXEventMetadata findByTypeName(String typeName) {
        return byTypeName.get(typeName);
    }
}
