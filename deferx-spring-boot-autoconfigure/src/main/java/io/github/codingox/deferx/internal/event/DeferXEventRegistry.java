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

    /**
     * 注册事件元数据并校验事件类型名与事件类双向唯一。
     *
     * @param metadata 已校验的事件元数据
     */
    public synchronized void register(DeferXEventMetadata metadata) {
        DeferXEventMetadata existingByName = byTypeName.get(metadata.eventTypeName());
        if (existingByName != null) {
            throw new IllegalStateException(String.format(
                    "DeferX 事件类型 [%s] 重复注册监听（已有: %s，新发现: %s）",
                    metadata.eventTypeName(),
                    existingByName.listenerDescription(),
                    metadata.listenerDescription()
            ));
        }
        DeferXEventMetadata existingByClass = byEventClass.get(metadata.eventClass());
        if (existingByClass != null) {
            throw new IllegalStateException(String.format(
                    "DeferX 事件类 [%s] 重复注册监听（已有: %s，新发现: %s）",
                    metadata.eventClass().getName(),
                    existingByClass.listenerDescription(),
                    metadata.listenerDescription()
            ));
        }
        byTypeName.put(metadata.eventTypeName(), metadata);
        byEventClass.put(metadata.eventClass(), metadata);
    }

    /**
     * 按事件类查询已注册元数据，未注册时抛出 {@link IllegalArgumentException}。
     *
     * @param eventClass 事件类型
     * @return 对应的事件元数据
     */
    public DeferXEventMetadata requireByEventClass(Class<?> eventClass) {
        DeferXEventMetadata metadata = byEventClass.get(eventClass);
        if (metadata == null) {
            throw new IllegalArgumentException(
                    "事件类型未注册 DeferX 监听: " + (eventClass != null ? eventClass.getName() : "null")
            );
        }
        return metadata;
    }

    /**
     * 按稳定事件类型名称查找已注册元数据。
     *
     * @param typeName 事件类型名称
     * @return 对应的事件元数据，不存在时返回 {@code null}
     */
    public DeferXEventMetadata findByTypeName(String typeName) {
        return byTypeName.get(typeName);
    }
}
