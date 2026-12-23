package io.github.codingox.deferx.internal.event;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.lang.reflect.RecordComponent;

/**
 * 单个事件类型的 {@code @DeferXKey} 提取与元数据描述符。
 *
 * @author CodingOX
 * @since 2026-12-23
 */
public final class DeferXKeyDescriptor {

    private final String jsonPropertyName;
    private final DeferXKeyType keyType;
    private final Field field;
    private final Method recordAccessor;

    private DeferXKeyDescriptor(
            String jsonPropertyName,
            DeferXKeyType keyType,
            Field field,
            Method recordAccessor) {
        this.jsonPropertyName = jsonPropertyName;
        this.keyType = keyType;
        this.field = field;
        this.recordAccessor = recordAccessor;
    }

    public static DeferXKeyDescriptor forRecordComponent(RecordComponent component, DeferXKeyType keyType) {
        Method accessor = component.getAccessor();
        accessor.setAccessible(true);
        return new DeferXKeyDescriptor(component.getName(), keyType, null, accessor);
    }

    public static DeferXKeyDescriptor forField(Field field, DeferXKeyType keyType) {
        field.setAccessible(true);
        return new DeferXKeyDescriptor(field.getName(), keyType, field, null);
    }

    public String jsonPropertyName() {
        return jsonPropertyName;
    }

    public DeferXKeyType keyType() {
        return keyType;
    }

    /**
     * 从事件实例读取声明的业务标识原始值（允许返回 null，交由调用方按契约拒绝）。
     */
    public Object extract(Object event) {
        try {
            if (recordAccessor != null) {
                return recordAccessor.invoke(event);
            }
            return field.get(event);
        } catch (ReflectiveOperationException ex) {
            throw new IllegalStateException(
                    "读取事件 @DeferXKey 属性 [" + jsonPropertyName + "] 失败: " + ex.getMessage(), ex
            );
        }
    }
}
