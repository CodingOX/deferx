package io.github.codingox.deferx.internal.event;

import io.github.codingox.deferx.DeferXKey;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.lang.reflect.RecordComponent;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;

/**
 * 单个事件类型的 {@code @DeferXKey} 解析、提取与元数据描述符（{@code internal/event} 包私有实现细节）。
 *
 * @author CodingOX
 * @since 2026-12-23
 */
final class DeferXKeyDescriptor {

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

    /**
     * 扫描事件类的 {@code @DeferXKey} 声明（record 组件与同名字段合并去重，最多允许一个且禁止 static）。
     */
    static DeferXKeyDescriptor resolve(Class<?> eventClass) {
        Map<String, DeferXKeyDescriptor> keysByDeclaringKey = new LinkedHashMap<>();
        Set<String> recordComponentKeyNames = new HashSet<>();

        if (eventClass.isRecord()) {
            for (RecordComponent component : eventClass.getRecordComponents()) {
                if (component.isAnnotationPresent(DeferXKey.class)) {
                    DeferXKeyType keyType = DeferXKeyType.resolveSupported(component.getType());
                    keysByDeclaringKey.put("record:" + component.getName(),
                            forRecordComponent(component, keyType));
                    recordComponentKeyNames.add(component.getName());
                }
            }
        }

        // 仅对当前 record 自身与组件同名的编译生成字段去重；普通继承链子类遮蔽父类仍计为多个 @DeferXKey 并报错
        for (Class<?> cur = eventClass; cur != null && cur != Object.class; cur = cur.getSuperclass()) {
            for (Field field : cur.getDeclaredFields()) {
                if (!field.isAnnotationPresent(DeferXKey.class)) {
                    continue;
                }
                if (Modifier.isStatic(field.getModifiers())) {
                    throw new IllegalStateException(String.format(
                            "DeferX 事件类 [%s] 的 @DeferXKey 不能声明在 static 字段 [%s] 上",
                            eventClass.getName(), field.getName()
                    ));
                }
                if (eventClass.isRecord() && cur == eventClass && recordComponentKeyNames.contains(field.getName())) {
                    continue;
                }
                DeferXKeyType keyType = DeferXKeyType.resolveSupported(field.getType());
                keysByDeclaringKey.put(cur.getName() + "#" + field.getName(),
                        forField(field, keyType));
            }
        }

        if (keysByDeclaringKey.size() > 1) {
            throw new IllegalStateException(String.format(
                    "DeferX 事件类 [%s] 最多只能声明一个 @DeferXKey，实际发现: %s",
                    eventClass.getName(), keysByDeclaringKey.keySet()
            ));
        }
        return keysByDeclaringKey.isEmpty() ? null : keysByDeclaringKey.values().iterator().next();
    }

    static DeferXKeyDescriptor forRecordComponent(RecordComponent component, DeferXKeyType keyType) {
        Method accessor = component.getAccessor();
        accessor.setAccessible(true);
        return new DeferXKeyDescriptor(component.getName(), keyType, null, accessor);
    }

    static DeferXKeyDescriptor forField(Field field, DeferXKeyType keyType) {
        field.setAccessible(true);
        return new DeferXKeyDescriptor(field.getName(), keyType, field, null);
    }

    String jsonPropertyName() {
        return jsonPropertyName;
    }

    DeferXKeyType keyType() {
        return keyType;
    }

    /**
     * 从事件实例读取声明的业务标识原始值（允许返回 null，交由调用方按契约拒绝）。
     */
    Object extract(Object event) {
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
