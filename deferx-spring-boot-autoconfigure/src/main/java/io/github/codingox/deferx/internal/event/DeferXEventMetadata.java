package io.github.codingox.deferx.internal.event;

import io.github.codingox.deferx.DeferXContext;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.time.Duration;

/**
 * 已校验并注册的单个延迟事件契约与唯一 Spring 代理监听绑定：
 * 封装业务标识提取/查找类型校验，以及单参/带上下文监听方法的反射调用与异常解包，
 * 对外彻底隐藏 {@code DeferXKeyDescriptor}、{@code DeferXKeyType} 与底层反射 {@link Method}。
 *
 * @author CodingOX
 * @since 2026-12-23
 */
public final class DeferXEventMetadata {

    private final String eventTypeName;
    private final Class<?> eventClass;
    private final DeferXKeyDescriptor keyDescriptor;
    private final Object listenerBean;
    private final String listenerBeanName;
    private final Method invocableMethod;
    private final boolean acceptsContext;
    private final int resolvedMaxAttempts;
    private final Duration resolvedInitialBackoff;
    private final Duration resolvedMaxBackoff;

    DeferXEventMetadata(
            String eventTypeName,
            Class<?> eventClass,
            DeferXKeyDescriptor keyDescriptor,
            Object listenerBean,
            String listenerBeanName,
            Method invocableMethod,
            boolean acceptsContext,
            int resolvedMaxAttempts,
            Duration resolvedInitialBackoff,
            Duration resolvedMaxBackoff) {
        this.eventTypeName = eventTypeName;
        this.eventClass = eventClass;
        this.keyDescriptor = keyDescriptor;
        this.listenerBean = listenerBean;
        this.listenerBeanName = listenerBeanName;
        // 包私有 Bean 类上声明的 public 监听方法在跨包反射调用时需要显式放开访问控制，
        // 但绝不对非 public 方法绕过访问检查。
        if (invocableMethod != null
                && Modifier.isPublic(invocableMethod.getModifiers())
                && !Modifier.isPublic(invocableMethod.getDeclaringClass().getModifiers())) {
            invocableMethod.setAccessible(true);
        }
        this.invocableMethod = invocableMethod;
        this.acceptsContext = acceptsContext;
        this.resolvedMaxAttempts = resolvedMaxAttempts;
        this.resolvedInitialBackoff = resolvedInitialBackoff;
        this.resolvedMaxBackoff = resolvedMaxBackoff;
    }

    /**
     * 按事件类自动解析 {@code @DeferXKey} 并构建事件绑定元数据（供单测与内部装配使用，不暴露键描述符）。
     */
    public static DeferXEventMetadata bind(
            String eventTypeName,
            Class<?> eventClass,
            Object listenerBean,
            String listenerBeanName,
            Method invocableMethod,
            boolean acceptsContext,
            int resolvedMaxAttempts,
            Duration resolvedInitialBackoff,
            Duration resolvedMaxBackoff) {
        return new DeferXEventMetadata(
                eventTypeName,
                eventClass,
                DeferXKeyDescriptor.resolve(eventClass),
                listenerBean,
                listenerBeanName,
                invocableMethod,
                acceptsContext,
                resolvedMaxAttempts,
                resolvedInitialBackoff,
                resolvedMaxBackoff);
    }

    public String eventTypeName() {
        return eventTypeName;
    }

    public Class<?> eventClass() {
        return eventClass;
    }

    public boolean hasKey() {
        return keyDescriptor != null;
    }

    public int resolvedMaxAttempts() {
        return resolvedMaxAttempts;
    }

    public Duration resolvedInitialBackoff() {
        return resolvedInitialBackoff;
    }

    public Duration resolvedMaxBackoff() {
        return resolvedMaxBackoff;
    }

    DeferXKeyDescriptor keyDescriptor() {
        return keyDescriptor;
    }

    String listenerDescription() {
        String methodName = invocableMethod != null ? invocableMethod.getName() : "<none>";
        return listenerBeanName + "." + methodName;
    }

    /**
     * 从延迟事件实例提取并按声明类型编码业务标识文本；未声明 {@code @DeferXKey} 时返回 {@code null}。
     */
    public String extractBusinessKey(Object event) {
        if (keyDescriptor == null) {
            return null;
        }
        Object rawKey = keyDescriptor.extract(event);
        if (rawKey == null) {
            throw new IllegalArgumentException(
                    "事件 [" + eventTypeName + "] 声明了 @DeferXKey ["
                            + keyDescriptor.jsonPropertyName() + "]，但值为 null"
            );
        }
        return keyDescriptor.keyType().encode(rawKey);
    }

    /**
     * 校验外部查询/改期/取消传入的业务标识类型并编码为逻辑业务标识文本。
     */
    public String encodeLookupKey(Object key) {
        if (key == null) {
            throw new IllegalArgumentException("业务标识 key 不能为空");
        }
        if (keyDescriptor == null) {
            throw new IllegalArgumentException(
                    "事件 [" + eventTypeName + "] 未声明 @DeferXKey，不能按业务标识操作"
            );
        }
        keyDescriptor.keyType().verifyRuntimeValueType(key, eventTypeName);
        return keyDescriptor.keyType().encode(key);
    }

    /**
     * 通过注册阶段选定的 Spring 代理方法同步调用监听入口：
     * 正常返回时返回 {@code null}；业务方法抛出异常时解包 {@link InvocationTargetException} 返回原始原因；
     * 代理方法不可访问时抛出 {@link IllegalStateException}。
     */
    public Throwable invokeListener(Object event, DeferXContext context) {
        try {
            if (acceptsContext) {
                invocableMethod.invoke(listenerBean, event, context);
            } else {
                invocableMethod.invoke(listenerBean, event);
            }
            return null;
        } catch (InvocationTargetException ex) {
            return ex.getCause() != null ? ex.getCause() : ex;
        } catch (IllegalAccessException ex) {
            throw new IllegalStateException("无法调用 DeferX 监听方法: " + invocableMethod, ex);
        }
    }
}
