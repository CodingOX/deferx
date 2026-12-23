package io.github.codingox.deferx.internal.event;

import io.github.codingox.deferx.DeferXContext;
import io.github.codingox.deferx.DeferXKey;
import io.github.codingox.deferx.DeferXListener;
import io.github.codingox.deferx.DeferXType;
import io.github.codingox.deferx.autoconfigure.DeferXProperties;
import org.springframework.aop.support.AopUtils;
import org.springframework.beans.factory.ListableBeanFactory;
import org.springframework.beans.factory.SmartInitializingSingleton;
import org.springframework.beans.factory.config.SingletonBeanRegistry;
import org.springframework.boot.convert.DurationStyle;
import org.springframework.core.annotation.AnnotatedElementUtils;
import org.springframework.scheduling.annotation.Async;
import org.springframework.util.ClassUtils;
import org.springframework.util.StringUtils;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.lang.reflect.RecordComponent;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * 监听注册器：在全部单例就绪后（{@link SmartInitializingSingleton}）扫描 Spring Bean 的 {@link DeferXListener}。
 *
 * <p>延迟至单例就绪阶段扫描，可彻底避免业务服务同时构造器注入 {@code DeferXScheduler}
 * 又声明 {@code @DeferXListener} 引发的循环依赖。</p>
 *
 * @author CodingOX
 * @since 2026-12-23
 */
public final class DeferXListenerRegistrar implements SmartInitializingSingleton {

    private static final int MAX_EVENT_TYPE_UTF8_BYTES = 64;

    private final ListableBeanFactory beanFactory;
    private final DeferXEventRegistry registry;
    private final DeferXProperties properties;

    public DeferXListenerRegistrar(
            ListableBeanFactory beanFactory,
            DeferXEventRegistry registry,
            DeferXProperties properties) {
        this.beanFactory = beanFactory;
        this.registry = registry;
        this.properties = properties;
    }

    @Override
    public void afterSingletonsInstantiated() {
        validateGlobalRetryDefaults();

        String[] beanNames = beanFactory.getBeanDefinitionNames();
        for (String beanName : beanNames) {
            if (beanFactory instanceof SingletonBeanRegistry sbr && !sbr.containsSingleton(beanName)) {
                // 对未实例化的单例 Bean（例如 @Lazy）先仅通过类型元信息探测，
                // 避免无差别实例化无关 Bean；确有声明 @DeferXListener 时才获取并校验注册
                Class<?> candidateType = beanFactory.getType(beanName, false);
                if (candidateType == null || !hasListenerAnnotation(ClassUtils.getUserClass(candidateType))) {
                    continue;
                }
            }
            Object bean = beanFactory.getBean(beanName);
            if (bean == null) {
                continue;
            }
            Class<?> targetClass = AopUtils.getTargetClass(bean);
            scanTargetClass(beanName, bean, targetClass);
        }
    }

    private static boolean hasListenerAnnotation(Class<?> userClass) {
        for (Class<?> cur = userClass; cur != null && cur != Object.class; cur = cur.getSuperclass()) {
            for (Method method : cur.getDeclaredMethods()) {
                if (!method.isBridge() && !method.isSynthetic()
                        && AnnotatedElementUtils.hasAnnotation(method, DeferXListener.class)) {
                    return true;
                }
            }
        }
        return false;
    }

    private void validateGlobalRetryDefaults() {
        DeferXProperties.Retry retry = properties.getRetry();
        if (retry.getMaxAttempts() <= 0) {
            throw new IllegalStateException("deferx.retry.max-attempts 必须为正整数，当前: " + retry.getMaxAttempts());
        }
        Duration initial = retry.getInitialBackoff();
        Duration max = retry.getMaxBackoff();
        if (initial == null || initial.isZero() || initial.isNegative()) {
            throw new IllegalStateException("deferx.retry.initial-backoff 必须为正时长，当前: " + initial);
        }
        if (max == null || max.isZero() || max.isNegative()) {
            throw new IllegalStateException("deferx.retry.max-backoff 必须为正时长，当前: " + max);
        }
        if (initial.compareTo(max) > 0) {
            throw new IllegalStateException(
                    "deferx.retry.initial-backoff (" + initial + ") 不得大于 deferx.retry.max-backoff (" + max + ")"
            );
        }
    }

    private void scanTargetClass(String beanName, Object bean, Class<?> targetClass) {
        Class<?> userClass = ClassUtils.getUserClass(targetClass);
        for (Class<?> cur = userClass; cur != null && cur != Object.class; cur = cur.getSuperclass()) {
            for (Method method : cur.getDeclaredMethods()) {
                DeferXListener annotation = AnnotatedElementUtils.findMergedAnnotation(method, DeferXListener.class);
                if (annotation == null) {
                    continue;
                }
                if (method.isBridge() || method.isSynthetic()) {
                    continue;
                }
                registerListenerMethod(beanName, bean, method, annotation);
            }
        }
    }

    private void registerListenerMethod(
            String beanName,
            Object bean,
            Method declaredMethod,
            DeferXListener annotation) {
        // 1. 校验 Spring 代理可调用性（先定位可调用方法，以便同时校验接口与实现上的 @Async）
        Method invocableMethod = null;
        // 先校验基础签名（返回、修饰符、参数），保持错误消息清晰稳定
        if (AnnotatedElementUtils.hasAnnotation(declaredMethod, Async.class)
                || AnnotatedElementUtils.hasAnnotation(AopUtils.getTargetClass(bean), Async.class)
                || AnnotatedElementUtils.hasAnnotation(bean.getClass(), Async.class)) {
            throw new IllegalStateException(String.format(
                    "DeferX 不支持异步监听方法 [%s.%s]（@Async）；监听必须同步返回",
                    beanName, declaredMethod.getName()
            ));
        }

        // 2. 校验公开、非静态、void 返回值
        int modifiers = declaredMethod.getModifiers();
        if (!Modifier.isPublic(modifiers)) {
            throw new IllegalStateException(String.format(
                    "DeferX 监听方法 [%s.%s] 必须为 public 方法",
                    beanName, declaredMethod.getName()
            ));
        }
        if (Modifier.isStatic(modifiers)) {
            throw new IllegalStateException(String.format(
                    "DeferX 监听方法 [%s.%s] 不能为 static 方法",
                    beanName, declaredMethod.getName()
            ));
        }
        if (declaredMethod.getReturnType() != void.class) {
            throw new IllegalStateException(String.format(
                    "DeferX 监听方法 [%s.%s] 返回类型必须为 void，实际: %s",
                    beanName, declaredMethod.getName(), declaredMethod.getReturnType().getName()
            ));
        }

        // 3. 校验参数签名：(Event) 或 (Event, DeferXContext)
        Class<?>[] paramTypes = declaredMethod.getParameterTypes();
        if (paramTypes.length != 1 && paramTypes.length != 2) {
            throw new IllegalStateException(String.format(
                    "DeferX 监听方法 [%s.%s] 参数签名非法，仅允许 (Event) 或 (Event, DeferXContext)，实际参数个数: %d",
                    beanName, declaredMethod.getName(), paramTypes.length
            ));
        }
        boolean acceptsContext = paramTypes.length == 2;
        if (acceptsContext && paramTypes[1] != DeferXContext.class) {
            throw new IllegalStateException(String.format(
                    "DeferX 监听方法 [%s.%s] 第二个参数必须为 DeferXContext，实际: %s",
                    beanName, declaredMethod.getName(), paramTypes[1].getName()
            ));
        }

        // 4. 校验 Spring 代理可调用性（禁止解包绕过代理），并检查接口/代理方法上的 @Async
        try {
            invocableMethod = AopUtils.selectInvocableMethod(declaredMethod, bean.getClass());
        } catch (IllegalStateException ex) {
            throw new IllegalStateException(String.format(
                    "DeferX 监听方法 [%s.%s] 无法通过当前 Spring 代理调用（常见于 JDK 动态代理未在接口上暴露方法）；请暴露接口方法或调整代理模式。原因: %s",
                    beanName, declaredMethod.getName(), ex.getMessage()
            ), ex);
        }
        if (AnnotatedElementUtils.hasAnnotation(invocableMethod, Async.class)) {
            throw new IllegalStateException(String.format(
                    "DeferX 不支持异步监听方法 [%s.%s]（@Async）；监听必须同步返回",
                    beanName, declaredMethod.getName()
            ));
        }

        // 5. 校验事件类 @DeferXType 名称
        Class<?> eventClass = paramTypes[0];
        String eventTypeName = resolveEventTypeName(eventClass);

        // 6. 校验 @DeferXKey（record 组件与同名字段合并去重，最多一个）
        DeferXKeyDescriptor keyDescriptor = resolveKeyDescriptor(eventClass);

        // 7. 校验并合并监听级重试配置
        RetrySettings retry = resolveRetrySettings(beanName, declaredMethod.getName(), annotation);

        registry.register(new DeferXEventMetadata(
                eventTypeName,
                eventClass,
                keyDescriptor,
                bean,
                beanName,
                invocableMethod,
                acceptsContext,
                retry.maxAttempts(),
                retry.initialBackoff(),
                retry.maxBackoff()
        ));
    }

    private String resolveEventTypeName(Class<?> eventClass) {
        DeferXType typeAnnotation = eventClass.getAnnotation(DeferXType.class);
        if (typeAnnotation == null) {
            throw new IllegalStateException(
                    "DeferX 事件类 [" + eventClass.getName() + "] 缺少 @DeferXType 注解"
            );
        }
        String name = typeAnnotation.value();
        if (!StringUtils.hasText(name)) {
            throw new IllegalStateException(
                    "DeferX 事件类 [" + eventClass.getName() + "] 的 @DeferXType 名称不能为空"
            );
        }
        if (name.indexOf('\0') >= 0) {
            throw new IllegalStateException(
                    "DeferX 事件类 [" + eventClass.getName() + "] 的 @DeferXType 名称不能包含零字符 (U+0000)"
            );
        }
        int utf8Bytes = name.getBytes(StandardCharsets.UTF_8).length;
        if (utf8Bytes > MAX_EVENT_TYPE_UTF8_BYTES) {
            throw new IllegalStateException(String.format(
                    "DeferX 事件类型 [%s] UTF-8 字节长度 %d 超过上限 %d",
                    name, utf8Bytes, MAX_EVENT_TYPE_UTF8_BYTES
            ));
        }
        return name;
    }

    private DeferXKeyDescriptor resolveKeyDescriptor(Class<?> eventClass) {
        Map<String, DeferXKeyDescriptor> keysByDeclaringKey = new LinkedHashMap<>();
        java.util.Set<String> recordComponentKeyNames = new java.util.HashSet<>();

        if (eventClass.isRecord()) {
            for (RecordComponent component : eventClass.getRecordComponents()) {
                if (component.isAnnotationPresent(DeferXKey.class)) {
                    DeferXKeyType keyType = DeferXKeyType.resolveSupported(component.getType());
                    keysByDeclaringKey.put("record:" + component.getName(),
                            DeferXKeyDescriptor.forRecordComponent(component, keyType));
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
                        DeferXKeyDescriptor.forField(field, keyType));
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

    private RetrySettings resolveRetrySettings(
            String beanName,
            String methodName,
            DeferXListener annotation) {
        DeferXProperties.Retry defaults = properties.getRetry();

        int maxAttempts = annotation.maxAttempts();
        if (maxAttempts == -1) {
            maxAttempts = defaults.getMaxAttempts();
        } else if (maxAttempts <= 0) {
            throw new IllegalStateException(String.format(
                    "DeferX 监听方法 [%s.%s] 的 maxAttempts 必须为正整数或 -1（继承），实际: %d",
                    beanName, methodName, maxAttempts
            ));
        }

        // 契约仅允许空字符串 "" 表示继承全局退避，纯空白串必须作为非法时长文本拒绝
        Duration initialBackoff = defaults.getInitialBackoff();
        if (!annotation.initialBackoff().isEmpty()) {
            initialBackoff = parsePositiveDuration(
                    annotation.initialBackoff(), beanName, methodName, "initialBackoff"
            );
        }

        Duration maxBackoff = defaults.getMaxBackoff();
        if (!annotation.maxBackoff().isEmpty()) {
            maxBackoff = parsePositiveDuration(
                    annotation.maxBackoff(), beanName, methodName, "maxBackoff"
            );
        }

        if (initialBackoff.compareTo(maxBackoff) > 0) {
            throw new IllegalStateException(String.format(
                    "DeferX 监听方法 [%s.%s] 的 initialBackoff (%s) 不得大于 maxBackoff (%s)",
                    beanName, methodName, initialBackoff, maxBackoff
            ));
        }

        return new RetrySettings(maxAttempts, initialBackoff, maxBackoff);
    }

    private static Duration parsePositiveDuration(
            String text,
            String beanName,
            String methodName,
            String attrName) {
        Duration parsed;
        try {
            parsed = DurationStyle.detectAndParse(text);
        } catch (IllegalArgumentException ex) {
            throw new IllegalStateException(String.format(
                    "DeferX 监听方法 [%s.%s] 的 %s 时长文本非法: %s",
                    beanName, methodName, attrName, text
            ), ex);
        }
        if (parsed == null || parsed.isZero() || parsed.isNegative()) {
            throw new IllegalStateException(String.format(
                    "DeferX 监听方法 [%s.%s] 的 %s 必须为正时长，实际: %s",
                    beanName, methodName, attrName, text
            ));
        }
        return parsed;
    }

    private record RetrySettings(int maxAttempts, Duration initialBackoff, Duration maxBackoff) {
    }
}
