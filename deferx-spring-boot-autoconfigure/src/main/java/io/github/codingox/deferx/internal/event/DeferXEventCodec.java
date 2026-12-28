package io.github.codingox.deferx.internal.event;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;

/**
 * DeferX 私有 Jackson 2 编解码器。
 *
 * <p>独立实例，绝不发布为 Spring Bean，不借用或修改应用 Web {@link ObjectMapper}。
 * 显式注册 Java 时间模块并输出 ISO-8601 文本，不按类路径自动发现模块，也不写入 Java 类名。</p>
 *
 * @author CodingOX
 * @since 2026-12-23
 */
public final class DeferXEventCodec {

    private final ObjectMapper mapper;

    /**
     * 构造仅注册 {@link JavaTimeModule} 的独立私有编解码器。
     */
    public DeferXEventCodec() {
        ObjectMapper om = new ObjectMapper();
        om.registerModule(new JavaTimeModule());
        om.disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
        om.disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES);
        om.enable(DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES);
        this.mapper = om;
    }

    /**
     * 按已注册事件元数据编码为 JSON 文本；若声明了 {@code @DeferXKey}，额外校验持久化属性名存在且非 null。
     *
     * @param event 待编码的事件对象
     * @param metadata 已注册的事件元数据，可为 {@code null}
     * @return JSON 载荷文本
     */
    public String encode(Object event, DeferXEventMetadata metadata) {
        return encode(event, metadata != null ? metadata.keyDescriptor() : null);
    }

    /**
     * 包私有编码入口：供同包编解码测试直接按 {@link DeferXKeyDescriptor} 验证 C1 契约。
     */
    String encode(Object event, DeferXKeyDescriptor keyDescriptor) {
        try {
            String json = mapper.writeValueAsString(event);
            if (keyDescriptor != null) {
                JsonNode root = mapper.readTree(json);
                JsonNode keyNode = root != null ? root.get(keyDescriptor.jsonPropertyName()) : null;
                if (keyNode == null || keyNode.isNull()) {
                    throw new IllegalArgumentException(
                            "事件序列化后的 JSON 缺少非空业务标识属性 [" + keyDescriptor.jsonPropertyName() + "]"
                    );
                }
            }
            return json;
        } catch (JsonProcessingException ex) {
            throw new IllegalStateException("事件 JSON 序列化失败: " + ex.getClass().getSimpleName(), ex);
        }
    }

    /**
     * 将 JSON 文本解码为指定事件类型，不写入 Java 类名。
     *
     * @param payload JSON 载荷文本
     * @param eventClass 目标事件类型
     * @return 解码后的事件实例
     */
    public Object decode(String payload, Class<?> eventClass) {
        try {
            return mapper.readValue(payload, eventClass);
        } catch (JsonProcessingException ex) {
            throw new IllegalStateException("事件 JSON 反序列化失败: " + ex.getClass().getSimpleName(), ex);
        }
    }

    /**
     * 按已注册事件元数据执行消费端解码与 C1 业务标识一致性复核。
     *
     * @param payload JSON 载荷文本
     * @param metadata 已注册的事件元数据
     * @param persistedBusinessKey 任务行持久化的 {@code business_key}，无键时为 {@code null}
     * @return 解码并复核通过的事件实例
     */
    public Object decode(String payload, DeferXEventMetadata metadata, String persistedBusinessKey) {
        return decode(payload, metadata.eventClass(), metadata.keyDescriptor(), persistedBusinessKey);
    }

    /**
     * 消费端解码：
     * <ul>
     *   <li>未声明 {@code @DeferXKey} 时仅允许任务行 {@code business_key} 为 {@code null}，防止删键版本静默消费存量有键任务；</li>
     *   <li>声明 {@code @DeferXKey} 时先确认 JSON 属性存在、非 {@code null} 且标量类型匹配（禁隐式强转），再与任务行 {@code business_key} 精确比较。</li>
     * </ul>
     *
     * <p>合法的整数 {@code 0} 与空串仍有效；报错信息严格脱敏，不输出原始键值或载荷。</p>
     */
    Object decode(
            String payload,
            Class<?> eventClass,
            DeferXKeyDescriptor keyDescriptor,
            String persistedBusinessKey) {
        if (keyDescriptor == null) {
            if (persistedBusinessKey != null) {
                throw new IllegalStateException(
                        "事件未声明 @DeferXKey，但任务行存在非空 business_key，禁止跨不兼容标识版本消费"
                );
            }
            return decode(payload, eventClass);
        }
        try {
            JsonNode root = mapper.readTree(payload);
            JsonNode keyNode = root != null ? root.get(keyDescriptor.jsonPropertyName()) : null;
            if (keyNode == null || keyNode.isNull()) {
                throw new IllegalStateException(
                        "事件 JSON 缺少非空业务标识属性 [" + keyDescriptor.jsonPropertyName() + "]"
                );
            }
            // 在反序列化前校验 JSON 原始标量类型，避免 Jackson 隐式强转掩盖声明类型变更
            verifyKeyJsonNodeType(keyNode, keyDescriptor);
            Object event = mapper.treeToValue(root, eventClass);
            Object rawKey = keyDescriptor.extract(event);
            if (rawKey == null) {
                throw new IllegalStateException(
                        "事件还原后的业务标识属性 [" + keyDescriptor.jsonPropertyName() + "] 为 null"
                );
            }
            String encoded;
            try {
                encoded = keyDescriptor.keyType().encode(rawKey);
            } catch (RuntimeException ex) {
                throw new IllegalStateException("事件业务标识编码失败: " + ex.getClass().getSimpleName(), ex);
            }
            if (persistedBusinessKey == null || !persistedBusinessKey.equals(encoded)) {
                throw new IllegalStateException(
                        "事件业务标识与任务行 business_key 不一致: property="
                                + keyDescriptor.jsonPropertyName()
                                + ", persistedPresent=" + (persistedBusinessKey != null)
                );
            }
            return event;
        } catch (JsonProcessingException ex) {
            throw new IllegalStateException("事件 JSON 反序列化失败: " + ex.getClass().getSimpleName(), ex);
        }
    }

    /**
     * 按声明的 {@link DeferXKeyType} 严格校验 JSON 节点标量类型，避免数字/字符串/浮点间隐式强转。
     */
    private static void verifyKeyJsonNodeType(JsonNode keyNode, DeferXKeyDescriptor keyDescriptor) {
        DeferXKeyType expected = keyDescriptor.keyType();
        boolean matched = switch (expected) {
            case STRING, UUID -> keyNode.isTextual();
            case INT, LONG -> keyNode.isIntegralNumber();
        };
        if (!matched) {
            throw new IllegalStateException(
                    "事件 JSON 业务标识属性 [" + keyDescriptor.jsonPropertyName()
                            + "] 类型不匹配: expected=" + expected
                            + ", actual=" + keyNode.getNodeType()
            );
        }
    }
}
