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

    public DeferXEventCodec() {
        ObjectMapper om = new ObjectMapper();
        om.registerModule(new JavaTimeModule());
        om.disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
        om.disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES);
        om.enable(DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES);
        this.mapper = om;
    }

    /**
     * 编码事件对象为 JSON 文本；若声明了 {@code @DeferXKey}，额外校验持久化属性名存在且非 null。
     */
    public String encode(Object event, DeferXKeyDescriptor keyDescriptor) {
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
            throw new IllegalStateException("事件 JSON 序列化失败: " + ex.getMessage(), ex);
        }
    }

    /**
     * 将 JSON 文本解码为指定事件类型，不写入 Java 类名。
     */
    public Object decode(String payload, Class<?> eventClass) {
        try {
            return mapper.readValue(payload, eventClass);
        } catch (JsonProcessingException ex) {
            throw new IllegalStateException("事件 JSON 反序列化失败: " + ex.getMessage(), ex);
        }
    }
}
