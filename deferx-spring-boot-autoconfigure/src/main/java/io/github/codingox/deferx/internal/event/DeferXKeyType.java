package io.github.codingox.deferx.internal.event;

import java.util.UUID;

/**
 * V1 支持的 {@code @DeferXKey} 业务标识类型及精确文本编码规则。
 *
 * @author CodingOX
 * @since 2026-12-23
 */
public enum DeferXKeyType {
    STRING,
    INT,
    LONG,
    UUID;

    public static DeferXKeyType resolveSupported(Class<?> rawType) {
        if (rawType == String.class) {
            return STRING;
        }
        if (rawType == int.class || rawType == Integer.class) {
            return INT;
        }
        if (rawType == long.class || rawType == Long.class) {
            return LONG;
        }
        if (rawType == UUID.class) {
            return UUID;
        }
        throw new IllegalStateException(
                "DeferX 不支持的 @DeferXKey 标识类型: " + rawType.getName()
                        + "；V1 仅支持 String、int/Integer、long/Long、UUID"
        );
    }

    /**
     * 按声明类型严格校验运行时 key 对象类型（禁止 Integer/String 混用代替 Long 等隐式转换）。
     */
    public void verifyRuntimeValueType(Object value) {
        verifyRuntimeValueType(value, null);
    }

    /**
     * 带事件类型名称的运行时校验，失败消息必须含 eventType、expected、actual。
     */
    public void verifyRuntimeValueType(Object value, String eventType) {
        boolean match = switch (this) {
            case STRING -> value instanceof String;
            case INT -> value instanceof Integer;
            case LONG -> value instanceof Long;
            case UUID -> value instanceof UUID;
        };
        if (!match) {
            String eventPart = eventType == null ? "" : "eventType=" + eventType + ", ";
            throw new IllegalArgumentException(
                    "业务标识类型不匹配: " + eventPart
                            + "expected=" + this
                            + ", actual=" + value.getClass().getName()
            );
        }
    }

    /**
     * 按契约编码业务标识：String 保留原 Unicode 序列，整数用十进制，UUID 用小写标准文本。
     */
    public String encode(Object value) {
        verifyRuntimeValueType(value);
        return switch (this) {
            case STRING -> (String) value;
            case INT, LONG -> String.valueOf(value);
            case UUID -> value.toString().toLowerCase(java.util.Locale.ROOT);
        };
    }
}
