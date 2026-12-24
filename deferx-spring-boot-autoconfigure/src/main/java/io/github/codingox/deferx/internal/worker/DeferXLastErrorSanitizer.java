package io.github.codingox.deferx.internal.worker;

/**
 * 将失败原因收成可落库的 {@code last_error}：稳定分类 + 异常类型名，不含消息、堆栈或载荷。
 *
 * <p>写入前把实际 {@code U+0000} 转成字面 {@code \\u0000}，再按 Unicode 码点截断到 1000，
 * 不拆开 UTF-16 代理对。</p>
 *
 * @author CodingOX
 * @since 2026-12-24
 */
final class DeferXLastErrorSanitizer {

    static final int MAX_CODE_POINTS = 1000;

    private DeferXLastErrorSanitizer() {
    }

    static String listenerFailure(Throwable failure) {
        return sanitize("LISTENER", failure);
    }

    static String routeMissing() {
        return truncateCodePoints(escapeNul("ROUTE:missing"));
    }

    static String leaseExpired() {
        return truncateCodePoints(escapeNul("LEASE:expired"));
    }

    static String decodeFailure(Throwable failure) {
        return sanitize("DECODE", failure);
    }

    static String sanitize(String category, Throwable failure) {
        String typeName = "Unknown";
        if (failure != null) {
            String simple = failure.getClass().getSimpleName();
            if (simple != null && !simple.isEmpty()) {
                typeName = simple;
            }
        }
        String raw = category + ":" + typeName;
        return truncateCodePoints(escapeNul(raw));
    }

    private static String escapeNul(String raw) {
        return raw.replace("\u0000", "\\u0000");
    }

    private static String truncateCodePoints(String value) {
        if (value.codePointCount(0, value.length()) <= MAX_CODE_POINTS) {
            return value;
        }
        int end = value.offsetByCodePoints(0, MAX_CODE_POINTS);
        return value.substring(0, end);
    }
}
