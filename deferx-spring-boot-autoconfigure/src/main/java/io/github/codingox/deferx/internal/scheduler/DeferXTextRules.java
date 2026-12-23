package io.github.codingox.deferx.internal.scheduler;

import java.nio.charset.StandardCharsets;

/**
 * 业务标识与任务备注文本校验/截断规则。
 *
 * <p>因 PostgreSQL 文本列拒绝 {@code U+0000}，两库均在执行 SQL 前拒绝含实际零字符的业务标识与完整备注；
 * 备注在完成全量零字符检查后才按 Unicode 码点截断至 255 个码点，绝不拆开 UTF-16 代理对。</p>
 *
 * @author CodingOX
 * @since 2026-12-23
 */
public final class DeferXTextRules {

    public static final int MAX_BUSINESS_KEY_UTF8_BYTES = 512;
    public static final int MAX_REMARK_CODE_POINTS = 255;

    private DeferXTextRules() {
    }

    /**
     * 校验已编码的业务标识文本，并返回用于 {@code active_key} 的精确 UTF-8 字节。
     */
    public static byte[] validateBusinessKeyAndEncodeUtf8(String encodedKey) {
        if (encodedKey.indexOf('\0') >= 0) {
            throw new IllegalArgumentException("业务标识不能包含实际零字符 (U+0000)");
        }
        byte[] utf8 = encodedKey.getBytes(StandardCharsets.UTF_8);
        if (utf8.length > MAX_BUSINESS_KEY_UTF8_BYTES) {
            throw new IllegalArgumentException(String.format(
                    "业务标识 UTF-8 字节长度 %d 超过上限 %d",
                    utf8.length, MAX_BUSINESS_KEY_UTF8_BYTES
            ));
        }
        return utf8;
    }

    /**
     * 校验完整任务备注不含实际零字符，并按 Unicode 码点安全截断到最多 255 个码点。
     */
    public static String validateAndTruncateRemark(String remark) {
        if (remark == null) {
            return null;
        }
        if (remark.indexOf('\0') >= 0) {
            throw new IllegalArgumentException("任务备注不能包含实际零字符 (U+0000)");
        }
        int codePoints = remark.codePointCount(0, remark.length());
        if (codePoints <= MAX_REMARK_CODE_POINTS) {
            return remark;
        }
        int endIndex = remark.offsetByCodePoints(0, MAX_REMARK_CODE_POINTS);
        return remark.substring(0, endIndex);
    }
}
