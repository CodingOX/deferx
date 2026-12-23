package io.github.codingox.deferx.internal.scheduler;

import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;

/**
 * DeferX 计划时间校验与对齐规则。
 *
 * <p>采用保守的双库公共窗口闭区间 [{@code 1000-01-01T00:00:00Z}, {@code 9999-12-31T23:59:59Z}]；
 * 先检查输入或加法结果是否越界/溢出，再向上对齐到 UTC 毫秒并复核，严禁先做 epoch 毫秒转换或吞掉溢出。</p>
 *
 * @author CodingOX
 * @since 2026-12-23
 */
public final class DeferXTimeRules {

    public static final Instant MIN_SCHEDULED_AT = Instant.parse("1000-01-01T00:00:00Z");
    public static final Instant MAX_SCHEDULED_AT = Instant.parse("9999-12-31T23:59:59Z");

    private static final int NANOS_PER_MILLI = 1_000_000;

    private DeferXTimeRules() {
    }

    /**
     * 校验绝对计划时间并向上对齐到 UTC 毫秒。
     */
    public static Instant validateAndCeilToMillis(Instant input) {
        if (input == null) {
            throw new IllegalArgumentException("计划执行时间 scheduledAt 不能为空");
        }
        if (input.isBefore(MIN_SCHEDULED_AT) || input.isAfter(MAX_SCHEDULED_AT)) {
            throw new IllegalArgumentException(String.format(
                    "计划执行时间 %s 超出双库公共窗口 [%s, %s]",
                    input, MIN_SCHEDULED_AT, MAX_SCHEDULED_AT
            ));
        }

        int nano = input.getNano();
        int remainder = nano % NANOS_PER_MILLI;
        Instant aligned = remainder == 0
                ? input
                : input.truncatedTo(ChronoUnit.MILLIS).plusMillis(1);

        // 对齐后再次复核窗口边界（例如 9999-12-31T23:59:58.999999999Z 对齐到上界整秒仍合法）
        if (aligned.isBefore(MIN_SCHEDULED_AT) || aligned.isAfter(MAX_SCHEDULED_AT)) {
            throw new IllegalArgumentException(String.format(
                    "计划执行时间 %s 向上对齐至 UTC 毫秒 (%s) 后超出双库公共窗口 [%s, %s]",
                    input, aligned, MIN_SCHEDULED_AT, MAX_SCHEDULED_AT
            ));
        }
        return aligned;
    }

    /**
     * 预先校验相对延迟非空且非负（在访问数据库取时前调用）。
     */
    public static void validateDelay(Duration delay) {
        if (delay == null) {
            throw new IllegalArgumentException("相对延迟 delay 不能为空");
        }
        if (delay.isNegative()) {
            throw new IllegalArgumentException("相对延迟 delay 不能为负数: " + delay);
        }
    }

    /**
     * 以 DB 当前时间为基准加上相对延迟，捕获溢出并套用同一绝对时间窗口与毫秒向上对齐规则。
     */
    public static Instant resolveFromDbNow(Instant dbNow, Duration delay) {
        validateDelay(delay);
        Instant candidate;
        try {
            candidate = dbNow.plus(delay);
        } catch (ArithmeticException | java.time.DateTimeException ex) {
            throw new IllegalArgumentException(
                    "相对延迟 " + delay + " 与当前 DB 时间 " + dbNow + " 相加发生溢出", ex
            );
        }
        return validateAndCeilToMillis(candidate);
    }
}
