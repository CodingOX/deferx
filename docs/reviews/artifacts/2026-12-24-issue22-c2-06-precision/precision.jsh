// 使用当前编译产物和 Surefire 依赖，不启动 Spring 上下文、不连接数据库。
// 通过独立的任意精度纳秒公式核对生产方法，避免把被测实现复制成期望。
import java.time.Duration;
import java.math.BigInteger;
import org.springframework.boot.convert.DurationStyle;
void checkBackoff() throws Exception {
    var method = Class.forName("io.github.codingox.deferx.internal.worker.DeferXWorker")
            .getDeclaredMethod("computeBackoff", int.class, Duration.class, Duration.class);
    method.setAccessible(true);
    Duration initial = DurationStyle.detectAndParse("PT0.0005S");
    System.out.println("Spring PT0.0005S => " + initial.toNanos() + "ns");
    if (!initial.equals(Duration.ofNanos(500_000))) throw new AssertionError(initial);
    BigInteger ms = BigInteger.valueOf(1_000_000);
    int checked = 0;
    for (long nanos : new long[]{1, 499_999, 500_000, 750_000, 999_999, 1_000_000, 1_000_001, 999_999_999, 10_000_000_000L}) {
        for (long cap : new long[]{1, 1_500_000, 999_999_999, 60_000_000_000L, Long.MAX_VALUE}) {
            if (nanos > cap) continue;
            for (int attempt : new int[]{1, 2, 3, 5, 31, 62, 63, 64, 100, Integer.MAX_VALUE}) {
                var bounded = BigInteger.valueOf(nanos).shiftLeft(Math.min(100, attempt - 1)).min(BigInteger.valueOf(cap));
                Duration expected = Duration.ofMillis(bounded.add(ms.subtract(BigInteger.ONE)).divide(ms).longValueExact());
                Object actual = method.invoke(null, attempt, Duration.ofNanos(nanos), Duration.ofNanos(cap));
                if (!expected.equals(actual)) throw new AssertionError(nanos + "/" + cap + "/" + attempt + ": " + actual + " != " + expected);
                checked++;
            }
        }
    }
    System.out.println("BigInteger oracle: " + checked + " passed");
    // 超出 long 毫秒换算范围；不把该算术对照当成 DB 日期范围验证。
    Duration huge = Duration.ofSeconds(Long.MAX_VALUE - 1);
    Duration limit = Duration.ofSeconds(Long.MAX_VALUE, 999_999_999);
    if (!method.invoke(null, 2, huge, limit).equals(limit)) throw new AssertionError("Duration overflow");
    System.out.println("Duration saturation: passed");
}
try { checkBackoff(); } catch (Throwable t) { t.printStackTrace(); System.exit(1); }
/exit
