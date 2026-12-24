package io.github.codingox.deferx.internal.jdbc;

import org.springframework.jdbc.datasource.DelegatingDataSource;

import javax.sql.DataSource;
import java.lang.reflect.Method;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Worker 数据库调用时限基线与有效时限探测工具（仅读取连接池配置，绝不修改业务池参数，不引入 HikariCP 编译依赖）。
 *
 * @author CodingOX
 * @since 2026-12-24
 */
public final class DeferXDbTimeouts {

    public static final Duration DEFAULT_LOCK_WAIT_TIMEOUT = Duration.ofSeconds(5);
    public static final Duration DEFAULT_SQL_TIMEOUT = Duration.ofSeconds(10);
    public static final Duration DEFAULT_TX_TIMEOUT = Duration.ofSeconds(15);
    private static final Pattern PG_DURATION_PART = Pattern.compile("(-?\\d+)\\s*(ms|us|min|s|h|d)?");

    private final Duration lockWaitTimeout;
    private final Duration sqlTimeout;
    private final Duration txTimeout;

    public DeferXDbTimeouts(Duration lockWaitTimeout, Duration sqlTimeout, Duration txTimeout) {
        this.lockWaitTimeout = requirePositive(lockWaitTimeout, "lockWaitTimeout");
        this.sqlTimeout = requirePositive(sqlTimeout, "sqlTimeout");
        this.txTimeout = requirePositive(txTimeout, "txTimeout");
    }

    public static DeferXDbTimeouts defaults() {
        return new DeferXDbTimeouts(DEFAULT_LOCK_WAIT_TIMEOUT, DEFAULT_SQL_TIMEOUT, DEFAULT_TX_TIMEOUT);
    }

    public Duration lockWaitTimeout() {
        return lockWaitTimeout;
    }

    public Duration sqlTimeout() {
        return sqlTimeout;
    }

    public Duration txTimeout() {
        return txTimeout;
    }

    public long lockWaitTimeoutMillis() {
        return lockWaitTimeout.toMillis();
    }

    public int lockWaitTimeoutSeconds() {
        return toCeilSeconds(lockWaitTimeout);
    }

    public long sqlTimeoutMillis() {
        return sqlTimeout.toMillis();
    }

    public int sqlTimeoutSeconds() {
        return toCeilSeconds(sqlTimeout);
    }

    public int txTimeoutSeconds() {
        return toCeilSeconds(txTimeout);
    }

    /**
     * 只读探测接入应用连接池的连接获取超时及来源；不改写任何连接池配置。
     */
    public static ConnectionTimeoutInfo inspectConnectionTimeout(DataSource dataSource) {
        if (dataSource == null) {
            return new ConnectionTimeoutInfo(-1L, "pool-default");
        }
        DataSource target = unwrapDataSource(dataSource);

        Long hikariTimeout = invokeLongGetter(target, "getConnectionTimeout");
        if (hikariTimeout != null && hikariTimeout > 0L) {
            return new ConnectionTimeoutInfo(hikariTimeout, "pool.getConnectionTimeout");
        }

        Long maxWaitMillis = invokeLongGetter(target, "getMaxWaitMillis");
        if (maxWaitMillis != null && maxWaitMillis > 0L) {
            return new ConnectionTimeoutInfo(maxWaitMillis, "pool.getMaxWaitMillis");
        }

        try {
            int loginTimeoutSec = target.getLoginTimeout();
            if (loginTimeoutSec > 0) {
                return new ConnectionTimeoutInfo(
                        TimeUnit.SECONDS.toMillis(loginTimeoutSec), "dataSource.getLoginTimeout");
            }
        } catch (SQLException | RuntimeException ignored) {
            // 部分测试代理或驱动未实现 getLoginTimeout，回退到 pool-default
        }
        return new ConnectionTimeoutInfo(-1L, "pool-default");
    }

    /**
     * 将 PostgreSQL 时长字符串（如 {@code "5s"}、{@code "5000ms"}、{@code "1min 30s"}、
     * {@code "1h 2min 500ms"}、{@code "0"}）解析为毫秒。
     * 返回 {@code 0} 表示无限制（PG {@code 0}/{@code off}）；无法解析时抛出 {@link IllegalArgumentException}。
     */
    public static long parsePgDurationMillis(String raw) {
        if (raw == null) {
            return 0L;
        }
        String normalized = raw.trim().toLowerCase(Locale.ROOT);
        if (normalized.isEmpty() || "0".equals(normalized) || "off".equals(normalized)) {
            return 0L;
        }
        long totalMillis = 0L;
        int pos = 0;
        int len = normalized.length();
        Matcher matcher = PG_DURATION_PART.matcher(normalized);
        while (pos < len) {
            while (pos < len && Character.isWhitespace(normalized.charAt(pos))) {
                pos++;
            }
            if (pos >= len) {
                break;
            }
            matcher.region(pos, len);
            if (!matcher.lookingAt()) {
                throw new IllegalArgumentException("无法解析 PostgreSQL 时长: " + raw);
            }
            long value = Long.parseLong(matcher.group(1));
            String unit = matcher.group(2);
            long partMillis = toPgUnitMillis(value, unit);
            totalMillis = Math.addExact(totalMillis, partMillis);
            pos = matcher.end();
        }
        return totalMillis;
    }

    private static long toPgUnitMillis(long value, String unit) {
        if (unit == null || "ms".equals(unit)) {
            return value;
        }
        return switch (unit) {
            case "us" -> value <= 0L ? 0L : Math.max(1L, (value + 999L) / 1000L);
            case "min" -> TimeUnit.MINUTES.toMillis(value);
            case "s" -> TimeUnit.SECONDS.toMillis(value);
            case "h" -> TimeUnit.HOURS.toMillis(value);
            case "d" -> TimeUnit.DAYS.toMillis(value);
            default -> throw new IllegalArgumentException("不支持的 PostgreSQL 时长单位: " + unit);
        };
    }

    private static DataSource unwrapDataSource(DataSource dataSource) {
        Set<DataSource> visited = Collections.newSetFromMap(new IdentityHashMap<>());
        DataSource current = dataSource;
        while (current instanceof DelegatingDataSource delegating && visited.add(current)) {
            DataSource target = delegating.getTargetDataSource();
            if (target == null) {
                break;
            }
            current = target;
        }
        return current;
    }

    private static Long invokeLongGetter(DataSource target, String methodName) {
        try {
            Method method = target.getClass().getMethod(methodName);
            if (method.getParameterCount() != 0) {
                return null;
            }
            Object value = method.invoke(target);
            if (value instanceof Number number) {
                return number.longValue();
            }
        } catch (ReflectiveOperationException | RuntimeException ignored) {
            // 非目标连接池类型或无访问权限时继续尝试下一候选
        }
        return null;
    }

    private static Duration requirePositive(Duration value, String name) {
        if (value == null || value.isZero() || value.isNegative()) {
            throw new IllegalArgumentException(name + " 必须为正时长，当前: " + value);
        }
        return value;
    }

    private static int toCeilSeconds(Duration duration) {
        long millis = duration.toMillis();
        if (millis <= 0L) {
            return 1;
        }
        long seconds = (millis + 999L) / 1000L;
        return seconds > Integer.MAX_VALUE ? Integer.MAX_VALUE : (int) seconds;
    }

    /**
     * 只读探测到的连接获取超时及其来源。
     */
    public record ConnectionTimeoutInfo(long timeoutMillis, String source) {
    }

    /**
     * 单次数据库调用实际生效的三段时限及来源快照。
     */
    public record DbTimeoutSnapshot(
            long connectionTimeoutMillis,
            String connectionTimeoutSource,
            long lockWaitTimeoutMillis,
            String lockWaitTimeoutSource,
            long sqlTimeoutMillis,
            String sqlTimeoutSource
    ) {
    }
}
