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

    /** 默认锁等待超时（5 秒）。 */
    public static final Duration DEFAULT_LOCK_WAIT_TIMEOUT = Duration.ofSeconds(5);
    /** 默认单条 SQL 超时（10 秒）。 */
    public static final Duration DEFAULT_SQL_TIMEOUT = Duration.ofSeconds(10);
    /** 默认短事务超时（15 秒）。 */
    public static final Duration DEFAULT_TX_TIMEOUT = Duration.ofSeconds(15);
    private static final Pattern PG_DURATION_PART = Pattern.compile("(-?\\d+)\\s*(ms|us|min|s|h|d)?");

    private final Duration lockWaitTimeout;
    private final Duration sqlTimeout;
    private final Duration txTimeout;

    /**
     * 构造数据库调用三段时限配置。
     *
     * @param lockWaitTimeout 锁等待超时（正时长）
     * @param sqlTimeout SQL 执行超时（正时长）
     * @param txTimeout 事务超时（正时长）
     */
    public DeferXDbTimeouts(Duration lockWaitTimeout, Duration sqlTimeout, Duration txTimeout) {
        this.lockWaitTimeout = requirePositive(lockWaitTimeout, "lockWaitTimeout");
        this.sqlTimeout = requirePositive(sqlTimeout, "sqlTimeout");
        this.txTimeout = requirePositive(txTimeout, "txTimeout");
    }

    /**
     * 返回默认三段时限基线。
     *
     * @return 默认时限配置
     */
    public static DeferXDbTimeouts defaults() {
        return new DeferXDbTimeouts(DEFAULT_LOCK_WAIT_TIMEOUT, DEFAULT_SQL_TIMEOUT, DEFAULT_TX_TIMEOUT);
    }

    /**
     * 返回锁等待超时。
     *
     * @return 锁等待超时
     */
    public Duration lockWaitTimeout() {
        return lockWaitTimeout;
    }

    /**
     * 返回 SQL 执行超时。
     *
     * @return SQL 执行超时
     */
    public Duration sqlTimeout() {
        return sqlTimeout;
    }

    /**
     * 返回事务超时。
     *
     * @return 事务超时
     */
    public Duration txTimeout() {
        return txTimeout;
    }

    /**
     * 返回锁等待超时（毫秒）。
     *
     * @return 锁等待毫秒数
     */
    public long lockWaitTimeoutMillis() {
        return lockWaitTimeout.toMillis();
    }

    /**
     * 返回锁等待超时（向上取整秒）。
     *
     * @return 锁等待秒数
     */
    public int lockWaitTimeoutSeconds() {
        return toCeilSeconds(lockWaitTimeout);
    }

    /**
     * 返回 SQL 执行超时（毫秒）。
     *
     * @return SQL 超时毫秒数
     */
    public long sqlTimeoutMillis() {
        return sqlTimeout.toMillis();
    }

    /**
     * 返回 SQL 执行超时（向上取整秒）。
     *
     * @return SQL 超时秒数
     */
    public int sqlTimeoutSeconds() {
        return toCeilSeconds(sqlTimeout);
    }

    /**
     * 返回事务超时（向上取整秒）。
     *
     * @return 事务超时秒数
     */
    public int txTimeoutSeconds() {
        return toCeilSeconds(txTimeout);
    }

    /**
     * 只读探测接入应用连接池的连接获取超时及来源；不改写任何连接池配置。
     *
     * @param dataSource 目标数据源，可为 {@code null}
     * @return 连接获取超时与来源信息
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
     *
     * @param raw PostgreSQL 时长文本
     * @return 解析后的毫秒数，无限制时返回 {@code 0}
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
     *
     * @param timeoutMillis 连接获取超时（毫秒），未知时为 {@code -1}
     * @param source 探测来源标识
     */
    public record ConnectionTimeoutInfo(long timeoutMillis, String source) {
    }

    /**
     * 单次数据库调用实际生效的三段时限及来源快照。
     *
     * @param connectionTimeoutMillis 连接获取超时（毫秒）
     * @param connectionTimeoutSource 连接获取超时来源
     * @param lockWaitTimeoutMillis 锁等待超时（毫秒）
     * @param lockWaitTimeoutSource 锁等待超时来源
     * @param sqlTimeoutMillis SQL 执行超时（毫秒）
     * @param sqlTimeoutSource SQL 执行超时来源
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
