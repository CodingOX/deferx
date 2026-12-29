package io.github.codingox.deferx.autoconfigure;

/**
 * DeferX 按 ADR-0013 解析完成的 Redis 隔离命名目标。
 *
 * <p>{@code queueKey} 与 {@code wakeChannel} 由框架从 {@code prefix} 派生，接入方不要自行拼接
 * {@code :queue} / {@code :wake}。</p>
 *
 * @param prefix      隔离前缀（显式 {@code deferx.redis.prefix} 或自动解析的 {@code deferx:<profile>:<app>}）
 * @param queueKey    任务到期 ZSET 键名（{@code prefix + ":queue"}）
 * @param wakeChannel 唤醒通知 Pub/Sub 频道名（{@code prefix + ":wake"}）
 * @author CodingOX
 * @since 2026-12-29
 */
public record DeferXRedisTarget(String prefix, String queueKey, String wakeChannel) {

    /**
     * 紧凑构造：拒绝空前缀，避免把非法隔离键交给加速实现。
     */
    public DeferXRedisTarget {
        if (prefix == null || prefix.isBlank()) {
            throw new IllegalArgumentException("Redis 隔离前缀不能为空");
        }
        if (queueKey == null || queueKey.isBlank()) {
            throw new IllegalArgumentException("queueKey 不能为空");
        }
        if (wakeChannel == null || wakeChannel.isBlank()) {
            throw new IllegalArgumentException("wakeChannel 不能为空");
        }
    }

    /**
     * 由已解析的隔离前缀派生 ZSET 键与唤醒频道。
     *
     * @param prefix 非空隔离前缀
     * @return 命名目标
     */
    public static DeferXRedisTarget of(String prefix) {
        return new DeferXRedisTarget(prefix, prefix + ":queue", prefix + ":wake");
    }
}
